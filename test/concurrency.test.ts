import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { spawn, execFileSync, type ChildProcess } from 'node:child_process';
import path from 'node:path';
import pg from 'pg';
import { config } from '../src/config.js';

const ROOT = path.resolve(__dirname, '..');
const ENTRY = path.join(ROOT, 'src', 'index.ts');
// Run workers as a single process via `node --import tsx`. The `tsx` CLI forks a child
// node, and a SIGKILL to the parent would orphan that child — so kill -9 must target a
// single process for the crash-recovery path to be exercised honestly.
const NODE_ARGS = ['--import', 'tsx'];

const pool = new pg.Pool({ connectionString: config.databaseUrl });

/** Env shared by the worker fleet in tests: fast leases/backoff so a run drains quickly. */
const fastWorkerEnv: Record<string, string> = {
  METRICS_PORT: '0',
  LOG_LEVEL: 'error',
  LOG_PRETTY: 'false',
  LEASE_SECONDS: '4',
  REAPER_INTERVAL_MS: '1000',
  POLL_INTERVAL_MS: '100',
  POLL_MAX_MS: '500',
  BACKOFF_BASE_MS: '150',
  BACKOFF_CAP_MS: '1500',
  MAX_ATTEMPTS: '10',
  THROTTLE_COOLDOWN_MS: '800',
  SEND_CONCURRENCY: '12',
  BATCH_SIZE: '15',
};

function runScript(script: string, env: Record<string, string>): void {
  execFileSync(process.execPath, [...NODE_ARGS, path.join(ROOT, 'src', script)], {
    cwd: ROOT,
    env: { ...process.env, ...env },
    stdio: 'ignore',
  });
}

function spawnWorker(env: Record<string, string>): ChildProcess {
  return spawn(process.execPath, [...NODE_ARGS, ENTRY], {
    cwd: ROOT,
    env: { ...process.env, ...fastWorkerEnv, ...env },
    stdio: 'ignore',
  });
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function counts(): Promise<Record<string, number>> {
  const { rows } = await pool.query<{ status: string; n: string }>(
    'SELECT status, count(*) AS n FROM scheduled_emails GROUP BY status',
  );
  const out: Record<string, number> = {};
  for (const r of rows) out[r.status] = Number(r.n);
  return out;
}

async function nonTerminal(): Promise<number> {
  const { rows } = await pool.query<{ n: string }>(
    "SELECT count(*) AS n FROM scheduled_emails WHERE status IN ('pending','claimed','in_flight')",
  );
  return Number(rows[0].n);
}

beforeAll(() => {
  runScript('db/migrate.ts', {});
}, 60_000);

afterAll(async () => {
  await pool.end();
});

describe('no-duplicate guarantee under concurrency (the bar)', () => {
  it(
    'runs 5 workers, kill -9 two mid-run, and finishes with every email accepted at most once',
    async () => {
      const TOTAL = 600;
      // High caps so the backlog fully drains; cap enforcement is asserted separately.
      runScript('seed.ts', {
        SEED_EMAILS: String(TOTAL),
        SEED_MAILBOXES: '20',
        SEED_CAMPAIGNS: '5',
        SEED_DUE_RATIO: '1.0',
        SEED_HOURLY_LIMIT_MIN: '1000',
        SEED_HOURLY_LIMIT_MAX: '1000',
        SEED_RESET: 'true',
      });

      const workers = Array.from({ length: 5 }, (_, i) =>
        spawnWorker({ WORKER_ID: `test-w${i + 1}` }),
      );

      // Let them get going, then hard-kill two to simulate crashes mid-flight.
      await sleep(2500);
      workers[0].kill('SIGKILL');
      workers[1].kill('SIGKILL');

      // Wait for the 3 survivors to drain everything (incl. reaped work from the dead two).
      const deadline = Date.now() + 90_000;
      let remaining = await nonTerminal();
      while (remaining > 0 && Date.now() < deadline) {
        await sleep(1000);
        remaining = await nonTerminal();
      }

      for (const w of workers) w.kill('SIGTERM');
      await sleep(500);

      const c = await counts();

      // 1. Everything reached a terminal state — no lost or orphaned work.
      expect(remaining).toBe(0);
      expect((c.pending ?? 0) + (c.claimed ?? 0) + (c.in_flight ?? 0)).toBe(0);
      const terminal = (c.sent ?? 0) + (c.ambiguous ?? 0) + (c.dead ?? 0);
      expect(terminal).toBe(TOTAL);
      expect(c.sent ?? 0).toBeGreaterThan(0);

      // 2. THE CORE GUARANTEE: the provider accepted no email more than once
      //    (independent ground truth, written by the provider itself).
      const dupes = await pool.query(
        'SELECT email_id, count(*) FROM provider_log GROUP BY email_id HAVING count(*) > 1',
      );
      expect(dupes.rowCount).toBe(0);

      // 3. Every accepted email ended in an accepted-terminal state: an accept is never
      //    dropped back to pending, retried, or dead-lettered.
      const acceptedButNotTerminal = await pool.query<{ n: string }>(
        `SELECT count(*) AS n FROM provider_log p
         JOIN scheduled_emails e ON e.id = p.email_id
         WHERE e.status NOT IN ('sent','ambiguous')`,
      );
      expect(Number(acceptedButNotTerminal.rows[0].n)).toBe(0);

      // 4. Every `sent` row has a provider accept (sent is never claimed without proof).
      const sentWithoutAccept = await pool.query<{ n: string }>(
        `SELECT count(*) AS n FROM scheduled_emails e
         WHERE e.status = 'sent'
           AND NOT EXISTS (SELECT 1 FROM provider_log p WHERE p.email_id = e.id)`,
      );
      expect(Number(sentWithoutAccept.rows[0].n)).toBe(0);

      // 5. The accepted set sits between sent and sent+ambiguous: ambiguous rows MAY have
      //    been accepted (timeout after accept) or NOT (killed in_flight before accept) —
      //    the latter is the rare, bounded loss the at-most-once guarantee permits.
      const accepted = Number(
        (await pool.query<{ n: string }>('SELECT count(DISTINCT email_id) AS n FROM provider_log'))
          .rows[0].n,
      );
      expect(accepted).toBeGreaterThanOrEqual(c.sent ?? 0);
      expect(accepted).toBeLessThanOrEqual((c.sent ?? 0) + (c.ambiguous ?? 0));

      // 6. The durable ledger has one row per accepted send, no duplicates.
      const ledgerDupes = await pool.query(
        'SELECT email_id, count(*) FROM mailbox_sends GROUP BY email_id HAVING count(*) > 1',
      );
      expect(ledgerDupes.rowCount).toBe(0);
    },
    120_000,
  );
});

describe('per-mailbox rate limiting under saturation', () => {
  it(
    'never exceeds a saturated mailbox cap while other mailboxes keep flowing',
    async () => {
      // One small-cap mailbox flooded with far more emails than it may send this hour,
      // plus other mailboxes with plenty of headroom.
      runScript('seed.ts', {
        SEED_EMAILS: '500',
        SEED_MAILBOXES: '10',
        SEED_CAMPAIGNS: '3',
        SEED_DUE_RATIO: '1.0',
        SEED_HOURLY_LIMIT_MIN: '20',
        SEED_HOURLY_LIMIT_MAX: '20',
        SEED_RESET: 'true',
      });

      const workers = Array.from({ length: 5 }, (_, i) =>
        spawnWorker({ WORKER_ID: `cap-w${i + 1}`, PROVIDER_SUCCESS_RATE: '0.97', PROVIDER_TRANSIENT_RATE: '0.02', PROVIDER_THROTTLE_RATE: '0', PROVIDER_BOUNCE_RATE: '0.005', PROVIDER_AMBIGUOUS_RATE: '0.005' }),
      );

      // Run long enough that every mailbox saturates its cap of 20.
      await sleep(12_000);
      for (const w of workers) w.kill('SIGTERM');
      await sleep(800);

      // No mailbox may have more accepted sends than its cap in the rolling hour.
      const over = await pool.query<{ mailbox_id: string; sends: string; hourly_limit: number }>(
        `SELECT s.mailbox_id, count(*) AS sends, m.hourly_limit
         FROM mailbox_sends s
         JOIN mailboxes m ON m.id = s.mailbox_id
         WHERE s.sent_at > now() - interval '1 hour'
         GROUP BY s.mailbox_id, m.hourly_limit
         HAVING count(*) > m.hourly_limit`,
      );
      expect(over.rowCount).toBe(0);

      // The fleet kept flowing across mailboxes (not serialised onto one): most mailboxes
      // reached their cap. With caps of 20 and ample workers, expect broad saturation.
      const saturated = await pool.query<{ n: string }>(
        `SELECT count(*) AS n FROM (
           SELECT s.mailbox_id
           FROM mailbox_sends s JOIN mailboxes m ON m.id = s.mailbox_id
           GROUP BY s.mailbox_id, m.hourly_limit
           HAVING count(*) >= m.hourly_limit
         ) t`,
      );
      expect(Number(saturated.rows[0].n)).toBeGreaterThanOrEqual(5);

      // And still no double-accept under this load.
      const dupes = await pool.query(
        'SELECT email_id, count(*) FROM provider_log GROUP BY email_id HAVING count(*) > 1',
      );
      expect(dupes.rowCount).toBe(0);
    },
    60_000,
  );
});
