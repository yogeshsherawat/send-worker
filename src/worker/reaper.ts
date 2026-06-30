import { pool, withTransaction } from '../db/pool.js';
import { config } from '../config.js';
import { logger } from '../logger.js';
import { counters } from '../metrics.js';

const REAP_BATCH = 200;

/**
 * Reclaim rows abandoned by crashed workers (FR-7, FR-3). Any worker runs this against
 * ALL expired leases, not just its own, so a `kill -9`'d worker's work is recovered by
 * the survivors. Two distinct cases, distinguished by status — this is why we split
 * `claimed` from `in_flight`:
 *
 *   claimed,   lease expired  -> provider was NEVER called -> safe to retry (back to pending),
 *                                or dead-letter if attempts are exhausted (no infinite loop).
 *   in_flight, lease expired  -> provider MAY have accepted -> must NOT resend -> ambiguous,
 *                                and counted against the cap conservatively via mailbox_sends.
 */
export async function reapOnce(): Promise<{ requeued: number; ambiguous: number }> {
  // claimed -> pending | dead
  const claimedRes = await pool.query<{ status: string }>(
    `WITH expired AS (
       SELECT id FROM scheduled_emails
       WHERE status = 'claimed' AND lease_expires_at < now()
       ORDER BY lease_expires_at
       FOR UPDATE SKIP LOCKED
       LIMIT $1
     )
     UPDATE scheduled_emails e
     SET status = CASE WHEN e.attempts >= $2 THEN 'dead' ELSE 'pending' END,
         last_error = 'lease expired while claimed (worker presumed dead)',
         lease_expires_at = NULL, locked_by = NULL, updated_at = now()
     FROM expired
     WHERE e.id = expired.id
     RETURNING e.status`,
    [REAP_BATCH, config.maxAttempts],
  );
  const requeued = claimedRes.rowCount ?? 0;
  if (requeued > 0) counters.reaped.inc({ from: 'claimed' }, requeued);

  // in_flight -> ambiguous (+ ledger row), in one transaction so the cap stays exact.
  const ambiguous = await withTransaction(async (client) => {
    const upd = await client.query<{ id: string; mailbox_id: string }>(
      `WITH expired AS (
         SELECT id FROM scheduled_emails
         WHERE status = 'in_flight' AND lease_expires_at < now()
         ORDER BY lease_expires_at
         FOR UPDATE SKIP LOCKED
         LIMIT $1
       )
       UPDATE scheduled_emails e
       SET status = 'ambiguous',
           last_error = 'lease expired while in_flight (assumed sent)',
           lease_expires_at = NULL, locked_by = NULL, updated_at = now()
       FROM expired
       WHERE e.id = expired.id
       RETURNING e.id, e.mailbox_id`,
      [REAP_BATCH],
    );
    if ((upd.rowCount ?? 0) > 0) {
      await client.query(
        `INSERT INTO mailbox_sends (mailbox_id, email_id)
         SELECT (x->>'mailbox_id')::bigint, (x->>'id')::bigint
         FROM jsonb_array_elements($1::jsonb) AS x
         ON CONFLICT (email_id) DO NOTHING`,
        [JSON.stringify(upd.rows)],
      );
    }
    return upd.rowCount ?? 0;
  });
  if (ambiguous > 0) counters.reaped.inc({ from: 'in_flight' }, ambiguous);

  if (requeued > 0 || ambiguous > 0) {
    logger.info({ requeued, ambiguous }, 'reaped expired leases');
  }
  return { requeued, ambiguous };
}

/** Periodic reaper loop. Returns a stop function. */
export function startReaper(): () => void {
  let stopped = false;
  const tick = async (): Promise<void> => {
    if (stopped) return;
    try {
      await reapOnce();
    } catch (err) {
      logger.error({ err }, 'reaper tick failed');
    }
  };
  const interval = setInterval(() => void tick(), config.reaperIntervalMs);
  return () => {
    stopped = true;
    clearInterval(interval);
  };
}
