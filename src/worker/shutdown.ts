import { pool } from '../db/pool.js';
import { config } from '../config.js';
import { logger } from '../logger.js';

/** Shared shutdown state. The main loop checks `shuttingDown` to stop claiming new work. */
export const lifecycle = {
  shuttingDown: false,
};

/**
 * Install SIGTERM/SIGINT handlers (FR-7). On the first signal we flip the flag so the
 * loop stops claiming and begins draining; a second signal forces an immediate exit.
 */
export function installSignalHandlers(onSignal: () => void): void {
  let signalled = false;
  for (const sig of ['SIGTERM', 'SIGINT'] as const) {
    process.on(sig, () => {
      if (signalled) {
        logger.warn({ sig }, 'second signal — forcing exit');
        process.exit(1);
      }
      signalled = true;
      lifecycle.shuttingDown = true;
      logger.info({ sig, grace_ms: config.shutdownGraceMs }, 'shutdown requested; draining');
      onSignal();
    });
  }
}

/**
 * Release rows this worker has only *claimed* (provider not yet called) back to pending,
 * so a restart picks them up immediately instead of waiting for lease expiry. Rows that
 * are already `in_flight` are intentionally left alone — they either finish in the grace
 * window or are reclaimed as `ambiguous` by the reaper. Nothing is lost or duplicated.
 */
export async function releaseClaimed(): Promise<number> {
  const res = await pool.query(
    `UPDATE scheduled_emails
     SET status = 'pending', lease_expires_at = NULL, locked_by = NULL, updated_at = now()
     WHERE locked_by = $1 AND status = 'claimed'`,
    [config.workerId],
  );
  const released = res.rowCount ?? 0;
  if (released > 0) logger.info({ released }, 'released un-started claimed rows on shutdown');
  return released;
}
