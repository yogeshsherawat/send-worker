import type { PoolClient } from '../db/pool.js';

/**
 * Remaining sends allowed for a mailbox in the current rolling hour (FR-5).
 *
 *   remaining = hourly_limit
 *             − accepted sends in the last 60 min (durable ledger: mailbox_sends)
 *             − live reservations (rows currently claimed or in_flight)
 *
 * Reservations are subtracted so a burst of concurrent claims can never overshoot the
 * cap: a row counts against the limit from the instant it is claimed until it either
 * lands in mailbox_sends (accepted) or returns to pending (failed, freeing the slot).
 *
 * MUST be called while holding the per-mailbox row lock (claim.ts step 1) so the read
 * and the subsequent claim are a single serialized decision for that mailbox.
 */
export async function remainingCapacity(
  client: PoolClient,
  mailboxId: number,
  hourlyLimit: number,
): Promise<number> {
  const { rows } = await client.query<{ used: string }>(
    `SELECT
       (SELECT count(*) FROM mailbox_sends
          WHERE mailbox_id = $1 AND sent_at > now() - interval '1 hour')
     + (SELECT count(*) FROM scheduled_emails
          WHERE mailbox_id = $1 AND status IN ('claimed','in_flight'))
       AS used`,
    [mailboxId],
  );
  const used = Number(rows[0]?.used ?? 0);
  return Math.max(0, hourlyLimit - used);
}
