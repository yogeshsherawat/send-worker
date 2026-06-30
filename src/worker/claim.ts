import { withTransaction } from '../db/pool.js';
import { config } from '../config.js';
import { counters, summary } from '../metrics.js';
import { remainingCapacity } from './rateLimit.js';
import type { ClaimedEmail } from './types.js';

interface ClaimRow {
  id: string;
  mailbox_id: string;
  campaign_id: string;
  to_address: string;
  subject: string;
  body: string;
  attempts: number;
}

/**
 * Atomically claim a batch of due rows for ONE mailbox (FR-1, FR-5).
 *
 * The whole thing is a single transaction:
 *   1. Lock exactly one due, non-throttled, not-at-cap mailbox with
 *      `FOR UPDATE OF m SKIP LOCKED` — so at most one worker owns a given mailbox at a
 *      time, and other workers transparently move to other mailboxes (no fleet-wide
 *      serialisation, and fairness across mailboxes for free).
 *   2. Recompute remaining capacity under that lock — the authoritative, race-free cap
 *      decision for this mailbox.
 *   3. Claim up to min(remaining, batchSize) rows with `FOR UPDATE SKIP LOCKED`, so two
 *      workers can never grab the same row. Reserve them by flipping to `claimed` and
 *      writing the lease — this closes the classic SELECT-then-UPDATE race.
 *
 * Returns [] when there is no eligible mailbox (caller backs off and retries).
 */
export async function claimBatch(): Promise<ClaimedEmail[]> {
  return withTransaction(async (client) => {
    // Step 1: pick and lock one eligible mailbox.
    // The capacity predicate here is best-effort (to avoid repeatedly picking a capped
    // mailbox); the authoritative decision is step 2 under the lock.
    const mailbox = await client.query<{ id: string; hourly_limit: number }>(
      `SELECT m.id, m.hourly_limit
       FROM mailboxes m
       WHERE (m.throttled_until IS NULL OR m.throttled_until <= now())
         AND EXISTS (
           SELECT 1 FROM scheduled_emails e
           WHERE e.mailbox_id = m.id AND e.status = 'pending'
             AND e.scheduled_at <= now() AND e.next_attempt_at <= now()
         )
         AND (
           (SELECT count(*) FROM mailbox_sends s
              WHERE s.mailbox_id = m.id AND s.sent_at > now() - interval '1 hour')
         + (SELECT count(*) FROM scheduled_emails r
              WHERE r.mailbox_id = m.id AND r.status IN ('claimed','in_flight'))
         ) < m.hourly_limit
       ORDER BY m.id
       FOR UPDATE OF m SKIP LOCKED
       LIMIT 1`,
    );

    if (mailbox.rowCount === 0) return [];
    const mailboxId = Number(mailbox.rows[0].id);
    const hourlyLimit = mailbox.rows[0].hourly_limit;

    // Step 2: exact remaining capacity under the per-mailbox lock.
    const remaining = await remainingCapacity(client, mailboxId, hourlyLimit);
    if (remaining <= 0) return [];

    const limit = Math.min(remaining, config.batchSize);

    // Step 3: claim and reserve the rows.
    const claimed = await client.query<ClaimRow>(
      `WITH c AS (
         SELECT id FROM scheduled_emails
         WHERE mailbox_id = $1 AND status = 'pending'
           AND scheduled_at <= now() AND next_attempt_at <= now()
         ORDER BY scheduled_at
         FOR UPDATE SKIP LOCKED
         LIMIT $2
       )
       UPDATE scheduled_emails e
       SET status = 'claimed',
           attempts = attempts + 1,
           lease_expires_at = now() + ($3 * interval '1 second'),
           locked_by = $4,
           updated_at = now()
       FROM c
       WHERE e.id = c.id
       RETURNING e.id, e.mailbox_id, e.campaign_id, e.to_address, e.subject, e.body, e.attempts`,
      [mailboxId, limit, config.leaseSeconds, config.workerId],
    );

    counters.claimed.inc(claimed.rowCount ?? 0);
    summary.claimed += claimed.rowCount ?? 0;

    return claimed.rows.map((r) => ({
      id: Number(r.id),
      mailboxId: Number(r.mailbox_id),
      campaignId: Number(r.campaign_id),
      toAddress: r.to_address,
      subject: r.subject,
      body: r.body,
      attempts: r.attempts,
    }));
  });
}
