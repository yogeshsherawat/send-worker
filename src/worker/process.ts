import { pool, withTransaction } from '../db/pool.js';
import { config } from '../config.js';
import { logger } from '../logger.js';
import { counters, gauges, histograms, summary } from '../metrics.js';
import { send } from '../provider/simulatedProvider.js';
import { RetryableError, ThrottledError, HardBounceError, AmbiguousTimeoutError } from '../provider/errors.js';
import { backoffMs, isExhausted } from './backoff.js';
import type { ClaimedEmail } from './types.js';

/**
 * Move a claimed row to `in_flight` and extend its lease BEFORE calling the provider (FR-3).
 * This commit is the hinge of the delivery guarantee: once a row is `in_flight`, a crash
 * means "provider may have been called" and recovery must NOT resend. The guard on
 * `status='claimed' AND locked_by=self` means a row the reaper already reclaimed is skipped.
 */
async function markInFlight(email: ClaimedEmail): Promise<boolean> {
  const res = await pool.query(
    `UPDATE scheduled_emails
     SET status = 'in_flight',
         lease_expires_at = now() + ($2 * interval '1 second'),
         updated_at = now()
     WHERE id = $1 AND status = 'claimed' AND locked_by = $3`,
    [email.id, config.leaseSeconds, config.workerId],
  );
  return (res.rowCount ?? 0) === 1;
}

/** Accepted: row -> sent, write the durable ledger row (guarded + idempotent). */
async function markSent(email: ClaimedEmail, messageId: string): Promise<void> {
  await withTransaction(async (client) => {
    const upd = await client.query(
      `UPDATE scheduled_emails
       SET status = 'sent', provider_message_id = $2, last_error = NULL,
           lease_expires_at = NULL, locked_by = NULL, updated_at = now()
       WHERE id = $1 AND status = 'in_flight' AND locked_by = $3`,
      [email.id, messageId, config.workerId],
    );
    // Only record the send if we actually owned the transition. If the reaper raced us
    // (lease expired) the row is already 'ambiguous' with its own ledger row — don't double-count.
    if ((upd.rowCount ?? 0) === 1) {
      await client.query(
        `INSERT INTO mailbox_sends (mailbox_id, email_id) VALUES ($1, $2)
         ON CONFLICT (email_id) DO NOTHING`,
        [email.mailboxId, email.id],
      );
    }
  });
  counters.sent.inc();
  summary.sent += 1;
  logger.info({ email_id: email.id, mailbox_id: email.mailboxId, message_id: messageId }, 'sent');
}

/**
 * In doubt (timeout, or any unexpected error after the provider call began): row -> ambiguous,
 * count it against the cap conservatively. Never retried — the send MAY have happened (FR-4).
 */
async function markAmbiguous(email: ClaimedEmail, reason: string): Promise<void> {
  await withTransaction(async (client) => {
    const upd = await client.query(
      `UPDATE scheduled_emails
       SET status = 'ambiguous', last_error = $2,
           lease_expires_at = NULL, locked_by = NULL, updated_at = now()
       WHERE id = $1 AND status = 'in_flight' AND locked_by = $3`,
      [email.id, reason, config.workerId],
    );
    if ((upd.rowCount ?? 0) === 1) {
      await client.query(
        `INSERT INTO mailbox_sends (mailbox_id, email_id) VALUES ($1, $2)
         ON CONFLICT (email_id) DO NOTHING`,
        [email.mailboxId, email.id],
      );
    }
  });
  counters.ambiguous.inc();
  summary.ambiguous += 1;
  logger.warn({ email_id: email.id, mailbox_id: email.mailboxId, reason }, 'ambiguous (assumed sent)');
}

/** Transient/throttled: back to pending with backoff, unless attempts are exhausted -> dead. */
async function scheduleRetry(
  email: ClaimedEmail,
  kind: 'transient' | 'throttled',
  reason: string,
): Promise<void> {
  if (isExhausted(email.attempts)) {
    await markDead(email, `max_attempts (${reason})`);
    return;
  }
  const delay = backoffMs(email.attempts);
  await pool.query(
    `UPDATE scheduled_emails
     SET status = 'pending', last_error = $2,
         next_attempt_at = now() + ($3 || ' milliseconds')::interval,
         lease_expires_at = NULL, locked_by = NULL, updated_at = now()
     WHERE id = $1 AND status = 'in_flight' AND locked_by = $4`,
    [email.id, reason, Math.round(delay), config.workerId],
  );
  counters.retried.inc({ kind });
  if (kind === 'transient') summary.retriedTransient += 1;
  else summary.retriedThrottled += 1;
  logger.info(
    { email_id: email.id, mailbox_id: email.mailboxId, kind, attempts: email.attempts, retry_in_ms: Math.round(delay) },
    'scheduled retry',
  );
}

/** Terminal failure: hard bounce or exhausted attempts. Never retried. */
async function markDead(email: ClaimedEmail, reason: string): Promise<void> {
  await pool.query(
    `UPDATE scheduled_emails
     SET status = 'dead', last_error = $2,
         lease_expires_at = NULL, locked_by = NULL, updated_at = now()
     WHERE id = $1 AND status = 'in_flight' AND locked_by = $3`,
    [email.id, reason, config.workerId],
  );
  counters.dead.inc({ reason: reason.startsWith('max_attempts') ? 'max_attempts' : 'hard_bounce' });
  summary.dead += 1;
  logger.warn({ email_id: email.id, mailbox_id: email.mailboxId, reason }, 'dead-lettered');
}

/** Apply a per-mailbox cooldown so the fleet stops hammering a throttled mailbox (FR-6). */
async function cooldownMailbox(mailboxId: number): Promise<void> {
  await pool.query(
    `UPDATE mailboxes
     SET throttled_until = now() + ($2 || ' milliseconds')::interval
     WHERE id = $1`,
    [mailboxId, config.throttleCooldownMs],
  );
  counters.throttled.inc();
}

/**
 * Send one claimed email and drive it to its next state (FR-3/FR-4/FR-6).
 * Returns without throwing; all failure modes are translated into DB state.
 */
export async function processEmail(email: ClaimedEmail): Promise<void> {
  const inFlight = await markInFlight(email);
  if (!inFlight) {
    // The reaper reclaimed this row (our lease expired). Drop it; whoever owns it now resolves it.
    logger.debug({ email_id: email.id }, 'skip: no longer ours (lease lost)');
    return;
  }

  gauges.inFlight.inc();
  const stop = histograms.providerLatency.startTimer();
  try {
    const { messageId } = await send(pool, {
      emailId: email.id,
      mailboxId: email.mailboxId,
      toAddress: email.toAddress,
      subject: email.subject,
      body: email.body,
    });
    stop();
    await markSent(email, messageId);
  } catch (err) {
    stop();
    if (err instanceof RetryableError) {
      await scheduleRetry(email, 'transient', err.message);
    } else if (err instanceof ThrottledError) {
      await cooldownMailbox(email.mailboxId);
      await scheduleRetry(email, 'throttled', err.message);
    } else if (err instanceof HardBounceError) {
      await markDead(email, err.message);
    } else if (err instanceof AmbiguousTimeoutError) {
      await markAmbiguous(email, err.message);
    } else {
      // Unknown error after the provider call began: we cannot prove the send did NOT
      // happen, so we take the safe (never-double-send) branch and mark ambiguous.
      const reason = err instanceof Error ? err.message : String(err);
      logger.error({ email_id: email.id, err }, 'unexpected send error -> ambiguous');
      await markAmbiguous(email, `unexpected: ${reason}`);
    }
  } finally {
    gauges.inFlight.dec();
  }
}
