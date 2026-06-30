import pg from 'pg';
import { nanoid } from 'nanoid';
import { config } from '../config.js';
import { RetryableError, ThrottledError, HardBounceError, AmbiguousTimeoutError } from './errors.js';

export interface SendMessage {
  emailId: number;
  mailboxId: number;
  toAddress: string;
  subject: string;
  body: string;
}

export interface SendResult {
  messageId: string;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

type Outcome = 'success' | 'transient' | 'throttled' | 'bounce' | 'ambiguous';

function pickOutcome(): Outcome {
  const { successRate, transientRate, throttleRate, bounceRate } = config.provider;
  const r = Math.random();
  // Cumulative thresholds; ambiguous is whatever remains so the rates need not sum to exactly 1.
  if (r < successRate) return 'success';
  if (r < successRate + transientRate) return 'transient';
  if (r < successRate + transientRate + throttleRate) return 'throttled';
  if (r < successRate + transientRate + throttleRate + bounceRate) return 'bounce';
  return 'ambiguous';
}

function randomLatency(): number {
  const { minLatencyMs, maxLatencyMs } = config.provider;
  return minLatencyMs + Math.random() * Math.max(0, maxLatencyMs - minLatencyMs);
}

/**
 * Records that the provider accepted a message. This is the independent ground truth
 * the concurrency test reads to prove no email was accepted twice. Real SMTP cannot
 * dedupe, so the worker must never rely on this — it exists only for the harness.
 */
async function recordAccept(db: pg.Pool, emailId: number): Promise<string> {
  const messageId = `msg_${nanoid(16)}`;
  await db.query('INSERT INTO provider_log (email_id, message_id) VALUES ($1, $2)', [
    emailId,
    messageId,
  ]);
  return messageId;
}

/**
 * The simulated email provider. A single send() whose outcome distribution and latency
 * are configurable (NFR-8). On any "accept" (success OR ambiguous) it writes provider_log
 * BEFORE the result is known to the caller — modelling a provider that has already
 * committed the send even when the network call later fails.
 */
export async function send(db: pg.Pool, message: SendMessage): Promise<SendResult> {
  const outcome = pickOutcome();
  await sleep(randomLatency());

  switch (outcome) {
    case 'success': {
      const messageId = await recordAccept(db, message.emailId);
      return { messageId };
    }
    case 'transient':
      throw new RetryableError();
    case 'throttled':
      throw new ThrottledError();
    case 'bounce':
      throw new HardBounceError();
    case 'ambiguous': {
      // The provider DID accept the message (write the ground-truth row)...
      await recordAccept(db, message.emailId);
      // ...but the call "times out" before the caller gets the ack.
      await sleep(config.provider.timeoutMs);
      throw new AmbiguousTimeoutError();
    }
  }
}
