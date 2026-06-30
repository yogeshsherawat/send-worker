/** Provider failure taxonomy. Each maps to a distinct state transition in the worker. */

/** Retryable failure (timeout, 5xx). Email goes back to pending with backoff. */
export class RetryableError extends Error {
  constructor(message = 'transient provider error') {
    super(message);
    this.name = 'RetryableError';
  }
}

/** "Slow down" signal for the mailbox. Backoff the row AND cool the whole mailbox. */
export class ThrottledError extends Error {
  constructor(message = 'provider throttled this mailbox') {
    super(message);
    this.name = 'ThrottledError';
  }
}

/** Permanent failure (bad recipient). Dead-letter immediately, never retry. */
export class HardBounceError extends Error {
  constructor(message = 'hard bounce: recipient rejected') {
    super(message);
    this.name = 'HardBounceError';
  }
}

/**
 * The message was accepted by the provider, but the call timed out before the ack.
 * The worker cannot tell this apart from a real failure — so it must NOT resend.
 * This is the case that makes idempotency genuinely interesting.
 */
export class AmbiguousTimeoutError extends Error {
  constructor(message = 'provider call timed out after possible accept') {
    super(message);
    this.name = 'AmbiguousTimeoutError';
  }
}
