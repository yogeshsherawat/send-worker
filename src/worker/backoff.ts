import { config } from '../config.js';

/**
 * Capped exponential backoff with "equal jitter" (FR-6).
 *
 *   raw   = min(cap, base * 2^(attempts-1))
 *   delay = raw/2 + random(0, raw/2)
 *
 * Equal jitter keeps a sensible floor (half the backoff) while spreading retries so a
 * fleet doesn't synchronise into a thundering herd. Returns milliseconds.
 */
export function backoffMs(attempts: number): number {
  const exp = Math.min(config.backoffCapMs, config.backoffBaseMs * 2 ** Math.max(0, attempts - 1));
  return exp / 2 + Math.random() * (exp / 2);
}

/** A row that has used up its attempts must be dead-lettered rather than retried forever. */
export function isExhausted(attempts: number): boolean {
  return attempts >= config.maxAttempts;
}
