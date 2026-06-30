import { describe, it, expect } from 'vitest';
import { backoffMs, isExhausted } from '../../src/worker/backoff.js';
import { config } from '../../src/config.js';

describe('backoffMs', () => {
  it('stays within the equal-jitter band [raw/2, raw] for early attempts', () => {
    for (let attempts = 1; attempts <= 5; attempts++) {
      const raw = Math.min(config.backoffCapMs, config.backoffBaseMs * 2 ** (attempts - 1));
      for (let i = 0; i < 200; i++) {
        const d = backoffMs(attempts);
        expect(d).toBeGreaterThanOrEqual(raw / 2);
        expect(d).toBeLessThanOrEqual(raw);
      }
    }
  });

  it('never exceeds the cap (plus jitter ceiling = cap)', () => {
    for (let i = 0; i < 500; i++) {
      // attempts large enough that the exponential saturates the cap
      expect(backoffMs(50)).toBeLessThanOrEqual(config.backoffCapMs);
    }
  });

  it('grows monotonically in expectation across attempts (mean increases until cap)', () => {
    const mean = (attempts: number): number => {
      let sum = 0;
      const N = 2000;
      for (let i = 0; i < N; i++) sum += backoffMs(attempts);
      return sum / N;
    };
    expect(mean(2)).toBeGreaterThan(mean(1));
    expect(mean(3)).toBeGreaterThan(mean(2));
  });
});

describe('isExhausted', () => {
  it('is true once attempts reaches maxAttempts', () => {
    expect(isExhausted(config.maxAttempts - 1)).toBe(false);
    expect(isExhausted(config.maxAttempts)).toBe(true);
    expect(isExhausted(config.maxAttempts + 1)).toBe(true);
  });
});
