import { logger } from '../logger.js';
import { config } from '../config.js';
import { claimBatch } from './claim.js';
import { processEmail } from './process.js';
import { lifecycle } from './shutdown.js';
import type { ClaimedEmail } from './types.js';

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Process a claimed batch with a bounded number of concurrent provider sends. */
async function processBounded(batch: ClaimedEmail[], concurrency: number): Promise<void> {
  let cursor = 0;
  const runNext = async (): Promise<void> => {
    while (cursor < batch.length) {
      const email = batch[cursor++];
      await processEmail(email);
    }
  };
  const workers = Array.from({ length: Math.min(concurrency, batch.length) }, () => runNext());
  await Promise.all(workers);
}

/**
 * The worker's main loop (FR-1 → FR-6): claim a batch, send it, repeat. When the backlog
 * is empty it backs off (capped) so it doesn't hot-spin the DB. Stops claiming as soon as
 * a shutdown is requested; the in-flight batch is allowed to finish (bounded by the lease).
 */
export async function runLoop(): Promise<void> {
  let emptyDelay = config.pollIntervalMs;
  while (!lifecycle.shuttingDown) {
    let batch: ClaimedEmail[];
    try {
      batch = await claimBatch();
    } catch (err) {
      logger.error({ err }, 'claim failed; backing off');
      await sleep(emptyDelay);
      emptyDelay = Math.min(config.pollMaxMs, emptyDelay * 2);
      continue;
    }

    if (batch.length === 0) {
      await sleep(emptyDelay);
      emptyDelay = Math.min(config.pollMaxMs, emptyDelay * 2);
      continue;
    }

    emptyDelay = config.pollIntervalMs;
    await processBounded(batch, config.sendConcurrency);
  }
  logger.info('loop stopped (shutting down)');
}
