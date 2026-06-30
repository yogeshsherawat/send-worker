import { config } from './config.js';
import { logger } from './logger.js';
import { closePool } from './db/pool.js';
import { startMetricsServer, stopMetricsServer, printSummary } from './metrics.js';
import { startReaper } from './worker/reaper.js';
import { runLoop } from './worker/loop.js';
import { installSignalHandlers, releaseClaimed, lifecycle } from './worker/shutdown.js';

async function main(): Promise<void> {
  logger.info(
    {
      worker_id: config.workerId,
      batch_size: config.batchSize,
      send_concurrency: config.sendConcurrency,
      lease_seconds: config.leaseSeconds,
    },
    'send worker starting',
  );

  startMetricsServer();
  const stopReaper = startReaper();

  // Periodic heartbeat summary so a long run is observable without /metrics.
  const summaryTimer = setInterval(() => printSummary(), 15_000);
  summaryTimer.unref();

  // A hard deadline guards against a drain that never finishes.
  installSignalHandlers(() => {
    setTimeout(() => {
      logger.error('grace deadline exceeded; forcing exit');
      process.exit(1);
    }, config.shutdownGraceMs).unref();
  });

  try {
    await runLoop();
  } finally {
    // Graceful drain: the loop has stopped claiming. Release rows we only claimed (never
    // sent) so a restart picks them up immediately; in_flight rows finished in runLoop or
    // will be reclaimed as ambiguous by the reaper.
    clearInterval(summaryTimer);
    stopReaper();
    if (lifecycle.shuttingDown) {
      try {
        await releaseClaimed();
      } catch (err) {
        logger.error({ err }, 'releaseClaimed failed during shutdown');
      }
    }
    stopMetricsServer();
    printSummary();
    await closePool();
    logger.info('worker stopped cleanly');
  }
}

main().catch(async (err) => {
  logger.error({ err }, 'fatal worker error');
  try {
    await closePool();
  } catch {
    // ignore
  }
  process.exit(1);
});
