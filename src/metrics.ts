import http from 'node:http';
import { Registry, Counter, Gauge, Histogram, collectDefaultMetrics } from 'prom-client';
import { config } from './config.js';
import { logger } from './logger.js';

export const registry = new Registry();
registry.setDefaultLabels({ worker_id: config.workerId });
collectDefaultMetrics({ register: registry });

export const counters = {
  claimed: new Counter({
    name: 'send_worker_claimed_total',
    help: 'Rows claimed by this worker',
    registers: [registry],
  }),
  sent: new Counter({
    name: 'send_worker_sent_total',
    help: 'Emails the provider confirmed accepted',
    registers: [registry],
  }),
  ambiguous: new Counter({
    name: 'send_worker_ambiguous_total',
    help: 'Sends whose acceptance is in doubt (timeout / reaped in_flight)',
    registers: [registry],
  }),
  retried: new Counter({
    name: 'send_worker_retried_total',
    help: 'Transient/throttled outcomes scheduled for a later attempt',
    labelNames: ['kind'] as const,
    registers: [registry],
  }),
  dead: new Counter({
    name: 'send_worker_dead_total',
    help: 'Emails dead-lettered',
    labelNames: ['reason'] as const,
    registers: [registry],
  }),
  throttled: new Counter({
    name: 'send_worker_throttled_total',
    help: 'Throttle signals received from the provider',
    registers: [registry],
  }),
  reaped: new Counter({
    name: 'send_worker_reaped_total',
    help: 'Expired-lease rows reclaimed by the reaper',
    labelNames: ['from'] as const,
    registers: [registry],
  }),
};

export const gauges = {
  inFlight: new Gauge({
    name: 'send_worker_in_flight',
    help: 'Provider sends currently in progress on this worker',
    registers: [registry],
  }),
};

export const histograms = {
  providerLatency: new Histogram({
    name: 'send_worker_provider_latency_seconds',
    help: 'Latency of provider send() calls',
    buckets: [0.05, 0.1, 0.25, 0.5, 1, 2, 5],
    registers: [registry],
  }),
};

/**
 * Lightweight in-process tally for the human-readable shutdown summary.
 * prom-client is the machine-readable view; this is the "printed summary" the brief allows.
 */
export const summary = {
  startedAt: Date.now(),
  claimed: 0,
  sent: 0,
  ambiguous: 0,
  retriedTransient: 0,
  retriedThrottled: 0,
  dead: 0,
  reaped: 0,
};

export function printSummary(): void {
  const elapsedSec = (Date.now() - summary.startedAt) / 1000;
  const throughput = elapsedSec > 0 ? (summary.sent / elapsedSec).toFixed(2) : '0';
  logger.info(
    {
      ...summary,
      elapsed_sec: Number(elapsedSec.toFixed(1)),
      throughput_sent_per_sec: Number(throughput),
    },
    'worker summary',
  );
}

let server: http.Server | undefined;

export function startMetricsServer(): void {
  if (config.metricsPort === 0) {
    logger.info('metrics endpoint disabled (METRICS_PORT=0)');
    return;
  }
  server = http.createServer(async (req, res) => {
    if (req.url === '/metrics') {
      res.setHeader('Content-Type', registry.contentType);
      res.end(await registry.metrics());
      return;
    }
    if (req.url === '/healthz') {
      res.statusCode = 200;
      res.end('ok');
      return;
    }
    res.statusCode = 404;
    res.end('not found');
  });
  server.on('error', (err: NodeJS.ErrnoException) => {
    // A busy port shouldn't crash a worker (e.g. several local workers sharing a host).
    if (err.code === 'EADDRINUSE') {
      logger.warn({ port: config.metricsPort }, 'metrics port in use; continuing without /metrics');
    } else {
      logger.error({ err }, 'metrics server error');
    }
  });
  server.listen(config.metricsPort, () => {
    logger.info({ port: config.metricsPort }, 'metrics endpoint listening on /metrics');
  });
}

export function stopMetricsServer(): void {
  server?.close();
}
