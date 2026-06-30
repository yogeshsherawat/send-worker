import os from 'node:os';
import { config as loadEnv } from 'dotenv';
import { nanoid } from 'nanoid';

loadEnv();

function num(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const parsed = Number(raw);
  if (Number.isNaN(parsed)) {
    throw new Error(`Env ${name}="${raw}" is not a number`);
  }
  return parsed;
}

function bool(name: string, fallback: boolean): boolean {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  return raw === 'true' || raw === '1';
}

function str(name: string, fallback: string): string {
  const raw = process.env[name];
  return raw === undefined || raw === '' ? fallback : raw;
}

export interface ProviderConfig {
  successRate: number;
  transientRate: number;
  throttleRate: number;
  bounceRate: number;
  ambiguousRate: number;
  minLatencyMs: number;
  maxLatencyMs: number;
  timeoutMs: number;
}

export interface Config {
  databaseUrl: string;
  workerId: string;
  batchSize: number;
  sendConcurrency: number;
  leaseSeconds: number;
  pollIntervalMs: number;
  pollMaxMs: number;
  reaperIntervalMs: number;
  shutdownGraceMs: number;
  backoffBaseMs: number;
  backoffCapMs: number;
  maxAttempts: number;
  throttleCooldownMs: number;
  metricsPort: number;
  logLevel: string;
  logPretty: boolean;
  provider: ProviderConfig;
  seed: {
    mailboxes: number;
    campaigns: number;
    emails: number;
    dueRatio: number;
    hourlyLimitMin: number;
    hourlyLimitMax: number;
    reset: boolean;
  };
  fleetSize: number;
}

function buildWorkerId(): string {
  if (process.env.WORKER_ID && process.env.WORKER_ID !== '') {
    return process.env.WORKER_ID;
  }
  return `${os.hostname()}-${process.pid}-${nanoid(6)}`;
}

export const config: Config = {
  databaseUrl: str('DATABASE_URL', 'postgres://postgres:postgres@localhost:5432/send_worker'),
  workerId: buildWorkerId(),
  batchSize: num('BATCH_SIZE', 20),
  sendConcurrency: num('SEND_CONCURRENCY', 10),
  leaseSeconds: num('LEASE_SECONDS', 30),
  pollIntervalMs: num('POLL_INTERVAL_MS', 200),
  pollMaxMs: num('POLL_MAX_MS', 2000),
  reaperIntervalMs: num('REAPER_INTERVAL_MS', 5000),
  shutdownGraceMs: num('SHUTDOWN_GRACE_MS', 10000),
  backoffBaseMs: num('BACKOFF_BASE_MS', 2000),
  backoffCapMs: num('BACKOFF_CAP_MS', 300000),
  maxAttempts: num('MAX_ATTEMPTS', 6),
  throttleCooldownMs: num('THROTTLE_COOLDOWN_MS', 60000),
  metricsPort: num('METRICS_PORT', 9100),
  logLevel: str('LOG_LEVEL', 'info'),
  logPretty: bool('LOG_PRETTY', true),
  provider: {
    successRate: num('PROVIDER_SUCCESS_RATE', 0.8),
    transientRate: num('PROVIDER_TRANSIENT_RATE', 0.12),
    throttleRate: num('PROVIDER_THROTTLE_RATE', 0.05),
    bounceRate: num('PROVIDER_BOUNCE_RATE', 0.03),
    ambiguousRate: num('PROVIDER_AMBIGUOUS_RATE', 0.01),
    minLatencyMs: num('PROVIDER_MIN_LATENCY_MS', 50),
    maxLatencyMs: num('PROVIDER_MAX_LATENCY_MS', 250),
    timeoutMs: num('PROVIDER_TIMEOUT_MS', 1000),
  },
  seed: {
    mailboxes: num('SEED_MAILBOXES', 50),
    campaigns: num('SEED_CAMPAIGNS', 10),
    emails: num('SEED_EMAILS', 10000),
    dueRatio: num('SEED_DUE_RATIO', 0.9),
    hourlyLimitMin: num('SEED_HOURLY_LIMIT_MIN', 30),
    hourlyLimitMax: num('SEED_HOURLY_LIMIT_MAX', 80),
    reset: bool('SEED_RESET', true),
  },
  fleetSize: num('FLEET_SIZE', 5),
};
