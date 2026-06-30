import { spawn, type ChildProcess } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { config } from './config.js';
import { logger } from './logger.js';

/**
 * Local fleet launcher (§12): starts FLEET_SIZE worker processes against the same DB,
 * each with a distinct WORKER_ID and METRICS_PORT. Mirrors `docker compose --scale worker=N`
 * for people running without Docker. Forwards SIGINT/SIGTERM so the whole fleet drains.
 */
const here = path.dirname(fileURLToPath(import.meta.url));
const entry = path.join(here, 'index.ts');

const children: ChildProcess[] = [];

for (let i = 0; i < config.fleetSize; i++) {
  const metricsPort = config.metricsPort === 0 ? 0 : config.metricsPort + i;
  // Run each worker as a SINGLE process (`node --import tsx`) so SIGTERM reaches it
  // directly — the `tsx` CLI forks a child node, and signals don't cross that boundary.
  const child = spawn(process.execPath, ['--import', 'tsx', entry], {
    stdio: 'inherit',
    env: {
      ...process.env,
      WORKER_ID: `worker-${i + 1}`,
      METRICS_PORT: String(metricsPort),
    },
  });
  children.push(child);
  child.on('exit', (code, signal) => {
    logger.info({ worker: i + 1, code, signal }, 'fleet member exited');
  });
}

logger.info({ size: config.fleetSize }, 'fleet started');

let stopping = false;
function stopFleet(sig: NodeJS.Signals): void {
  if (stopping) return;
  stopping = true;
  logger.info({ sig }, 'stopping fleet (forwarding SIGTERM to members)');
  for (const child of children) child.kill('SIGTERM');
}

process.on('SIGINT', () => stopFleet('SIGINT'));
process.on('SIGTERM', () => stopFleet('SIGTERM'));
