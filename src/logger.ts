import pino from 'pino';
import { config } from './config.js';

// Pretty (local dev): pino-pretty transport thread. JSON (containers): a SYNCHRONOUS
// stdout destination so logs flush promptly to `docker logs` — the default async
// sonic-boom buffer can otherwise withhold a long-running worker's logs indefinitely.
export const logger = config.logPretty
  ? pino({
      level: config.logLevel,
      base: { worker_id: config.workerId },
      transport: {
        target: 'pino-pretty',
        options: { colorize: true, translateTime: 'SYS:HH:MM:ss.l', ignore: 'pid,hostname' },
      },
    })
  : pino(
      { level: config.logLevel, base: { worker_id: config.workerId } },
      pino.destination({ fd: 1, sync: true }),
    );

export type Logger = typeof logger;
