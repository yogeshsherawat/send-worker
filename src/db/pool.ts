import pg from 'pg';
import { config } from '../config.js';

const { Pool } = pg;

/**
 * One pool per process. Workers share a single Postgres; the DB is the source of truth
 * for the lease, the state machine, and the per-mailbox cap.
 */
export const pool = new Pool({
  connectionString: config.databaseUrl,
  max: Math.max(4, config.sendConcurrency + 2),
  application_name: `send-worker:${config.workerId}`,
});

export type PoolClient = pg.PoolClient;

/** Run a function inside a transaction, committing on success and rolling back on error. */
export async function withTransaction<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      // ignore rollback failure; original error is what matters
    }
    throw err;
  } finally {
    client.release();
  }
}

export async function closePool(): Promise<void> {
  await pool.end();
}
