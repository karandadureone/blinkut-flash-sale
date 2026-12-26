import fs from 'node:fs';
import path from 'node:path';
import { Pool, type PoolClient, type QueryResult, type QueryResultRow } from 'pg';
import { envInt } from './env';
import { createLogger } from './logger';
import { domain } from './metrics';

export function createPool(service: string, connectionString: string, maxConnections?: number): Pool {
  const pool = new Pool({
    connectionString,
    max: maxConnections ?? envInt('DB_POOL_MAX', 20),
    connectionTimeoutMillis: envInt('DB_CONNECT_TIMEOUT_MS', 3000),
    idleTimeoutMillis: 30_000,
    application_name: service,
  });
  const log = createLogger(service);
  pool.on('error', (err) => log.error({ err }, 'idle postgres client error'));

  const timer = setInterval(() => {
    domain.dbPoolConnections.set({ service, state: 'total' }, pool.totalCount);
    domain.dbPoolConnections.set({ service, state: 'idle' }, pool.idleCount);
    domain.dbPoolConnections.set({ service, state: 'waiting' }, pool.waitingCount);
  }, 1000);
  timer.unref();
  return pool;
}

export async function withTransaction<T>(pool: Pool, fn: (client: PoolClient) => Promise<T>): Promise<T> {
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
      // ignore rollback failure; connection is released and discarded if broken
    }
    throw err;
  } finally {
    client.release();
  }
}

export async function withSessionAdvisoryLock<T>(
  pool: Pool,
  namespace: string,
  key: string,
  fn: (client: PoolClient) => Promise<T>,
): Promise<T> {
  const client = await pool.connect();
  let locked = false;
  try {
    await client.query('SELECT pg_advisory_lock(hashtext($1), hashtext($2))', [namespace, key]);
    locked = true;
    return await fn(client);
  } finally {
    if (locked) {
      try {
        await client.query('SELECT pg_advisory_unlock(hashtext($1), hashtext($2))', [namespace, key]);
      } catch {
        // connection release below discards a broken session, which also releases the lock
      }
    }
    client.release();
  }
}

export async function runMigrations(pool: Pool, migrationsDir: string): Promise<string[]> {
  const dir = path.resolve(migrationsDir);
  const files = fs
    .readdirSync(dir)
    .filter((f) => f.endsWith('.sql'))
    .sort();
  const client = await pool.connect();
  const applied: string[] = [];
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS _migrations (
        name text PRIMARY KEY,
        applied_at timestamptz NOT NULL DEFAULT now()
      )
    `);
    for (const file of files) {
      await client.query('BEGIN');
      try {
        await client.query("SELECT pg_advisory_xact_lock(hashtext('blinkut_migrations'))");
        const exists = await client.query('SELECT 1 FROM _migrations WHERE name = $1', [file]);
        if ((exists.rowCount ?? 0) === 0) {
          const sql = fs.readFileSync(path.join(dir, file), 'utf8');
          await client.query(sql);
          await client.query('INSERT INTO _migrations (name) VALUES ($1)', [file]);
          applied.push(file);
        }
        await client.query('COMMIT');
      } catch (err) {
        await client.query('ROLLBACK');
        throw err;
      }
    }
    return applied;
  } finally {
    client.release();
  }
}

export async function queryOne<T extends QueryResultRow = QueryResultRow>(
  pool: Pool | PoolClient,
  text: string,
  params: unknown[] = [],
): Promise<T | null> {
  const res: QueryResult<T> = await pool.query<T>(text, params);
  return res.rows[0] ?? null;
}

export async function queryMany<T extends QueryResultRow = QueryResultRow>(
  pool: Pool | PoolClient,
  text: string,
  params: unknown[] = [],
): Promise<T[]> {
  const res: QueryResult<T> = await pool.query<T>(text, params);
  return res.rows;
}
