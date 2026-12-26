import type { Producer } from 'kafkajs';
import type { Pool, PoolClient } from 'pg';
import { runWithCorrelation } from './correlation';
import { sleep } from './env';
import type { EventEnvelope } from './events';
import { domain } from './metrics';

export async function enqueueOutbox(
  client: PoolClient,
  topic: string,
  key: string,
  event: EventEnvelope<unknown>,
): Promise<void> {
  await client.query(
    `INSERT INTO outbox (event_id, topic, key, payload)
     VALUES ($1, $2, $3, $4::jsonb)`,
    [event.id, topic, key, JSON.stringify(event)],
  );
}

interface OutboxRow {
  id: string;
  event_id: string;
  topic: string;
  key: string;
  payload: EventEnvelope<unknown>;
}

export interface RelayLogger {
  error(obj: unknown, msg?: string): void;
  warn(obj: unknown, msg?: string): void;
  info(obj: unknown, msg?: string): void;
  debug(obj: unknown, msg?: string): void;
}

export interface OutboxRelayOptions {
  pool: Pool;
  producer: Producer;
  service: string;
  logger: RelayLogger;
  pollMs?: number;
  batchSize?: number;
}

export interface OutboxRelayHandle {
  stop: () => Promise<void>;
  runOnce: () => Promise<number>;
}

export function startOutboxRelay(opts: OutboxRelayOptions): OutboxRelayHandle {
  const { pool, producer, service, logger } = opts;
  const pollMs = opts.pollMs ?? 150;
  const batchSize = opts.batchSize ?? 200;
  let stopped = false;
  let running = false;
  let timer: NodeJS.Timeout | undefined;
  let inFlight: Promise<number> | null = null;

  async function refreshLag(): Promise<void> {
    const res = await pool.query<{ count: number; lag: number }>(
      `SELECT count(*)::int AS count,
              COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0)::float AS lag
       FROM outbox WHERE published_at IS NULL`,
    );
    const row = res.rows[0];
    domain.outboxUnpublished.set({ service }, row?.count ?? 0);
    domain.outboxLagSeconds.set({ service }, row?.lag ?? 0);
  }

  async function runOnce(): Promise<number> {
    const res = await pool.query<OutboxRow>(
      `SELECT id::text AS id, event_id, topic, key, payload
       FROM outbox
       WHERE published_at IS NULL
       ORDER BY id ASC
       LIMIT $1`,
      [batchSize],
    );
    const rows = res.rows;
    if (rows.length === 0) {
      await refreshLag();
      return 0;
    }
    const publishedIds: string[] = [];
    try {
      for (const row of rows) {
        await runWithCorrelation(row.payload.correlation_id, async () => {
          await producer.send({
            topic: row.topic,
            acks: -1,
            messages: [
              {
                key: row.key,
                value: JSON.stringify(row.payload),
                headers: {
                  'x-event-id': row.event_id,
                  'x-event-type': String(row.payload.type),
                  'x-correlation-id': row.payload.correlation_id,
                },
              },
            ],
          });
        });
        publishedIds.push(row.id);
        domain.outboxPublished.inc({ service, topic: row.topic });
      }
    } catch (err) {
      logger.error({ err, published: publishedIds.length, batch: rows.length }, 'outbox publish failed; will retry');
    } finally {
      if (publishedIds.length > 0) {
        await pool.query('UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])', [publishedIds]);
      }
    }
    await refreshLag();
    return publishedIds.length;
  }

  async function loop(): Promise<void> {
    if (stopped || running) return;
    running = true;
    try {
      inFlight = runOnce();
      await inFlight;
    } catch (err) {
      logger.error({ err }, 'outbox relay iteration failed');
    } finally {
      running = false;
      inFlight = null;
      if (!stopped) timer = setTimeout(() => void loop(), pollMs);
    }
  }

  void loop();

  return {
    runOnce: async () => {
      while (running) await sleep(10);
      return runOnce();
    },
    stop: async () => {
      stopped = true;
      if (timer) clearTimeout(timer);
      if (inFlight) await inFlight.catch(() => undefined);
    },
  };
}
