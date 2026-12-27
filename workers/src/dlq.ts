import type { Engine } from './engine';
import { applyInventoryEvent } from './catalog';
import { applyOrderNotification } from './notifications';
import { TOPICS, type EventEnvelope } from './events';
import { AppError, envBool, nowIso } from './util';

interface DlqRow {
  id: number;
  dlq_topic: string;
  original_topic: string | null;
  original_key: string | null;
  original_event: string | null;
  consumer: string | null;
  error: string | null;
  attempts: number;
  failed_at: string;
}

interface OutboxRow {
  id: number;
  event_id: string;
  topic: string;
  key: string;
  payload: string;
  created_at: string;
  published_at: string | null;
  attempts: number;
  last_error: string | null;
}

export function requireEvalMode(eng: Engine): void {
  if (!envBool(eng.env, 'EVAL_MODE', false)) throw new AppError(404, 'NOT_FOUND', 'Not found');
}

function parseJson(raw: string | null): unknown {
  if (!raw) return null;
  try {
    return JSON.parse(raw) as unknown;
  } catch {
    return raw;
  }
}

export function listOutboxEvents(
  eng: Engine,
  opts: { topic?: string; afterId?: number; limit?: number },
): Record<string, unknown> {
  const topic = opts.topic && opts.topic.trim() ? opts.topic.trim() : TOPICS.INVENTORY;
  const afterId = Math.max(0, Math.trunc(opts.afterId ?? 0));
  const limit = Math.max(1, Math.min(10_000, Math.trunc(opts.limit ?? 1000)));
  const total = eng.repo.get<{ c: number }>('SELECT count(*) AS c FROM outbox WHERE topic = ?', topic);
  const rows = eng.repo.all<OutboxRow>(
    'SELECT * FROM outbox WHERE topic = ? AND id > ? ORDER BY id ASC LIMIT ?',
    topic,
    afterId,
    limit,
  );
  return {
    topic,
    total: Number(total?.c ?? 0),
    count: rows.length,
    next_after_id: rows.length === limit ? rows[rows.length - 1]!.id : null,
    events: rows.map((r) => ({
      id: r.id,
      event_id: r.event_id,
      topic: r.topic,
      key: r.key,
      event: parseJson(r.payload),
      created_at: r.created_at,
      published_at: r.published_at,
      attempts: Number(r.attempts),
      last_error: r.last_error,
    })),
  };
}

export function listDlq(eng: Engine, limitRaw = 100): Record<string, unknown> {
  const limit = Math.max(1, Math.min(1000, Math.trunc(limitRaw)));
  const total = eng.repo.get<{ c: number }>('SELECT count(*) AS c FROM dlq');
  const rows = eng.repo.all<DlqRow>('SELECT * FROM dlq ORDER BY id ASC LIMIT ?', limit);
  return {
    count: Number(total?.c ?? 0),
    events: rows.map((r) => ({
      id: r.id,
      dlq_topic: r.dlq_topic,
      original_topic: r.original_topic,
      original_key: r.original_key,
      original_event: parseJson(r.original_event),
      consumer: r.consumer,
      error: r.error,
      attempts: Number(r.attempts),
      failed_at: r.failed_at,
    })),
  };
}

export function replayDlqRecord(eng: Engine, id: number): Record<string, unknown> {
  const row = eng.repo.get<DlqRow>('SELECT * FROM dlq WHERE id = ?', id);
  if (!row) throw new AppError(404, 'DLQ_RECORD_NOT_FOUND', 'DLQ record not found');
  let event: EventEnvelope;
  try {
    const parsed = JSON.parse(row.original_event ?? '') as Partial<EventEnvelope>;
    if (!parsed || typeof parsed.id !== 'string' || typeof parsed.type !== 'string' || !parsed.data) {
      throw new Error('original_event is not a valid event envelope');
    }
    event = parsed as EventEnvelope;
  } catch (err) {
    throw new AppError(422, 'DLQ_REPLAY_FAILED', err instanceof Error ? err.message : String(err));
  }
  let result: 'processed' | 'duplicate';
  try {
    result = eng.tx(() => {
      if (row.original_topic === TOPICS.INVENTORY) return applyInventoryEvent(eng, event);
      if (row.original_topic === TOPICS.ORDERS) return applyOrderNotification(eng, event);
      throw new Error(`Unsupported original topic: ${row.original_topic}`);
    });
  } catch (err) {
    eng.log(row.original_topic === TOPICS.ORDERS ? 'notification' : 'catalog', 'error', 'DLQ replay failed', {
      event_id: event.id,
      fields: { dlq_id: id, topic: row.original_topic, error: err instanceof Error ? err.message : String(err) },
    });
    throw new AppError(422, 'DLQ_REPLAY_FAILED', err instanceof Error ? err.message : String(err));
  }
  const service = row.original_topic === TOPICS.ORDERS ? 'notification' : 'catalog';
  eng.log(service, 'info', 'DLQ record replayed', {
    event_id: event.id,
    fields: { dlq_id: id, topic: row.original_topic, result },
  });
  return {
    id: row.id,
    original_topic: row.original_topic,
    event_id: event.id,
    result,
    retained_for_audit: true,
  };
}

/** EVAL_MODE test hook: enqueue an event into the outbox and process it (poison events land in DLQ). */
export function seedOutboxEvent(
  eng: Engine,
  body: { topic?: string; key?: string; event?: Partial<EventEnvelope> },
): Record<string, unknown> {
  requireEvalMode(eng);
  const event = body?.event;
  if (!event || typeof event !== 'object' || typeof event.id !== 'string' || typeof event.type !== 'string' || !event.data) {
    throw new AppError(400, 'VALIDATION_ERROR', 'Body requires event {id,type,occurred_at,data}');
  }
  const topic =
    typeof body.topic === 'string' && body.topic
      ? body.topic
      : event.type.startsWith('order.')
        ? TOPICS.ORDERS
        : TOPICS.INVENTORY;
  const normalized: EventEnvelope = {
    id: event.id,
    type: event.type,
    occurred_at: typeof event.occurred_at === 'string' ? event.occurred_at : nowIso(),
    producer: typeof event.producer === 'string' ? event.producer : 'eval',
    correlation_id: typeof event.correlation_id === 'string' ? event.correlation_id : 'eval',
    causation_id: typeof event.causation_id === 'string' ? event.causation_id : 'eval',
    data: event.data,
  };
  const key = typeof body.key === 'string' && body.key ? body.key : `eval:${event.id}`;
  eng.tx(() => {
    eng.enqueueOutbox(topic, key, normalized);
  });
  return { enqueued: true, topic, key, event_id: normalized.id };
}

/** EVAL_MODE test hook: insert a valid DLQ record to exercise operator replay without waiting for a real outage. */
export function seedDlqRecord(eng: Engine, body: Record<string, any>): Record<string, unknown> {
  requireEvalMode(eng);
  const event = body?.event;
  if (!event || typeof event !== 'object' || typeof event.id !== 'string' || typeof event.type !== 'string' || !event.data) {
    throw new AppError(400, 'VALIDATION_ERROR', 'Body requires event {id,type,occurred_at,data}');
  }
  const originalTopic =
    typeof body.original_topic === 'string' && body.original_topic
      ? body.original_topic
      : event.type.startsWith('order.')
        ? TOPICS.ORDERS
        : TOPICS.INVENTORY;
  const dlqTopic = typeof body.dlq_topic === 'string' && body.dlq_topic
    ? body.dlq_topic
    : originalTopic === TOPICS.ORDERS
      ? TOPICS.ORDERS_DLQ
      : TOPICS.INVENTORY_DLQ;
  const consumer =
    typeof body.consumer === 'string' && body.consumer
      ? body.consumer
      : originalTopic === TOPICS.ORDERS
        ? 'notification-worker'
        : 'catalog-projection';
  const error = typeof body.error === 'string' && body.error ? body.error : 'simulated: original delivery failed';
  const attempts = Number.isFinite(Number(body.attempts)) ? Math.max(1, Math.trunc(Number(body.attempts))) : 3;
  const failedAt = typeof body.failed_at === 'string' && body.failed_at ? body.failed_at : nowIso();
  const key = typeof body.original_key === 'string' && body.original_key ? body.original_key : `eval:${event.id}`;
  let id = 0;
  eng.tx(() => {
    eng.repo.run(
      'INSERT INTO dlq (dlq_topic, original_topic, original_key, original_event, consumer, error, attempts, failed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
      dlqTopic,
      originalTopic,
      key,
      JSON.stringify(event),
      consumer,
      error,
      attempts,
      failedAt,
    );
    const row = eng.repo.get<{ id: number }>('SELECT max(id) AS id FROM dlq');
    id = Number(row?.id ?? 0);
  });
  return { id, dlq_topic: dlqTopic, original_topic: originalTopic, event_id: event.id };
}
