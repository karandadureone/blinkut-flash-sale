import { ZodError } from 'zod';
import { SCHEMA_SQL } from './schema';
import { Repo } from './repo';
import {
  AppError,
  Env,
  envInt,
  errorToResponse,
  headerString,
  isAppError,
  newCorrelationId,
  newId,
  normalizeCorrelationId,
  nowIso,
  parseIsoMs,
  retryAfterSecondsFromMs,
  type UserTokenPayload,
} from './util';
import { dlqTopicFor, TOPICS, type EventEnvelope } from './events';
import { applyInventoryEvent } from './catalog';
import { applyOrderNotification } from './notifications';
import { routeRequest, type RequestMeta } from './router';
import { pushTelemetry, recordRequestLatency, telemetryConfigured, type TelemetryPushResult } from './telemetry';

export interface EngineOpts {
  transactionSync: <T>(fn: () => T) => T;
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

export interface LogOpts {
  correlation_id?: string | null;
  order_id?: string | null;
  event_id?: string | null;
  route?: string | null;
  status?: number | null;
  fields?: Record<string, unknown>;
}

export class Engine {
  readonly repo: Repo;
  readonly env: Env;
  private readonly transactionSync: <T>(fn: () => T) => T;
  private txDepth = 0;
  private processingOutbox = false;

  constructor(repo: Repo, env: Env, opts: EngineOpts) {
    this.repo = repo;
    this.env = env;
    this.transactionSync = opts.transactionSync;
  }

  initSchema(): void {
    for (const raw of SCHEMA_SQL.split(';')) {
      const stmt = raw.trim();
      if (!stmt) continue;
      // Keep leading comments attached to statements; SQLite accepts them.
      this.repo.exec(stmt);
    }
  }

  /** Run a synchronous transaction; nested calls join the outer transaction. */
  tx<T>(fn: () => T): T {
    if (this.txDepth > 0) return fn();
    const result = this.txRunner(fn);
    if (!this.processingOutbox) this.processOutbox();
    return result;
  }

  txRunner<T>(fn: () => T): T {
    if (this.txDepth > 0) return fn();
    this.txDepth++;
    try {
      return this.transactionSync(fn);
    } finally {
      this.txDepth--;
    }
  }

  log(service: string, level: 'debug' | 'info' | 'warn' | 'error', msg: string, opts: LogOpts = {}): void {
    try {
      this.repo.run(
        'INSERT INTO logs (ts, service, level, msg, correlation_id, order_id, event_id, route, status, fields) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        Date.now(),
        service,
        level,
        msg,
        opts.correlation_id ?? null,
        opts.order_id ?? null,
        opts.event_id ?? null,
        opts.route ?? null,
        opts.status ?? null,
        opts.fields ? JSON.stringify(opts.fields) : null,
      );
    } catch {
      // Observability must never break request handling.
    }
  }

  inc(name: string, service: string, labels: Record<string, string | number> = {}, value = 1): void {
    const lbls: Record<string, string> = {};
    for (const [k, v] of Object.entries(labels)) lbls[k] = String(v);
    if (!lbls.service) lbls.service = service;
    const labelsJson = JSON.stringify(lbls);
    const ts = Date.now();
    this.repo.run(
      'INSERT INTO domain_metrics (ts, name, service, labels, value) VALUES (?, ?, ?, ?, ?)',
      ts,
      name,
      service,
      labelsJson,
      value,
    );
    this.repo.run(
      `INSERT INTO metric_totals (name, service, labels, value) VALUES (?, ?, ?, ?)
       ON CONFLICT(name, service, labels) DO UPDATE SET value = metric_totals.value + excluded.value`,
      name,
      service,
      labelsJson,
      value,
    );
  }

  enqueueOutbox(topic: string, key: string, event: EventEnvelope<unknown>): void {
    this.repo.run(
      'INSERT INTO outbox (event_id, topic, key, payload, created_at) VALUES (?, ?, ?, ?, ?)',
      event.id,
      topic,
      key,
      JSON.stringify(event),
      nowIso(),
    );
  }

  processOutbox(): void {
    if (this.processingOutbox) return;
    this.processingOutbox = true;
    try {
      for (;;) {
        const rows = this.repo.all<OutboxRow>(
          'SELECT * FROM outbox WHERE published_at IS NULL ORDER BY id ASC LIMIT 200',
        );
        if (rows.length === 0) break;
        for (const row of rows) {
          try {
            this.txRunner(() => {
              const event = JSON.parse(row.payload) as EventEnvelope;
              const consumerService = row.topic === TOPICS.INVENTORY ? 'catalog' : 'notification';
              let result: 'processed' | 'duplicate';
              if (row.topic === TOPICS.INVENTORY) result = applyInventoryEvent(this, event);
              else if (row.topic === TOPICS.ORDERS) result = applyOrderNotification(this, event);
              else throw new Error(`Unsupported outbox topic: ${row.topic}`);
              this.inc('events_processed_total', consumerService, { service: consumerService, topic: row.topic, result }, 1);
              this.repo.run(
                'UPDATE outbox SET published_at = ?, attempts = attempts + 1, last_error = NULL WHERE id = ?',
                nowIso(),
                row.id,
              );
              const producerService = row.topic === TOPICS.INVENTORY ? 'inventory' : 'checkout';
              this.inc('outbox_published_total', producerService, { service: producerService, topic: row.topic }, 1);
            });
          } catch (err) {
            const message = err instanceof Error ? err.message : String(err);
            this.txRunner(() => {
              let eventId: string | null = null;
              let eventType: string | null = null;
              try {
                const parsed = JSON.parse(row.payload) as Partial<EventEnvelope>;
                eventId = typeof parsed.id === 'string' ? parsed.id : null;
                eventType = typeof parsed.type === 'string' ? parsed.type : null;
              } catch {
                // keep nulls
              }
              const consumer = row.topic === TOPICS.INVENTORY ? 'catalog-projection' : 'notification-worker';
              this.repo.run(
                'INSERT INTO dlq (dlq_topic, original_topic, original_key, original_event, consumer, error, attempts, failed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                dlqTopicFor(row.topic),
                row.topic,
                row.key,
                row.payload,
                consumer,
                message,
                1,
                nowIso(),
              );
              this.repo.run(
                'UPDATE outbox SET published_at = ?, attempts = attempts + 1, last_error = ? WHERE id = ?',
                nowIso(),
                message,
                row.id,
              );
              const svc = row.topic === TOPICS.INVENTORY ? 'catalog' : 'notification';
              this.inc('dlq_events_total', svc, { service: svc, topic: dlqTopicFor(row.topic) }, 1);
              this.log(svc, 'error', 'event routed to dead-letter queue', {
                event_id: eventId,
                fields: { topic: row.topic, consumer, error: message, event_type: eventType },
              });
            });
          }
        }
      }
    } finally {
      this.processingOutbox = false;
    }
  }

  consumeBucket(
    key: string,
    capacity: number,
    refillPerSec: number,
    cost = 1,
  ): { allowed: boolean; remaining: number; retryAfterMs: number } {
    const now = Date.now();
    return this.txRunner(() => {
      const row = this.repo.get<{ tokens: number; ts: number }>(
        'SELECT tokens, ts FROM rate_limit_buckets WHERE key = ?',
        key,
      );
      let tokens = row ? Number(row.tokens) : capacity;
      const ts = row ? Number(row.ts) : now;
      const elapsed = Math.max(0, now - ts);
      tokens = Math.min(capacity, tokens + (elapsed / 1000) * refillPerSec);
      if (tokens >= cost) {
        tokens -= cost;
        this.repo.run(
          `INSERT INTO rate_limit_buckets (key, tokens, ts) VALUES (?, ?, ?)
           ON CONFLICT(key) DO UPDATE SET tokens = excluded.tokens, ts = excluded.ts`,
          key,
          tokens,
          now,
        );
        return { allowed: true, remaining: Math.floor(tokens), retryAfterMs: 0 };
      }
      const missing = cost - tokens;
      const retryAfterMs = Math.ceil((missing / Math.max(refillPerSec, 0.001)) * 1000);
      this.repo.run(
        `INSERT INTO rate_limit_buckets (key, tokens, ts) VALUES (?, ?, ?)
         ON CONFLICT(key) DO UPDATE SET tokens = excluded.tokens, ts = excluded.ts`,
        key,
        tokens,
        now,
      );
      return { allowed: false, remaining: Math.floor(tokens), retryAfterMs };
    });
  }

  enforceRateLimit(
    service: string,
    key: string,
    capacity: number,
    refillPerSec: number,
    reason: string,
  ): void {
    const result = this.consumeBucket(key, capacity, refillPerSec);
    if (!result.allowed) {
      this.inc('rate_limited_total', service, { service, reason }, 1);
      throw new AppError(429, 'RATE_LIMITED', 'Too many requests; slow down', {
        retryAfterSeconds: retryAfterSecondsFromMs(result.retryAfterMs),
      });
    }
  }

  requireUser(request: Request): UserTokenPayload {
    const header = request.headers.get('authorization');
    if (!header || !header.startsWith('Bearer ')) {
      throw new AppError(401, 'UNAUTHORIZED', 'Missing Authorization: Bearer <token> header');
    }
    const token = header.slice('Bearer '.length).trim();
    return verifyUserTokenCached(token, this.env);
  }

  hasPendingWork(): boolean {
    const row = this.repo.get<{ c: number }>(
      `SELECT (
         (SELECT count(*) FROM reservations WHERE status = 'RESERVED') +
         (SELECT count(*) FROM orders WHERE status IN ('CREATED', 'PAYMENT_PENDING', 'REFUND_PENDING')) +
         (SELECT count(*) FROM webhook_deliveries WHERE delivered_at IS NULL AND canceled = 0) +
         (SELECT count(*) FROM outbox WHERE published_at IS NULL)
       ) AS c`,
    );
    return Number(row?.c ?? 0) > 0;
  }

  hasScheduledWork(): boolean {
    return this.hasPendingWork() || telemetryConfigured(this.env);
  }

  private setMeta(key: string, value: string): void {
    this.repo.run(
      'INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value',
      key,
      value,
    );
  }

  /** Push metrics/logs to Grafana Cloud when due (force skips the schedule check). */
  async flushTelemetry(force = false): Promise<TelemetryPushResult> {
    if (!telemetryConfigured(this.env)) {
      return { ok: true, due: false, metricsSeries: 0, metricsPayloadBytes: 0, logsPushed: 0, error: 'disabled' };
    }
    const now = Date.now();
    const nextRow = this.repo.get<{ value: string }>(
      "SELECT value FROM meta WHERE key = 'grafana_telemetry_next_ms'",
    );
    const next = nextRow ? Number(nextRow.value) : 0;
    if (!force && Number.isFinite(next) && next > now) {
      return { ok: true, due: false, metricsSeries: 0, metricsPayloadBytes: 0, logsPushed: 0 };
    }
    let result: TelemetryPushResult;
    try {
      result = await pushTelemetry(this.repo, this.env, now);
    } catch (err) {
      result = {
        ok: false,
        metricsSeries: 0,
        metricsPayloadBytes: 0,
        logsPushed: 0,
        error: err instanceof Error ? err.message : String(err),
      };
    }
    const intervalSec = envInt(this.env, 'GRAFANA_TELEMETRY_INTERVAL_SECONDS', 300);
    const retrySec = Math.min(Math.max(10, intervalSec), 60);
    const nextMs = Date.now() + (result.ok ? intervalSec : retrySec) * 1000;
    this.setMeta('grafana_telemetry_next_ms', String(nextMs));
    return { ...result, due: true };
  }

  nextAlarmDelayMs(): number {
    const now = Date.now();
    let earliest = now + 1000;
    const consider = (iso: string | null | undefined) => {
      if (!iso) return;
      const t = parseIsoMs(iso);
      if (t > 0 && t < earliest) earliest = t;
    };
    if (telemetryConfigured(this.env)) {
      try {
        const row = this.repo.get<{ value: string }>(
          "SELECT value FROM meta WHERE key = 'grafana_telemetry_next_ms'",
        );
        const next = row ? Number(row.value) : 0;
        if (!Number.isFinite(next) || next <= now) earliest = Math.min(earliest, now + 50);
        else earliest = Math.min(earliest, next);
      } catch {
        earliest = Math.min(earliest, now + 50);
      }
    }
    try {
      const res = this.repo.get<{ t: string | null }>(
        "SELECT min(expires_at) AS t FROM reservations WHERE status = 'RESERVED'",
      );
      consider(res?.t);
      const dueOrders = this.repo.get<{ c: number }>(
        "SELECT count(*) AS c FROM orders WHERE status = 'REFUND_PENDING' OR (status IN ('CREATED','PAYMENT_PENDING') AND payment_status IN ('SUCCEEDED','FAILED'))",
      );
      if (Number(dueOrders?.c ?? 0) > 0) earliest = Math.min(earliest, now + 1000);
      else {
        const ord = this.repo.get<{ t: string | null }>(
          "SELECT min(payment_deadline) AS t FROM orders WHERE status IN ('CREATED','PAYMENT_PENDING')",
        );
        consider(ord?.t);
      }
      const del = this.repo.get<{ t: string | null }>(
        'SELECT min(next_attempt_at) AS t FROM webhook_deliveries WHERE delivered_at IS NULL AND canceled = 0',
      );
      consider(del?.t);
    } catch {
      // fall back to default cadence
    }
    // Wake exactly at the earliest deadline (bounded to 1h) instead of polling every second;
    // this keeps alarm invocations low enough for the Workers Free daily DO request budget.
    return Math.max(50, Math.min(3_600_000, earliest - now));
  }

  private maybePruneTelemetry(): void {
    const now = Date.now();
    try {
      const row = this.repo.get<{ value: string }>(
        "SELECT value FROM meta WHERE key = 'telemetry_pruned_at'",
      );
      const last = row ? Number(row.value) : 0;
      if (Number.isFinite(last) && now - last < 3_600_000) return;
      this.repo.run(
        "INSERT INTO meta (key, value) VALUES ('telemetry_pruned_at', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        String(now),
      );
      const cutoff = now - 3 * 86_400_000;
      this.repo.run('DELETE FROM logs WHERE ts < ?', cutoff);
      this.repo.run('DELETE FROM requests WHERE ts < ?', cutoff);
      this.repo.run('DELETE FROM domain_metrics WHERE ts < ?', cutoff);
    } catch {
      // retention is best-effort; never fail requests
    }
  }

  async handle(request: Request): Promise<Response> {
    this.maybePruneTelemetry();
    const url = new URL(request.url);
    const correlationId = normalizeCorrelationId(request.headers.get('x-correlation-id')) ?? newCorrelationId();
    const start = performance.now();
    const meta: RequestMeta = { route: 'unmatched', service: 'edge' };
    let response: Response;
    let errorCode: string | null = null;
    try {
      response = await routeRequest(this, request, url, correlationId, meta);
    } catch (err) {
      if (isAppError(err)) errorCode = err.code;
      else if (err instanceof ZodError) errorCode = 'VALIDATION_ERROR';
      else {
        errorCode = 'INTERNAL_ERROR';
        this.log(meta.service, 'error', 'unhandled request error', {
          correlation_id: correlationId,
          route: meta.route,
          fields: { err: err instanceof Error ? `${err.name}: ${err.message}` : String(err) },
        });
      }
      response = errorToResponse(err, correlationId);
    }
    const status = response.status;
    const durationMs = Math.max(0, performance.now() - start);
    try {
      response.headers.set('x-correlation-id', correlationId);
    } catch {
      const headers = new Headers(response.headers);
      headers.set('x-correlation-id', correlationId);
      response = new Response(response.body, { status: response.status, statusText: response.statusText, headers });
    }

    this.instrumentRequest(request.method, meta, status, durationMs, correlationId, errorCode);
    return response;
  }

  private instrumentRequest(
    method: string,
    meta: RequestMeta,
    status: number,
    durationMs: number,
    correlationId: string,
    errorCode: string | null,
  ): void {
    const now = Date.now();
    const labels = {
      service: meta.service,
      method,
      route: meta.route,
      status: String(status),
    };
    try {
      this.txRunner(() => {
        this.repo.run(
          'INSERT INTO requests (ts, service, method, route, status, duration_ms, correlation_id, user_id, error_code) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
          now,
          meta.service,
          method,
          meta.route,
          status,
          Math.round(durationMs * 100) / 100,
          correlationId,
          meta.userId ?? null,
          errorCode,
        );
        recordRequestLatency(this.repo, meta.service, method, meta.route, status, durationMs / 1000);
        this.inc('http_requests_total', meta.service, labels, 1);
        if (status >= 400) this.inc('http_errors_total', meta.service, labels, 1);
        if (
          meta.route !== '/metrics' &&
          meta.route !== '/healthz' &&
          meta.route !== '/readyz' &&
          meta.route !== '/mcp'
        ) {
          const fields = {
            method,
            route: meta.route,
            status,
            latency_ms: Math.round(durationMs * 100) / 100,
            user_id: meta.userId,
          };
          this.log(meta.service, status >= 500 ? 'error' : 'info', status >= 500 ? 'request completed with server error' : 'request completed', {
            correlation_id: correlationId,
            route: meta.route,
            status,
            fields,
          });
        }
      });
    } catch {
      // never fail the request due to telemetry writes
    }
  }

  async runAlarm(): Promise<void> {
    const corr = newCorrelationId();
    try {
      this.txRunner(() => expireDueReservations(this, corr));
    } catch (err) {
      this.log('inventory', 'error', 'reservation expiry sweep failed', {
        correlation_id: corr,
        fields: { err: err instanceof Error ? err.message : String(err) },
      });
    }
    try {
      this.txRunner(() => sweepDueOrders(this, corr));
    } catch (err) {
      this.log('checkout', 'error', 'order timeout sweep failed', {
        correlation_id: corr,
        fields: { err: err instanceof Error ? err.message : String(err) },
      });
    }
    try {
      deliverDueWebhooks(this, corr);
    } catch (err) {
      this.log('mock-psp', 'error', 'mock-psp delivery loop failed', {
        correlation_id: corr,
        fields: { err: err instanceof Error ? err.message : String(err) },
      });
    }
    try {
      this.processOutbox();
    } catch {
      // handled per row
    }
    try {
      await this.flushTelemetry(false);
    } catch {
      // telemetry must never break the alarm sweeper
    }
  }
}

// Imported lazily below to avoid runtime circular import issues with route modules.
import { verifyUserToken } from './util';
function verifyUserTokenCached(token: string, env: Env): UserTokenPayload {
  const secret = typeof env.JWT_SECRET === 'string' && env.JWT_SECRET !== '' ? env.JWT_SECRET : 'dev-jwt-secret-change-me';
  return verifyUserToken(token, secret);
}

import { expireDueReservations } from './inventory';
import { sweepDueOrders } from './checkout';
import { deliverDueWebhooks } from './psp';
