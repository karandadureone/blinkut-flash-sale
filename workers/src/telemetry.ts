import type { Repo } from './repo';
import { logRowToEntry, type LogRow } from './ops';
import { envBool, envStr, type Env, parseIsoMs } from './util';

// Histogram buckets shared with the Prometheus text endpoint and tests.
export const LATENCY_BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1, 2, 5] as const;
const LATENCY_SLOTS = LATENCY_BUCKETS.length + 1;
const LOG_BATCH_SIZE = 200;
const LOG_MAX_BATCHES = 10;

export interface TelemetryPushResult {
  ok: boolean;
  due?: boolean;
  metricsSeries: number;
  metricsPayloadBytes: number;
  logsPushed: number;
  error?: string;
}

function ns(ms: number): string {
  return (BigInt(Math.max(0, Math.trunc(ms))) * 1_000_000n).toString();
}

function basicAuth(user: string, token: string): string {
  return `Basic ${btoa(`${user}:${token}`)}`;
}

function getMeta(repo: Repo, key: string): string | null {
  const row = repo.get<{ value: string }>('SELECT value FROM meta WHERE key = ?', key);
  return row ? row.value : null;
}

function setMeta(repo: Repo, key: string, value: string): void {
  repo.run(
    'INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value',
    key,
    value,
  );
}

export function telemetryConfigured(env: Env): boolean {
  if (!envBool(env, 'GRAFANA_TELEMETRY_ENABLED', true)) return false;
  const token = envStr(env, 'GRAFANA_INGEST_TOKEN', '');
  const otlp = envStr(env, 'GRAFANA_OTLP_URL', 'https://otlp-gateway-prod-ap-south-1.grafana.net/otlp/v1/metrics');
  const loki = envStr(env, 'GRAFANA_LOKI_URL', 'https://logs-prod-028.grafana.net/loki/api/v1/push');
  return Boolean(token && otlp && loki);
}

export function telemetryEnv(env: Env): string {
  return envStr(env, 'GRAFANA_TELEMETRY_ENV', 'production');
}

/** Record one request in the persistent (non-pruned) latency histogram. */
export function recordRequestLatency(
  repo: Repo,
  service: string,
  method: string,
  route: string,
  status: number,
  durationSeconds: number,
): void {
  const existing = repo.get<{ buckets: string; count: number; sum_ms: number }>(
    'SELECT buckets, count, sum_ms FROM request_latency_totals WHERE service = ? AND method = ? AND route = ? AND status = ?',
    service,
    method,
    route,
    status,
  );
  const counts = new Array<number>(LATENCY_SLOTS).fill(0);
  if (existing) {
    try {
      const parsed = JSON.parse(existing.buckets) as unknown;
      if (Array.isArray(parsed)) {
        for (let i = 0; i < LATENCY_SLOTS; i++) counts[i] = Number(parsed[i] ?? 0) || 0;
      }
    } catch {
      // start fresh if a corrupted row is encountered
    }
  }
  let slot = LATENCY_BUCKETS.findIndex((b) => durationSeconds <= b);
  if (slot < 0) slot = LATENCY_BUCKETS.length;
  counts[slot] = (counts[slot] ?? 0) + 1;
  const count = (existing ? Number(existing.count) : 0) + 1;
  const sumMs = (existing ? Number(existing.sum_ms) : 0) + durationSeconds * 1000;
  repo.run(
    `INSERT INTO request_latency_totals (service, method, route, status, buckets, count, sum_ms)
     VALUES (?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(service, method, route, status) DO UPDATE SET
       buckets = excluded.buckets, count = excluded.count, sum_ms = excluded.sum_ms`,
    service,
    method,
    route,
    status,
    JSON.stringify(counts),
    count,
    sumMs,
  );
}

interface LatencyRow {
  service: string;
  method: string;
  route: string;
  status: number;
  buckets: string;
  count: number;
  sum_ms: number;
}

export function readLatencyHistograms(repo: Repo): Array<{
  labels: Record<string, string>;
  bucketCounts: number[];
  count: number;
  sumSeconds: number;
}> {
  const rows = repo.all<LatencyRow>(
    'SELECT service, method, route, status, buckets, count, sum_ms FROM request_latency_totals ORDER BY service, method, route, status',
  );
  const out: Array<{
    labels: Record<string, string>;
    bucketCounts: number[];
    count: number;
    sumSeconds: number;
  }> = [];
  for (const row of rows) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(row.buckets);
    } catch {
      parsed = null;
    }
    if (!Array.isArray(parsed)) continue;
    const bucketCounts = new Array<number>(LATENCY_SLOTS).fill(0);
    for (let i = 0; i < LATENCY_SLOTS; i++) bucketCounts[i] = Number(parsed[i] ?? 0) || 0;
    out.push({
      labels: {
        service: row.service,
        method: row.method,
        route: row.route,
        status: String(row.status),
      },
      bucketCounts,
      count: Number(row.count),
      sumSeconds: Number(row.sum_ms) / 1000,
    });
  }
  return out;
}

function attrs(labels: Record<string, string>): Array<{ key: string; value: { stringValue: string } }> {
  return Object.keys(labels)
    .sort()
    .map((key) => ({ key, value: { stringValue: String(labels[key] ?? '') } }));
}

function parseLabels(raw: string, fallbackService: string): Record<string, string> {
  const labels: Record<string, string> = {};
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    for (const [k, v] of Object.entries(parsed)) labels[k] = String(v);
  } catch {
    // ignore malformed labels
  }
  if (!labels.service) labels.service = fallbackService;
  return labels;
}

export function buildOtlpMetricsPayload(
  repo: Repo,
  env: Env,
  nowMs: number,
  startMs: number,
): { payload: unknown; seriesCount: number } {
  const startNs = ns(startMs);
  const timeNs = ns(nowMs);
  const metrics: Array<Record<string, unknown>> = [];
  let seriesCount = 0;

  const totals = repo.all<{ name: string; service: string; labels: string; value: number }>(
    'SELECT name, service, labels, value FROM metric_totals ORDER BY name, service, labels',
  );
  const byName = new Map<string, Array<{ labels: Record<string, string>; value: number }>>();
  for (const row of totals) {
    const labels = parseLabels(row.labels, row.service);
    const list = byName.get(row.name) ?? [];
    list.push({ labels, value: Number(row.value) });
    byName.set(row.name, list);
  }
  for (const [name, points] of byName) {
    const dataPoints = points.map((p) => ({
      attributes: attrs(p.labels),
      startTimeUnixNano: startNs,
      timeUnixNano: timeNs,
      asDouble: p.value,
    }));
    seriesCount += dataPoints.length;
    metrics.push({
      name,
      sum: {
        dataPoints,
        aggregationTemporality: 2,
        isMonotonic: true,
      },
    });
  }

  // Persistent latency histogram (pruned request rows do not affect this series).
  const histograms = readLatencyHistograms(repo);
  if (histograms.length > 0) {
    const dataPoints = histograms.map((h) => ({
      attributes: attrs(h.labels),
      startTimeUnixNano: startNs,
      timeUnixNano: timeNs,
      count: String(h.count),
      sum: h.sumSeconds,
      explicitBounds: [...LATENCY_BUCKETS],
      bucketCounts: h.bucketCounts.map((c) => String(c)),
    }));
    seriesCount += dataPoints.length;
    metrics.push({
      name: 'http_request_duration_seconds',
      histogram: {
        dataPoints,
        aggregationTemporality: 2,
      },
    });
  }

  // Outbox gauges. The Worker has a single SQLite outbox; derive per-producer series
  // so the existing dashboard panels and alert rules keep working.
  const outboxRows = repo.all<{ topic: string; c: number; oldest: string | null }>(
    'SELECT topic, count(*) AS c, min(created_at) AS oldest FROM outbox WHERE published_at IS NULL GROUP BY topic',
  );
  const outboxByService = new Map<string, { count: number; oldestMs: number | null }>();
  for (const row of outboxRows) {
    const service = row.topic === 'order.events' ? 'checkout' : 'inventory';
    const current = outboxByService.get(service) ?? { count: 0, oldestMs: null };
    current.count += Number(row.c);
    if (row.oldest) {
      const ms = parseIsoMs(row.oldest);
      if (ms > 0 && (current.oldestMs === null || ms < current.oldestMs)) current.oldestMs = ms;
    }
    outboxByService.set(service, current);
  }
  const outboxPoints: Array<Record<string, unknown>> = [];
  const lagPoints: Array<Record<string, unknown>> = [];
  for (const service of ['inventory', 'checkout']) {
    const entry = outboxByService.get(service) ?? { count: 0, oldestMs: null };
    const labels = { service };
    const lagSeconds = entry.oldestMs === null ? 0 : Math.max(0, (nowMs - entry.oldestMs) / 1000);
    outboxPoints.push({
      attributes: attrs(labels),
      timeUnixNano: timeNs,
      asDouble: entry.count,
    });
    lagPoints.push({
      attributes: attrs(labels),
      timeUnixNano: timeNs,
      asDouble: lagSeconds,
    });
    seriesCount += 2;
  }
  metrics.push({
    name: 'outbox_unpublished',
    gauge: { dataPoints: outboxPoints },
  });
  metrics.push({
    name: 'outbox_lag_seconds',
    gauge: { dataPoints: lagPoints },
  });

  return {
    payload: {
      resourceMetrics: [
        {
          resource: {
            attributes: [
              { key: 'service.name', value: { stringValue: 'blinkut-worker' } },
              { key: 'deployment.environment', value: { stringValue: telemetryEnv(env) } },
            ],
          },
          scopeMetrics: [
            {
              scope: { name: 'blinkut-worker', version: '1.0.0' },
              metrics,
            },
          ],
        },
      ],
    },
    seriesCount,
  };
}

async function pushMetrics(repo: Repo, env: Env, nowMs: number): Promise<{ ok: boolean; series: number; bytes: number; error?: string }> {
  const token = envStr(env, 'GRAFANA_INGEST_TOKEN', '');
  const url = envStr(env, 'GRAFANA_OTLP_URL', 'https://otlp-gateway-prod-ap-south-1.grafana.net/otlp/v1/metrics');
  const user = envStr(env, 'GRAFANA_OTLP_USER', '1980581');
  let startMs = Number(getMeta(repo, 'grafana_telemetry_started_ms') ?? 0);
  if (!Number.isFinite(startMs) || startMs <= 0) {
    startMs = nowMs;
    setMeta(repo, 'grafana_telemetry_started_ms', String(startMs));
  }
  const { payload, seriesCount } = buildOtlpMetricsPayload(repo, env, nowMs, startMs);
  const body = JSON.stringify(payload);
  try {
    const res = await fetch(url, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: basicAuth(user, token),
      },
      body,
    });
    if (!res.ok) {
      const text = await res.text().catch(() => '');
      return { ok: false, series: seriesCount, bytes: body.length, error: `otlp ${res.status}: ${text.slice(0, 200)}` };
    }
    return { ok: true, series: seriesCount, bytes: body.length };
  } catch (err) {
    return {
      ok: false,
      series: seriesCount,
      bytes: body.length,
      error: `otlp fetch failed: ${err instanceof Error ? err.message : String(err)}`,
    };
  }
}

interface LogIdRow extends LogRow {
  id: number;
}

async function pushLogs(repo: Repo, env: Env): Promise<{ ok: boolean; pushed: number; error?: string }> {
  const token = envStr(env, 'GRAFANA_INGEST_TOKEN', '');
  const url = envStr(env, 'GRAFANA_LOKI_URL', 'https://logs-prod-028.grafana.net/loki/api/v1/push');
  const user = envStr(env, 'GRAFANA_LOKI_USER', '1938354');
  const cursorRaw = getMeta(repo, 'grafana_log_cursor_id');
  let cursor = Number(cursorRaw ?? 0);
  if (!Number.isFinite(cursor) || cursor < 0) cursor = 0;
  let pushed = 0;
  for (let batch = 0; batch < LOG_MAX_BATCHES; batch++) {
    const rows = repo.all<LogIdRow>(
      'SELECT * FROM logs WHERE id > ? ORDER BY id ASC LIMIT ?',
      cursor,
      LOG_BATCH_SIZE,
    );
    if (rows.length === 0) break;
    const streams = new Map<string, { stream: Record<string, string>; values: [string, string][] }>();
    for (const row of rows) {
      const entry = logRowToEntry(row);
      const key = `${row.service}\u0000${row.level}`;
      let stream = streams.get(key);
      if (!stream) {
        stream = {
          stream: {
            service: row.service,
            level: row.level,
            env: telemetryEnv(env),
            job: 'blinkut-worker',
          },
          values: [],
        };
        streams.set(key, stream);
      }
      stream.values.push([ns(row.ts), JSON.stringify(entry.raw)]);
    }
    try {
      const res = await fetch(url, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: basicAuth(user, token),
        },
        body: JSON.stringify({ streams: [...streams.values()] }),
      });
      if (!res.ok) {
        const text = await res.text().catch(() => '');
        return { ok: false, pushed, error: `loki ${res.status}: ${text.slice(0, 200)}` };
      }
    } catch (err) {
      return {
        ok: false,
        pushed,
        error: `loki fetch failed: ${err instanceof Error ? err.message : String(err)}`,
      };
    }
    const lastId = rows[rows.length - 1]!.id;
    cursor = lastId;
    setMeta(repo, 'grafana_log_cursor_id', String(cursor));
    pushed += rows.length;
    if (rows.length < LOG_BATCH_SIZE) break;
  }
  return { ok: true, pushed };
}

export async function pushTelemetry(repo: Repo, env: Env, nowMs: number): Promise<TelemetryPushResult> {
  if (!telemetryConfigured(env)) {
    return { ok: true, metricsSeries: 0, metricsPayloadBytes: 0, logsPushed: 0, error: 'disabled' };
  }
  const metrics = await pushMetrics(repo, env, nowMs);
  const logs = await pushLogs(repo, env);
  const ok = metrics.ok && logs.ok;
  const error = metrics.error ?? logs.error;
  setMeta(repo, 'grafana_telemetry_last_push_ms', String(nowMs));
  setMeta(repo, 'grafana_telemetry_last_ok', ok ? '1' : '0');
  if (error) setMeta(repo, 'grafana_telemetry_last_error', error.slice(0, 500));
  else repo.run("DELETE FROM meta WHERE key = 'grafana_telemetry_last_error'");
  return {
    ok,
    metricsSeries: metrics.series,
    metricsPayloadBytes: metrics.bytes,
    logsPushed: logs.pushed,
    ...(error ? { error } : {}),
  };
}
