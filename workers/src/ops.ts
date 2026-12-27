import { Repo } from './repo';
import {
  AppError,
  Env,
  envStr,
  formatInTz,
  parseAt,
  parseDurationSeconds,
} from './util';

// ---------------------------------------------------------------------------
// Shared order view / trace
// ---------------------------------------------------------------------------

export function orderView(row: Record<string, any>): Record<string, unknown> {
  const iso = (v: unknown): string | null => {
    if (v === null || v === undefined) return null;
    return typeof v === 'string' ? v : new Date(v as number).toISOString();
  };
  return {
    id: row.id,
    status: row.status,
    user_id: row.user_id,
    reservation_id: row.reservation_id,
    store_id: row.store_id,
    product_id: row.product_id,
    qty: Number(row.qty),
    amount_cents: Number(row.amount_cents),
    currency: row.currency,
    failure_code: row.failure_code ?? null,
    refund_id: row.refund_id ?? null,
    refund_reason: row.refund_reason ?? null,
    cancel_reason: row.cancel_reason ?? null,
    payment: {
      payment_id: row.payment_id ?? null,
      status: row.payment_status,
    },
    payment_deadline: iso(row.payment_deadline),
    created_at: iso(row.created_at),
    updated_at: iso(row.updated_at),
    confirmed_at: iso(row.confirmed_at),
    version: Number(row.version),
  };
}

export function getOrderTraceFromDb(repo: Repo, orderId: string): Record<string, unknown> {
  const order = repo.get<Record<string, any>>('SELECT * FROM orders WHERE id = ?', orderId);
  if (!order) throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  const outboxRows = repo.all<{ payload: string; created_at: string }>(
    "SELECT payload, created_at FROM outbox WHERE topic = 'order.events' AND payload LIKE ? ORDER BY id ASC",
    `%${orderId}%`,
  );
  const timeline: Array<Record<string, unknown>> = [];
  for (const row of outboxRows) {
    try {
      const env = JSON.parse(row.payload) as { id?: string; type?: string; data?: Record<string, any> };
      if (env.data?.order_id !== orderId) continue;
      timeline.push({
        type: env.type ?? null,
        event_id: env.id ?? null,
        at: new Date(row.created_at).toISOString(),
        order_status: env.data?.order_status ?? null,
        reason: env.data?.reason ?? null,
      });
    } catch {
      // ignore malformed outbox payload
    }
  }
  const webhooks = repo.all<Record<string, any>>(
    'SELECT event_id, type, processing_result, received_at FROM payment_webhook_events WHERE order_id = ? ORDER BY received_at ASC',
    orderId,
  );
  return {
    ...orderView(order),
    timeline,
    webhooks: webhooks.map((w) => ({
      event_id: w.event_id,
      type: w.type,
      processing_result: w.processing_result,
      received_at: new Date(w.received_at).toISOString(),
    })),
  };
}

// ---------------------------------------------------------------------------
// Logs access
// ---------------------------------------------------------------------------

export interface LogRow {
  id: number;
  ts: number;
  service: string;
  level: string;
  msg: string;
  correlation_id: string | null;
  order_id: string | null;
  event_id: string | null;
  route: string | null;
  status: number | null;
  fields: string | null;
}

export interface LogEntry {
  timestamp: string;
  service: string;
  level: string;
  msg: string;
  correlation_id?: string;
  order_id?: string;
  event_id?: string;
  route?: string;
  status?: number;
  raw: Record<string, unknown>;
}

function fieldsOf(row: LogRow): Record<string, unknown> {
  if (!row.fields) return {};
  try {
    const parsed = JSON.parse(row.fields) as unknown;
    return parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>) : {};
  } catch {
    return {};
  }
}

export function logRowToEntry(row: LogRow): LogEntry {
  const fields = fieldsOf(row);
  const raw: Record<string, unknown> = {
    timestamp: new Date(row.ts).toISOString(),
    service: row.service,
    level: row.level,
    msg: row.msg,
    ...(row.correlation_id ? { correlation_id: row.correlation_id } : {}),
    ...(row.order_id ? { order_id: row.order_id } : {}),
    ...(row.event_id ? { event_id: row.event_id } : {}),
    ...(row.route ? { route: row.route } : {}),
    ...(row.status !== null && row.status !== undefined ? { status: row.status } : {}),
    ...fields,
  };
  return {
    timestamp: new Date(row.ts).toISOString(),
    service: row.service,
    level: row.level,
    msg: row.msg,
    correlation_id: row.correlation_id ?? undefined,
    order_id: row.order_id ?? undefined,
    event_id: row.event_id ?? undefined,
    route: row.route ?? undefined,
    status: row.status ?? undefined,
    raw,
  };
}

function queryLogRows(
  repo: Repo,
  opts: {
    startMs: number;
    endMs: number;
    serviceRegex?: RegExp;
    levelFilter?: (level: string) => boolean;
    orderId?: string;
    textContains?: string;
    limit?: number;
    forward?: boolean;
  },
): LogRow[] {
  const rows = repo.all<LogRow>(
    'SELECT * FROM logs WHERE ts >= ? AND ts <= ? ORDER BY ts ' + (opts.forward ? 'ASC' : 'DESC') + ', id ' + (opts.forward ? 'ASC' : 'DESC'),
    opts.startMs,
    opts.endMs,
  );
  const out: LogRow[] = [];
  const text = opts.textContains?.toLowerCase();
  for (const row of rows) {
    if (opts.serviceRegex && !opts.serviceRegex.test(row.service)) continue;
    if (opts.levelFilter && !opts.levelFilter(row.level)) continue;
    if (opts.orderId && row.order_id !== opts.orderId) continue;
    if (text && !`${row.msg} ${row.fields ?? ''}`.toLowerCase().includes(text)) continue;
    out.push(row);
    if (out.length >= (opts.limit ?? 500)) break;
  }
  return out;
}

function resolveServiceSelector(selector: string): RegExp {
  const m = /service\s*(=~|!~|=)\s*"((?:[^"\\]|\\.)*)"/.exec(selector);
  if (!m) return /^$/;
  const op = m[1];
  const value = m[2]!.replace(/\\"/g, '"').replace(/\\\\/g, '\\');
  if (op === '=') return new RegExp(`^${value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`);
  const re = new RegExp(`^(?:${value})$`);
  return op === '=~' ? re : new RegExp(`^(?!${re.source.slice(1, -1)}$).*$`);
}

function parseLogQuery(rawQuery: string, inputService?: string): {
  logql: string;
  serviceRegex?: RegExp;
  levelFilter?: (level: string) => boolean;
  orderId?: string;
  textContains?: string;
} {
  const query = rawQuery.trim();
  if (query.includes('{')) {
    const close = query.indexOf('}');
    const selector = close >= 0 ? query.slice(0, close + 1) : query;
    const rest = close >= 0 ? query.slice(close + 1) : '';
    const serviceRegex = resolveServiceSelector(selector);
    let levelFilter: ((level: string) => boolean) | undefined;
    const levelRe = /\blevel\s*(=~|=|!=)\s*"((?:[^"\\]|\\.)*)"/.exec(rest);
    if (levelRe) {
      const op = levelRe[1];
      const value = levelRe[2]!;
      if (op === '=~') {
        const re = new RegExp(`^(?:${value})$`);
        levelFilter = (lvl) => re.test(lvl);
      } else if (op === '=') {
        levelFilter = (lvl) => lvl === value;
      } else {
        levelFilter = (lvl) => lvl !== value;
      }
    }
    const orderRe = /\border_id\s*=\s*"([^"]+)"/.exec(rest);
    const textRe = /\|=\s*"((?:[^"\\]|\\.)*)"/.exec(rest);
    return {
      logql: query,
      serviceRegex,
      levelFilter,
      orderId: orderRe?.[1],
      textContains: textRe?.[1]?.replace(/\\"/g, '"').replace(/\\\\/g, '\\'),
    };
  }
  const serviceRegex =
    inputService && /^[a-zA-Z0-9_.\-]+$/.test(inputService)
      ? new RegExp(`^${inputService.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`)
      : /^(catalog|inventory|checkout|notification|mock-psp)$/;
  const escaped = query.replace(/\\/g, '\\\\').replace(/"/g, '\\"');
  const selector =
    inputService && /^[a-zA-Z0-9_.\-]+$/.test(inputService)
      ? `{service="${inputService}"}`
      : '{service=~"catalog|inventory|checkout|notification|mock-psp"}';
  const logql = escaped ? `${selector} |= "${escaped}"` : selector;
  return { logql, serviceRegex, textContains: query || undefined };
}

export function resolveTimeRange(
  start: string | undefined,
  end: string | undefined,
  defaultSeconds: number,
  timeZone: string,
): { startMs: number; endMs: number } {
  const now = new Date();
  let endMs = end !== undefined ? parseAt(end, timeZone, now).getTime() : now.getTime();
  if (/^-\d+(\.\d+)?[smhd]$/i.test(String(end ?? ''))) {
    endMs = now.getTime() - parseDurationSeconds(String(end).replace('-', ''), 0) * 1000;
  }
  let startMs: number;
  if (start === undefined || start === '') {
    startMs = endMs - defaultSeconds * 1000;
  } else if (/^-\d+(?:\.\d+)?[smhd]$/i.test(start)) {
    startMs = endMs - parseDurationSeconds(start.replace('-', ''), defaultSeconds) * 1000;
  } else {
    startMs = parseAt(start, timeZone, now).getTime();
  }
  if (startMs > endMs) {
    const tmp = startMs;
    startMs = endMs;
    endMs = tmp;
  }
  return { startMs, endMs };
}

export function searchLogs(
  repo: Repo,
  env: Env,
  input: { query: string; start?: string; end?: string; limit?: number; service?: string },
): Record<string, unknown> {
  const tz = envStr(env, 'DISPLAY_TIMEZONE', 'Asia/Kolkata');
  const { startMs, endMs } = resolveTimeRange(input.start, input.end, 900, tz);
  const limit = Math.max(1, Math.min(500, Math.round(input.limit ?? 100)));
  const parsed = parseLogQuery(String(input.query ?? ''), input.service);
  const rows = queryLogRows(repo, {
    startMs,
    endMs,
    serviceRegex: parsed.serviceRegex,
    levelFilter: parsed.levelFilter,
    orderId: parsed.orderId,
    textContains: parsed.textContains,
    limit,
  });
  return {
    query: parsed.logql,
    start: new Date(startMs).toISOString(),
    end: new Date(endMs).toISOString(),
    limit,
    count: rows.length,
    logs: rows.map((r) => {
      const e = logRowToEntry(r);
      return {
        timestamp: e.timestamp,
        service: e.service,
        level: e.level,
        msg: e.msg,
        correlation_id: e.correlation_id,
        order_id: e.order_id,
        event_id: e.event_id,
        route: e.route,
        status: e.status,
        fields: e.raw,
      };
    }),
  };
}

// ---------------------------------------------------------------------------
// PromQL-compatible metric evaluation over the Durable Object tables
// ---------------------------------------------------------------------------

export interface MetricSample {
  metric: Record<string, string>;
  value: number;
}

export interface MetricSeries {
  metric: Record<string, string>;
  values: Array<[number, number]>;
}

interface LabelMatcher {
  name: string;
  op: string;
  value: string;
  regex?: RegExp;
}

function parseMatchers(selector: string | undefined): LabelMatcher[] {
  if (!selector) return [];
  const out: LabelMatcher[] = [];
  const re = /([a-zA-Z_][a-zA-Z0-9_]*)\s*(=~|!~|!=|=)\s*"((?:[^"\\]|\\.)*)"/g;
  let m: RegExpExecArray | null;
  while ((m = re.exec(selector))) {
    const value = m[3]!.replace(/\\"/g, '"').replace(/\\\\/g, '\\');
    let regex: RegExp | undefined;
    if (m[2] === '=~' || m[2] === '!~') {
      try {
        regex = new RegExp(`^(?:${value})$`);
      } catch {
        regex = /^$/;
      }
    }
    out.push({ name: m[1]!, op: m[2]!, value, regex });
  }
  return out;
}

function matcherMatches(labels: Record<string, string>, matcher: LabelMatcher): boolean {
  const actual = labels[matcher.name] ?? '';
  switch (matcher.op) {
    case '=':
      return actual === matcher.value;
    case '!=':
      return actual !== matcher.value;
    case '=~':
      return matcher.regex ? matcher.regex.test(actual) : false;
    case '!~':
      return matcher.regex ? !matcher.regex.test(actual) : true;
    default:
      return false;
  }
}

function labelsFromJson(raw: string): Record<string, string> {
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    const out: Record<string, string> = {};
    for (const [k, v] of Object.entries(parsed)) out[k] = String(v);
    return out;
  } catch {
    return {};
  }
}

function durationToSeconds(value: string, unit: string): number {
  const n = Number(value);
  if (unit === 's') return n;
  if (unit === 'm') return n * 60;
  if (unit === 'h') return n * 3600;
  if (unit === 'd') return n * 86400;
  return n;
}

function metricNameRows(
  repo: Repo,
  name: string,
  matchers: LabelMatcher[],
  fromMs: number,
  toMs: number,
): Array<{ ts: number; value: number; labels: Record<string, string> }> {
  const rows = repo.all<{ ts: number; value: number; labels: string }>(
    'SELECT ts, value, labels FROM domain_metrics WHERE name = ? AND ts > ? AND ts <= ?',
    name,
    fromMs,
    toMs,
  );
  const out: Array<{ ts: number; value: number; labels: Record<string, string> }> = [];
  for (const row of rows) {
    const labels = labelsFromJson(row.labels);
    if (matchers.every((m) => matcherMatches(labels, m))) {
      out.push({ ts: Number(row.ts), value: Number(row.value), labels });
    }
  }
  return out;
}

function rollingRate(repo: Repo, name: string, matchers: LabelMatcher[], tSec: number, windowSec: number): number {
  const toMs = tSec * 1000;
  const fromMs = (tSec - windowSec) * 1000;
  const rows = metricNameRows(repo, name, matchers, fromMs, toMs);
  const sum = rows.reduce((a, r) => a + r.value, 0);
  return sum / windowSec;
}

function rollingIncrease(repo: Repo, name: string, matchers: LabelMatcher[], tSec: number, windowSec: number): number {
  const toMs = tSec * 1000;
  const fromMs = (tSec - windowSec) * 1000;
  const rows = metricNameRows(repo, name, matchers, fromMs, toMs);
  return rows.reduce((a, r) => a + r.value, 0);
}

function totalValue(repo: Repo, name: string, matchers: LabelMatcher[]): number {
  if (name === 'outbox_unpublished') {
    const row = repo.get<{ c: number }>('SELECT count(*) AS c FROM outbox WHERE published_at IS NULL');
    return Number(row?.c ?? 0);
  }
  if (name === 'db_pool_connections') return 0;
  const rows = repo.all<{ labels: string; value: number }>('SELECT labels, value FROM metric_totals WHERE name = ?', name);
  let sum = 0;
  for (const row of rows) {
    const labels = labelsFromJson(row.labels);
    if (matchers.every((m) => matcherMatches(labels, m))) sum += Number(row.value);
  }
  return sum;
}

function percentile95(values: number[]): number {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil(0.95 * sorted.length) - 1));
  return sorted[idx]!;
}

function p95Latency(repo: Repo, matchers: LabelMatcher[], tSec: number, windowSec: number): number {
  const fromMs = (tSec - windowSec) * 1000;
  const toMs = tSec * 1000;
  const serviceMatcher = matchers.find((m) => m.name === 'service');
  const routeMatcher = matchers.find((m) => m.name === 'route');
  const rows = repo.all<{ duration_ms: number; service: string; route: string }>(
    'SELECT duration_ms, service, route FROM requests WHERE ts > ? AND ts <= ?',
    fromMs,
    toMs,
  );
  const values: number[] = [];
  for (const row of rows) {
    const labels: Record<string, string> = { service: row.service, route: row.route };
    if (matchers.every((m) => m.name === 'le' || matcherMatches(labels, m))) {
      values.push(Number(row.duration_ms) / 1000);
    }
  }
  void serviceMatcher;
  void routeMatcher;
  return percentile95(values);
}

function evalSeriesAt(
  repo: Repo,
  expr: string,
  tSec: number,
): { series: MetricSeries[]; instant: MetricSample[] } {
  const trimmed = expr.trim();
  let m: RegExpExecArray | null;

  // histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{...}[1m])) by (le))
  if (/^histogram_quantile\s*\(/i.test(trimmed)) {
    const inner = /http_request_duration_seconds_bucket\s*(\{[^}]*\})?\[(\d+)([smhd])\]/.exec(trimmed);
    const matchers = parseMatchers(inner?.[1]);
    const windowSec = inner ? durationToSeconds(inner[2]!, inner[3]!) : 60;
    const v = p95Latency(repo, matchers, tSec, windowSec);
    return {
      series: [{ metric: {}, values: [[tSec, v]] }],
      instant: [{ metric: {}, value: v }],
    };
  }

  // sum by (route, status) (rate(metric{...}[window]))
  m = /^sum\s+by\s*\(([^)]+)\)\s*\(\s*rate\s*\(\s*([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(\{[^}]*\})?\[(\d+)([smhd])\]/.exec(trimmed);
  if (m) {
    const groupKeys = m[1]!.split(',').map((s) => s.trim());
    const name = m[2]!;
    const matchers = parseMatchers(m[3]);
    const windowSec = durationToSeconds(m[4]!, m[5]!);
    const rows = metricNameRows(repo, name, matchers, (tSec - windowSec) * 1000, tSec * 1000);
    const groups = new Map<string, { labels: Record<string, string>; sum: number }>();
    for (const row of rows) {
      const metric: Record<string, string> = {};
      for (const k of groupKeys) if (row.labels[k] !== undefined) metric[k] = row.labels[k]!;
      const key = JSON.stringify(metric);
      const g = groups.get(key) ?? { labels: metric, sum: 0 };
      g.sum += row.value;
      groups.set(key, g);
    }
    const instant: MetricSample[] = [...groups.values()].map((g) => ({
      metric: g.labels,
      value: g.sum / windowSec,
    }));
    return {
      series: instant.map((s) => ({ metric: s.metric, values: [[tSec, s.value]] })),
      instant,
    };
  }

  // ratio: sum(rate(http_errors_total{...}[W])) / clamp_min(sum(rate(http_requests_total{...}[W])), 1e-9)
  m = /^sum\s*\(\s*rate\s*\(\s*([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(\{[^}]*\})?\[(\d+)([smhd])\]\s*\)\s*\)\s*\/\s*clamp_min\s*\(\s*sum\s*\(\s*rate\s*\(\s*([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(\{[^}]*\})?\[(\d+)([smhd])\]\s*\)\s*\)\s*,\s*([0-9.eE+-]+)\s*\)/.exec(
    trimmed,
  );
  if (m) {
    const num = rollingRate(repo, m[1]!, parseMatchers(m[2]), tSec, durationToSeconds(m[3]!, m[4]!));
    const den = rollingRate(repo, m[5]!, parseMatchers(m[6]), tSec, durationToSeconds(m[7]!, m[8]!));
    const v = num / Math.max(den, Number(m[9]!));
    return {
      series: [{ metric: {}, values: [[tSec, v]] }],
      instant: [{ metric: {}, value: v }],
    };
  }

  // sum(rate(metric{...}[window]))
  m = /^sum\s*\(\s*rate\s*\(\s*([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(\{[^}]*\})?\[(\d+)([smhd])\]\s*\)\s*\)$/.exec(trimmed);
  if (m) {
    const v = rollingRate(repo, m[1]!, parseMatchers(m[2]), tSec, durationToSeconds(m[3]!, m[4]!));
    return {
      series: [{ metric: {}, values: [[tSec, v]] }],
      instant: [{ metric: {}, value: v }],
    };
  }

  // sum(increase(metric{...}[window]))
  m = /^sum\s*\(\s*increase\s*\(\s*([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(\{[^}]*\})?\[(\d+)([smhd])\]\s*\)\s*\)$/.exec(trimmed);
  if (m) {
    const v = rollingIncrease(repo, m[1]!, parseMatchers(m[2]), tSec, durationToSeconds(m[3]!, m[4]!));
    return {
      series: [{ metric: {}, values: [[tSec, v]] }],
      instant: [{ metric: {}, value: v }],
    };
  }

  // max_over_time(metric{...}[window])
  m = /^max_over_time\s*\(\s*([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(\{[^}]*\})?\[(\d+)([smhd])\]\s*\)$/.exec(trimmed);
  if (m) {
    const windowSec = durationToSeconds(m[3]!, m[4]!);
    const rows = metricNameRows(repo, m[1]!, parseMatchers(m[2]), (tSec - windowSec) * 1000, tSec * 1000);
    const v = rows.length ? Math.max(...rows.map((r) => r.value)) : totalValue(repo, m[1]!, parseMatchers(m[2]));
    return {
      series: [{ metric: {}, values: [[tSec, v]] }],
      instant: [{ metric: {}, value: v }],
    };
  }

  // max(metric{...})
  m = /^max\s*\(\s*([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(\{[^}]*\})?\s*\)$/.exec(trimmed);
  if (m) {
    const v = totalValue(repo, m[1]!, parseMatchers(m[2]));
    return {
      series: [{ metric: {}, values: [[tSec, v]] }],
      instant: [{ metric: {}, value: v }],
    };
  }

  // sum(metric{...}) — counter/gauge total
  m = /^sum\s*\(\s*([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(\{[^}]*\})?\s*\)$/.exec(trimmed);
  if (m) {
    const v = totalValue(repo, m[1]!, parseMatchers(m[2]));
    return {
      series: [{ metric: {}, values: [[tSec, v]] }],
      instant: [{ metric: {}, value: v }],
    };
  }

  // bare metric{...}
  m = /^([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(\{[^}]*\})?$/.exec(trimmed);
  if (m) {
    const name = m[1]!;
    const matchers = parseMatchers(m[2]);
    const rows = repo.all<{ labels: string; value: number }>('SELECT labels, value FROM metric_totals WHERE name = ?', name);
    const samples: MetricSample[] = [];
    for (const row of rows) {
      const labels = labelsFromJson(row.labels);
      if (matchers.every((mt) => matcherMatches(labels, mt))) samples.push({ metric: labels, value: Number(row.value) });
    }
    if (samples.length === 0 && (name === 'outbox_unpublished' || name === 'db_pool_connections')) {
      samples.push({ metric: {}, value: totalValue(repo, name, matchers) });
    }
    return { series: samples.map((s) => ({ metric: s.metric, values: [[tSec, s.value]] })), instant: samples };
  }

  throw new Error(`Unsupported PromQL expression: ${trimmed}`);
}

export function promInstant(repo: Repo, expr: string, timeSec: number): MetricSample[] {
  return evalSeriesAt(repo, expr, timeSec).instant;
}

export function promRange(
  repo: Repo,
  expr: string,
  startSec: number,
  endSec: number,
  stepSec: number,
): MetricSeries[] {
  const step = Math.max(1, stepSec);
  const samples: MetricSeries[] = [];
  const byKey = new Map<string, MetricSeries>();
  for (let t = startSec; t <= endSec; t += step) {
    const evaluated = evalSeriesAt(repo, expr, t).series;
    for (const s of evaluated) {
      const key = JSON.stringify(s.metric);
      let target = byKey.get(key);
      if (!target) {
        target = { metric: s.metric, values: [] };
        byKey.set(key, target);
        samples.push(target);
      }
      for (const [pt, val] of s.values) target.values.push([pt, val]);
    }
  }
  return samples;
}

export function queryMetrics(
  repo: Repo,
  env: Env,
  input: { promql: string; start?: string; end?: string; step?: string | number },
): Record<string, unknown> {
  const tz = envStr(env, 'DISPLAY_TIMEZONE', 'Asia/Kolkata');
  const expr = String(input.promql ?? '').trim();
  if (!expr) throw new Error('promql is required');
  if (expr.length > 4000) throw new Error('promql query is too long (max 4000 chars)');
  const { startMs, endMs } = resolveTimeRange(input.start, input.end, 900, tz);
  const MAX_RANGE_SEC = 6 * 3600;
  let startSec = Math.floor(startMs / 1000);
  let endSec = Math.floor(endMs / 1000);
  if (endSec - startSec > MAX_RANGE_SEC) startSec = endSec - MAX_RANGE_SEC;
  if (endSec <= startSec) endSec = startSec + 1;
  let stepSec = Math.max(5, Math.floor(parseDurationSeconds(input.step, 15)));
  const MAX_POINTS = 1500;
  if ((endSec - startSec) / stepSec > MAX_POINTS) stepSec = Math.ceil((endSec - startSec) / MAX_POINTS);
  const series = promRange(repo, expr, startSec, endSec, stepSec);
  return {
    query: expr,
    start: new Date(startSec * 1000).toISOString(),
    end: new Date(endSec * 1000).toISOString(),
    step_seconds: stepSec,
    series: series.map((s) => {
      const values = s.values.map(([t, v]) => [new Date(t * 1000).toISOString(), v] as [string, number]);
      const nums = s.values.map(([, v]) => v);
      return {
        metric: s.metric,
        points: values.length,
        min: nums.length ? Math.min(...nums) : null,
        max: nums.length ? Math.max(...nums) : null,
        last: nums.length ? nums[nums.length - 1] : null,
        values,
      };
    }),
  };
}

// ---------------------------------------------------------------------------
// AI ops diagnosis (ported signal set from apps/ops-mcp/src/diagnose.ts)
// ---------------------------------------------------------------------------

interface SignalContext {
  repo: Repo;
}

interface SignalDef {
  key: string;
  label: string;
  unit: string;
  threshold: number;
  weight?: number;
  evaluate: (ctx: SignalContext, tSec: number) => number;
  explanation: (d: number, b: number, max: number) => string;
  actions: string[];
}

const SIGNALS: SignalDef[] = [
  {
    key: 'webhook_invalid_signature',
    label: 'Payment webhooks rejected: invalid signature/timestamp',
    unit: 'reqps',
    threshold: 0.005,
    weight: 3,
    evaluate: ({ repo }, t) =>
      rollingRate(repo, 'webhook_events_total', parseMatchers('{service="checkout",result="invalid_signature"}'), t, 60),
    explanation: (d, b, max) =>
      `Checkout is rejecting PSP webhooks during signature verification (${d.toFixed(3)}/s on average, peak ${max.toFixed(3)}/s, vs ${b.toFixed(3)}/s before). Rejected callbacks never settle orders, so payments stay PAYMENT_PENDING until the timeout sweeper cancels them and releases stock (or refunds late captures). The most likely cause is a PAYMENT_WEBHOOK_SECRET mismatch between checkout and the PSP/webhook sender, or clock skew beyond the 300s timestamp tolerance.`,
    actions: [
      'Compare PAYMENT_WEBHOOK_SECRET on checkout and mock-psp (or the external PSP); rotate/align them and redeploy.',
      'Check host clock sync (timedatectl) — signatures older/newer than 300s are rejected.',
      'After the secret is fixed, replay undelivered PSP webhooks (mock-psp retries automatically) and inspect affected orders with get_order_trace.',
    ],
  },
  {
    key: 'webhook_dependency_errors',
    label: 'Checkout webhook settlement dependency failures (inventory / PSP)',
    unit: 'reqps',
    threshold: 0.005,
    weight: 2,
    evaluate: ({ repo }, t) =>
      rollingRate(repo, 'saga_errors_total', parseMatchers('{service="checkout",reason=~"webhook_dependency_.*"}'), t, 60),
    explanation: (d, b, max) =>
      `Checkout cannot complete payment settlement because a downstream dependency call is failing (${d.toFixed(3)}/s, peak ${max.toFixed(3)}/s, vs ${b.toFixed(3)}/s before). Webhooks return 503 and are retried, while orders remain PAYMENT_PENDING. The dependency named in the saga_errors reason label (inventory or mock-psp) is timing out or returning 5xx.`,
    actions: [
      'Check service_health for inventory and mock-psp, and inspect their error logs around the spike.',
      'If inventory is paused/restarting, resume it; the checkout sweeper and PSP webhook retries will settle pending orders.',
      'Inspect orders stuck in PAYMENT_PENDING / REFUND_PENDING using get_order_trace.',
    ],
  },
  {
    key: 'checkout_5xx',
    label: 'Checkout HTTP 5xx responses',
    unit: 'reqps',
    threshold: 0.005,
    weight: 2,
    evaluate: ({ repo }, t) =>
      rollingRate(repo, 'http_requests_total', parseMatchers('{service="checkout",status=~"5.."}'), t, 60),
    explanation: (d, b, max) =>
      `Checkout is returning HTTP 5xx at ${d.toFixed(3)}/s (peak ${max.toFixed(3)}/s, vs ${b.toFixed(3)}/s before), driven by downstream dependency failures or unhandled errors during checkout/settlement.`,
    actions: [
      'Inspect checkout error logs (top messages below) and the failing dependency health.',
      'Correlate 5xx responses with route and status breakdown; retry clients with the same Idempotency-Key.',
    ],
  },
  {
    key: 'checkout_429',
    label: 'Checkout rate limiting / load shedding (429)',
    unit: 'reqps',
    threshold: 0.01,
    weight: 1.5,
    evaluate: ({ repo }, t) =>
      rollingRate(repo, 'http_requests_total', parseMatchers('{service="checkout",status="429"}'), t, 60),
    explanation: (d, b, max) =>
      `Checkout is shedding load with 429 responses at ${d.toFixed(3)}/s (peak ${max.toFixed(3)}/s, vs ${b.toFixed(3)}/s before): token-bucket limits or the checkout bulkhead saturated under a traffic spike.`,
    actions: [
      'Check checkout RPS and DB pool waiters; raise CHECKOUT_* token bucket / bulkhead limits only if DB headroom exists.',
      'Confirm Retry-After is honoured by clients; shed traffic is expected during extreme bursts.',
    ],
  },
  {
    key: 'checkout_psp_errors',
    label: 'PSP webhook delivery retries/errors',
    unit: 'reqps',
    threshold: 0.005,
    evaluate: ({ repo }, t) =>
      rollingRate(repo, 'psp_webhook_deliveries_total', parseMatchers('{result=~"retry|error"}'), t, 60),
    explanation: (d, b, max) =>
      `The payment provider simulator is failing to deliver webhooks to checkout (${d.toFixed(3)}/s, peak ${max.toFixed(3)}/s, vs ${b.toFixed(3)}/s before). Deliveries are backing off and retrying, delaying order confirmation.`,
    actions: [
      'Check checkout /api/payments/webhook responses and mock-psp logs for the delivery error.',
      'If webhooks were rejected (401), verify the shared webhook secret; deliveries retry automatically with backoff.',
    ],
  },
  {
    key: 'inventory_5xx',
    label: 'Inventory HTTP 5xx',
    unit: 'reqps',
    threshold: 0.005,
    weight: 2,
    evaluate: ({ repo }, t) =>
      rollingRate(repo, 'http_requests_total', parseMatchers('{service="inventory",status=~"5.."}'), t, 60),
    explanation: (d, b, max) =>
      `Inventory is returning HTTP 5xx at ${d.toFixed(3)}/s (peak ${max.toFixed(3)}/s, vs ${b.toFixed(3)}/s before). Reserve/claim/confirm/release calls from checkout and users fail, preventing settlement.`,
    actions: [
      'Check inventory health, Postgres connectivity and Redis rate-limiter availability.',
      'Inspect inventory error logs for the failing route and correlation IDs.',
    ],
  },
  {
    key: 'inventory_429',
    label: 'Inventory 429: rate limited / waiting room / bulkhead shed',
    unit: 'reqps',
    threshold: 0.02,
    evaluate: ({ repo }, t) =>
      rollingRate(repo, 'http_requests_total', parseMatchers('{service="inventory",status="429"}'), t, 60),
    explanation: (d, b, max) =>
      `Inventory is shedding requests with 429 at ${d.toFixed(3)}/s (peak ${max.toFixed(3)}/s, vs ${b.toFixed(3)}/s before) — token buckets, waiting-room admission or the reserve bulkhead are protecting the database during a burst. This is controlled backpressure, not an outage.`,
    actions: [
      'Check rate_limited_total by reason (user/global/waiting_room/bulkhead).',
      'If legitimate traffic is being rejected, tune capacity/refill env vars; otherwise this is expected flash-sale protection.',
    ],
  },
  {
    key: 'checkout_db_waiting',
    label: 'Checkout DB pool waiters (peak)',
    unit: 'short',
    threshold: 0.5,
    weight: 1.5,
    evaluate: ({ repo }, t) =>
      totalValue(repo, 'db_pool_connections', parseMatchers('{service="checkout",state="waiting"}')),
    explanation: (d, b, max) =>
      `Checkout's Postgres pool is saturated: up to ${max.toFixed(0)} queries waiting for a connection (avg ${d.toFixed(2)} vs ${b.toFixed(2)} before). Checkout/saga transactions are queueing, raising latency and 5xx risk.`,
    actions: [
      'Check for long-running transactions/advisory-lock waits in checkout (pg_stat_activity) and sweep lag.',
      'Raise DB_POOL_MAX moderately or scale checkout; reduce concurrent load.',
    ],
  },
  {
    key: 'outbox_lag',
    label: 'Unpublished outbox rows (max)',
    unit: 'short',
    threshold: 0.5,
    evaluate: ({ repo }) => totalValue(repo, 'outbox_unpublished', []),
    explanation: (d, b, max) =>
      `Transactional outbox rows are accumulating (up to ${max.toFixed(0)} unpublished, avg ${d.toFixed(2)} vs ${b.toFixed(2)} before): the outbox relay cannot publish to Redpanda fast enough or the broker is unavailable, delaying catalog/notification projections.`,
    actions: [
      'Check Redpanda health and broker connectivity from inventory/checkout.',
      'Check outbox_lag_seconds and consumer DLQ topics; relay resumes automatically once the broker is reachable.',
    ],
  },
  {
    key: 'dlq',
    label: 'Dead-letter events (5m increase)',
    unit: 'short',
    threshold: 0.5,
    evaluate: ({ repo }, t) => rollingIncrease(repo, 'dlq_events_total', [], t, 300),
    explanation: (d, b, max) =>
      `Events are landing in DLQ topics (${max.toFixed(0)} over the window): consumers are failing after retries, so catalog/notification projections can drift until the DLQ is replayed.`,
    actions: [
      'List failed events with the dlq tool, fix the handler/config, then replay from the DLQ.',
    ],
  },
  {
    key: 'checkout_p95_latency',
    label: 'Checkout p95 latency (seconds)',
    unit: 's',
    threshold: 0.2,
    weight: 4,
    evaluate: ({ repo }, t) =>
      p95Latency(repo, parseMatchers('{service="checkout"}'), t, 60),
    explanation: (d, b, max) =>
      `Checkout p95 latency degraded to ${d.toFixed(3)}s on average (peak ${max.toFixed(3)}s) from ${b.toFixed(3)}s before, consistent with dependency slowness or contention rather than pure error shedding.`,
    actions: [
      'Inspect the slowest checkout routes and their downstream calls (inventory/PSP timeouts, DB pool waiters).',
    ],
  },
];

interface WindowStats {
  avg: number;
  max: number;
  last: number;
  samples: number;
}

function sampleTimes(startSec: number, endSec: number, stepSec: number): number[] {
  const times: number[] = [];
  for (let t = startSec; t <= endSec; t += stepSec) times.push(t);
  if (times.length === 0 || times[times.length - 1] !== endSec) {
    if (endSec >= startSec) times.push(endSec);
  }
  return times;
}

function windowStats(
  evaluate: (tSec: number) => number,
  startSec: number,
  endSec: number,
  stepSec: number,
): WindowStats {
  if (endSec < startSec) return { avg: 0, max: 0, last: 0, samples: 0 };
  const times = sampleTimes(startSec, endSec, stepSec);
  const values = times.map((t) => evaluate(t)).filter((v) => Number.isFinite(v));
  if (values.length === 0) return { avg: 0, max: 0, last: 0, samples: 0 };
  const sum = values.reduce((a, b) => a + b, 0);
  return { avg: sum / values.length, max: Math.max(...values), last: values[values.length - 1]!, samples: values.length };
}

function round(n: number, digits = 4): number {
  const f = 10 ** digits;
  return Math.round(n * f) / f;
}

function classifyLogs(entries: LogEntry[]) {
  const groups = new Map<
    string,
    {
      service: string;
      level: string;
      msg: string;
      count: number;
      first_seen: string;
      last_seen: string;
      correlation_ids: Set<string>;
      order_ids: Set<string>;
    }
  >();
  for (const e of entries) {
    const normalized = e.msg.replace(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi, '<uuid>');
    const key = `${e.service}|${e.level}|${normalized}`;
    let g = groups.get(key);
    if (!g) {
      g = {
        service: e.service,
        level: e.level,
        msg: normalized,
        count: 0,
        first_seen: e.timestamp,
        last_seen: e.timestamp,
        correlation_ids: new Set(),
        order_ids: new Set(),
      };
      groups.set(key, g);
    }
    g.count++;
    if (e.timestamp < g.first_seen) g.first_seen = e.timestamp;
    if (e.timestamp > g.last_seen) g.last_seen = e.timestamp;
    if (e.correlation_id && g.correlation_ids.size < 5) g.correlation_ids.add(e.correlation_id);
    if (e.order_id && g.order_ids.size < 5) g.order_ids.add(e.order_id);
  }
  const sorted = [...groups.values()].sort((a, b) => b.count - a.count);
  const cids = new Set<string>();
  for (const g of sorted) {
    for (const cid of g.correlation_ids) {
      if (cids.size < 10) cids.add(cid);
    }
  }
  return {
    total_matched: entries.length,
    by_service: Object.entries(
      entries.reduce<Record<string, number>>((acc, e) => {
        acc[e.service || 'unknown'] = (acc[e.service || 'unknown'] ?? 0) + 1;
        return acc;
      }, {}),
    )
      .map(([service, count]) => ({ service, count }))
      .sort((a, b) => b.count - a.count),
    top_messages: sorted.slice(0, 10).map((g) => ({
      service: g.service,
      level: g.level,
      msg: g.msg,
      count: g.count,
      first_seen: g.first_seen,
      last_seen: g.last_seen,
      sample_correlation_ids: [...g.correlation_ids],
      sample_order_ids: [...g.order_ids],
    })),
    sample_correlation_ids: [...cids],
  };
}

export function diagnoseCheckoutSpike(
  repo: Repo,
  env: Env,
  input: { at?: string; window_seconds?: number; include_logs?: boolean },
): Record<string, unknown> {
  const tz = envStr(env, 'DISPLAY_TIMEZONE', 'Asia/Kolkata');
  const windowSec = Math.max(30, Math.min(3600, Math.round(input.window_seconds ?? 300)));
  const at = parseAt(input.at, tz);
  const now = new Date();
  let endMs = at.getTime() + (windowSec * 1000) / 2;
  if (endMs > now.getTime()) endMs = now.getTime();
  let startMs = at.getTime() - (windowSec * 1000) / 2;
  if (startMs >= endMs) startMs = Math.max(endMs - windowSec * 1000, at.getTime() - windowSec * 1000);
  if (startMs > endMs) startMs = endMs - 60_000;

  const startSec = Math.floor(startMs / 1000);
  const endSec = Math.floor(endMs / 1000);
  const spanSec = Math.max(30, endSec - startSec);
  const beforeEndSec = startSec;
  const beforeStartSec = startSec - Math.max(windowSec, spanSec);
  const trim = Math.min(60, Math.floor(spanSec / 4));
  const stepSec = spanSec <= 600 ? 15 : Math.ceil(spanSec / 60 / 15) * 15;

  const duringStart = startSec + trim;
  const duringEnd = endSec;
  const beforeStart = beforeStartSec + trim;
  const beforeEnd = beforeEndSec;

  const ctx: SignalContext = { repo };
  const rpsExpr = (t: number) => rollingRate(repo, 'http_requests_total', parseMatchers('{service="checkout"}'), t, 60);
  const errRateExpr = (t: number) => {
    const err = rollingRate(repo, 'http_errors_total', parseMatchers('{service="checkout"}'), t, 60);
    const all = rollingRate(repo, 'http_requests_total', parseMatchers('{service="checkout"}'), t, 60);
    return err / Math.max(all, 1e-9);
  };
  const err5xxExpr = (t: number) =>
    rollingRate(repo, 'http_requests_total', parseMatchers('{service="checkout",status=~"5.."}'), t, 60);
  const p95Expr = (t: number) => p95Latency(repo, parseMatchers('{service="checkout"}'), t, 60);

  const rpsDuring = windowStats(rpsExpr, duringStart, duringEnd, stepSec);
  const rpsBefore = windowStats(rpsExpr, beforeStart, beforeEnd, stepSec);
  const errRateDuring = windowStats(errRateExpr, duringStart, duringEnd, stepSec);
  const errRateBefore = windowStats(errRateExpr, beforeStart, beforeEnd, stepSec);
  const err5xxDuring = windowStats(err5xxExpr, duringStart, duringEnd, stepSec);
  const p95During = windowStats(p95Expr, duringStart, duringEnd, stepSec);
  const p95Before = windowStats(p95Expr, beforeStart, beforeEnd, stepSec);

  const signals = SIGNALS.map((def) => {
    const d = windowStats((t) => def.evaluate(ctx, t), duringStart, duringEnd, stepSec);
    const b = windowStats((t) => def.evaluate(ctx, t), beforeStart, beforeEnd, stepSec);
    const delta = d.avg - b.avg;
    const elevated = d.max > def.threshold && (delta > def.threshold || (b.avg === 0 && d.avg > def.threshold / 2));
    const rel = b.avg > 1e-9 ? delta / b.avg : d.avg > 0 ? 10 : 0;
    const score = elevated ? Math.max(delta, 0) * (def.weight ?? 1) * (1 + Math.min(rel, 5)) : 0;
    return {
      key: def.key,
      label: def.label,
      unit: def.unit,
      during_avg: round(d.avg),
      during_max: round(d.max),
      before_avg: round(b.avg),
      before_max: round(b.max),
      delta: round(delta),
      score: round(score),
      elevated,
      explanation: def.explanation(d.avg, b.avg, d.max),
      actions: def.actions,
    };
  }).sort((a, b) => b.score - a.score);

  let breakdown: Array<{ route: string; status: string; rate: number }> = [];
  {
    const rows = repo.all<{ route: string; status: number; c: number }>(
      "SELECT route, status, count(*) AS c FROM requests WHERE service = 'checkout' AND ts >= ? AND ts <= ? AND status >= 400 GROUP BY route, status ORDER BY c DESC LIMIT 8",
      duringStart * 1000,
      duringEnd * 1000,
    );
    const denomSec = Math.max(1, duringEnd - duringStart);
    breakdown = rows.map((r) => ({ route: r.route, status: String(r.status), rate: round(Number(r.c) / denomSec) }));
  }

  let logSummary: ReturnType<typeof classifyLogs> | null = null;
  if (input.include_logs !== false) {
    const rows = queryLogRows(repo, {
      startMs,
      endMs,
      serviceRegex: /^(catalog|inventory|checkout|notification|mock-psp)$/,
      levelFilter: (l) => l === 'error' || l === 'warn',
      limit: 500,
    });
    let entries = rows.map(logRowToEntry);
    if (entries.length === 0) {
      const fallback = queryLogRows(repo, {
        startMs,
        endMs,
        serviceRegex: /^(checkout|inventory|mock-psp)$/,
        levelFilter: (l) => l === 'error',
        limit: 500,
      });
      entries = fallback.map(logRowToEntry);
    }
    logSummary = classifyLogs(entries);
  }

  const top = signals.find((s) => s.elevated) ?? null;
  const errorRateDelta = errRateDuring.avg - errRateBefore.avg;
  const errorSpiked = errRateDuring.max > 0.02 && (errorRateDelta > 0.01 || errRateBefore.avg === 0);

  let verdict: Record<string, unknown>;
  if (top) {
    const confidence = top.score >= 0.05 || top.during_max >= 1 ? 'high' : 'medium';
    const extraLogs = logSummary?.top_messages.slice(0, 3).map((m) => `[${m.service}] ${m.msg} (x${m.count})`) ?? [];
    verdict = {
      root_cause: top.key,
      label: top.label,
      confidence,
      explanation: top.explanation,
      suggested_actions: top.actions,
      supporting_log_messages: extraLogs,
    };
  } else if (!errorSpiked) {
    verdict = {
      root_cause: 'no_significant_checkout_error_spike',
      label: 'No significant checkout error spike detected',
      confidence: 'low',
      explanation: `Checkout error rate stayed low during the window (avg ${(errRateDuring.avg * 100).toFixed(2)}%, peak ${(errRateDuring.max * 100).toFixed(2)}%; before ${(errRateBefore.avg * 100).toFixed(2)}%) and no dependency/shedding signal was elevated. If the spike happened at a different minute, retry with that "at" time or a larger window_seconds.`,
      suggested_actions: [
        'Verify the time and DISPLAY_TIMEZONE used for "at"; try window_seconds=600.',
        'Check service_health and search_logs for the exact minute reported by the user.',
      ],
      supporting_log_messages: [],
    };
  } else {
    verdict = {
      root_cause: 'undetermined_checkout_errors',
      label: 'Checkout error rate increased but no specific dependency signal is clearly elevated',
      confidence: 'low',
      explanation: `Checkout error rate rose from ${(errRateBefore.avg * 100).toFixed(2)}% to ${(errRateDuring.avg * 100).toFixed(2)}% (peak ${(errRateDuring.max * 100).toFixed(2)}%), but the standard saga/webhook/PSP/DB signals were not clearly elevated. Inspect the dominant status/route breakdown and log messages below.`,
      suggested_actions: [
        'Inspect the dominant 4xx/5xx route/status pairs and top log messages.',
        'Use get_order_trace on affected order IDs and search_logs filtered by correlation_id.',
      ],
      supporting_log_messages: logSummary?.top_messages.slice(0, 5).map((m) => `[${m.service}] ${m.msg} (x${m.count})`) ?? [],
    };
  }

  let timeline: Array<Record<string, unknown>> = [];
  {
    const topSignalDef = top ? SIGNALS.find((s) => s.key === top.key) : null;
    const times = sampleTimes(startSec, endSec, stepSec);
    timeline = times
      .map((t) => {
        const checkoutRps = round(rpsExpr(t), 3);
        const checkoutErrRps = round(
          rollingRate(repo, 'http_errors_total', parseMatchers('{service="checkout"}'), t, 60),
          3,
        );
        const point: Record<string, unknown> = {
          time: new Date(t * 1000).toISOString(),
          checkout_rps: checkoutRps,
          checkout_error_rps: checkoutErrRps,
          checkout_error_rate: round(checkoutErrRps / Math.max(checkoutRps, 1e-9), 4),
        };
        if (topSignalDef) point[topSignalDef.key] = round(topSignalDef.evaluate(ctx, t), 3);
        return point;
      })
      .filter((p) => Number(p.checkout_error_rps) > 0 || (top ? Number(p[top.key] ?? 0) > 0 : false))
      .slice(0, 60);
  }

  const atStr = formatInTz(at, tz);
  const summary = top
    ? `Checkout errors spiked around ${atStr}: top cause "${top.label}" (${top.key}) — during avg ${top.during_avg}, peak ${top.during_max} vs before avg ${top.before_avg}. Checkout error rate ${(errRateBefore.avg * 100).toFixed(2)}% → ${(errRateDuring.avg * 100).toFixed(2)}% (peak ${(errRateDuring.max * 100).toFixed(2)}%), p95 ${p95Before.avg.toFixed(3)}s → ${p95During.avg.toFixed(3)}s.`
    : `No elevated failure signal found around ${atStr}; checkout error rate ${(errRateBefore.avg * 100).toFixed(2)}% → ${(errRateDuring.avg * 100).toFixed(2)}% (peak ${(errRateDuring.max * 100).toFixed(2)}%), p95 ${p95Before.avg.toFixed(3)}s → ${p95During.avg.toFixed(3)}s.`;

  return {
    question: `why did checkout errors spike at ${input.at ?? atStr}?`,
    window: {
      at: at.toISOString(),
      at_local: atStr,
      timezone: tz,
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      start_local: formatInTz(new Date(startMs), tz),
      end_local: formatInTz(new Date(endMs), tz),
      window_seconds: windowSec,
      baseline: { start: new Date(beforeStartSec * 1000).toISOString(), end: new Date(beforeEndSec * 1000).toISOString() },
      step_seconds: stepSec,
    },
    summary,
    verdict,
    impact: {
      checkout_rps_before: round(rpsBefore.avg, 3),
      checkout_rps_during: round(rpsDuring.avg, 3),
      checkout_error_rate_before: round(errRateBefore.avg, 4),
      checkout_error_rate_during: round(errRateDuring.avg, 4),
      checkout_error_rate_peak: round(errRateDuring.max, 4),
      checkout_5xx_rps_during: round(err5xxDuring.avg, 4),
      checkout_p95_ms_before: round(p95Before.avg * 1000, 1),
      checkout_p95_ms_during: round(p95During.avg * 1000, 1),
      checkout_p95_ms_peak: round(p95During.max * 1000, 1),
      checkout_4xx_5xx_breakdown: breakdown,
    },
    causes_ranked: signals.map((s) => ({
      key: s.key,
      label: s.label,
      unit: s.unit,
      during_avg: s.during_avg,
      during_max: s.during_max,
      before_avg: s.before_avg,
      before_max: s.before_max,
      delta: s.delta,
      elevated: s.elevated,
      score: s.score,
    })),
    logs: logSummary,
    timeline,
  };
}

export function getOrderTraceOps(repo: Repo, orderIdRaw: unknown): Record<string, unknown> {
  const orderId = String(orderIdRaw ?? '').trim();
  if (!orderId) throw new Error('order_id is required');
  let order: Record<string, unknown>;
  try {
    order = getOrderTraceFromDb(repo, orderId);
  } catch (err) {
    return {
      order_id: orderId,
      found: false,
      error: err instanceof Error ? err.message : String(err),
    };
  }
  const createdMs = Date.parse(String(order.created_at ?? new Date().toISOString()));
  const startMs = Math.max(0, (Number.isFinite(createdMs) ? createdMs : Date.now()) - 5000);
  const endMs = Date.now() + 2000;
  const rows = queryLogRows(repo, {
    startMs,
    endMs,
    serviceRegex: /^(catalog|inventory|checkout|notification|mock-psp)$/,
    orderId,
    limit: 300,
    forward: true,
  });
  const entries = rows.map(logRowToEntry);
  const correlationIds = new Set<string>();
  for (const l of entries) if (l.correlation_id) correlationIds.add(l.correlation_id);
  if (typeof order.correlation_id === 'string') correlationIds.add(order.correlation_id);
  return {
    order_id: orderId,
    found: true,
    order,
    logs_count: entries.length,
    correlation_ids: [...correlationIds],
    logs: entries.map((l) => ({
      timestamp: l.timestamp,
      service: l.service,
      level: l.level,
      msg: l.msg,
      correlation_id: l.correlation_id,
      event_id: l.event_id,
      fields: {
        route: l.route,
        status: l.status,
        event_type: l.raw.event_type,
        action: l.raw.action,
        error_code: l.raw.error_code,
      },
    })),
  };
}

export function serviceHealthOps(repo: Repo, env: Env): Record<string, unknown> {
  const started = Date.now();
  let ready = true;
  try {
    repo.get('SELECT 1 AS ok');
  } catch {
    ready = false;
  }
  const names = ['catalog', 'inventory', 'checkout', 'notification', 'mock-psp', 'ops-mcp'];
  const services = names.map((name) => ({
    name,
    status: ready ? 'up' : 'down',
    http_status: ready ? 200 : 503,
    ready,
    latency_ms: Date.now() - started,
    details: {
      status: ready ? 'ok' : 'down',
      service: name,
      deployment: 'cloudflare-worker-durable-object',
      base_url: envStr(env, 'PUBLIC_BASE_URL', 'https://blinkut-flash-sale.karandadureone.workers.dev'),
    },
  }));
  return {
    checked_at: new Date().toISOString(),
    overall: ready ? 'healthy' : 'down',
    down: ready ? [] : names,
    degraded: [],
    services,
  };
}

// ---------------------------------------------------------------------------
// MCP JSON-RPC (Streamable HTTP, stateless)
// ---------------------------------------------------------------------------

const MCP_TOOLS = [
  {
    name: 'diagnose_checkout_spike',
    title: 'Diagnose checkout error spike',
    description:
      'Explains why checkout errors spiked around a given time (e.g. "20:03" in DISPLAY_TIMEZONE, default Asia/Kolkata, or ISO-8601). Compares checkout error rate, latency, webhook signature failures, dependency errors, DB pool saturation, rate limiting, PSP delivery failures, outbox lag and DLQ growth against a baseline window, pulls matching error logs and sample correlation IDs, and returns a ranked, evidence-backed root cause with a timeline and suggested actions.',
    inputSchema: {
      type: 'object',
      properties: {
        at: { type: 'string', description: 'Time of the spike: "HH:MM" (in DISPLAY_TIMEZONE), ISO-8601, or epoch seconds. Defaults to now.' },
        window_seconds: { type: 'integer', minimum: 30, maximum: 3600, description: 'Width of the analysis window in seconds, centered on "at". Default 300.' },
        include_logs: { type: 'boolean', description: 'Include log grouping (default true).' },
      },
    },
  },
  {
    name: 'search_logs',
    title: 'Search service logs',
    description:
      'Search structured service logs stored in the Durable Object. Pass a raw LogQL-like query containing "{" or free text (matched against catalog/inventory/checkout/notification/mock-psp). Times accept "HH:MM" (display timezone), ISO-8601, relative "-15m", or default to the last 15 minutes.',
    inputSchema: {
      type: 'object',
      properties: {
        query: { type: 'string' },
        start: { type: 'string' },
        end: { type: 'string' },
        limit: { type: 'integer', minimum: 1, maximum: 500 },
        service: { type: 'string' },
      },
      required: ['query'],
    },
  },
  {
    name: 'query_metrics',
    title: 'Query metrics',
    description:
      'Run a bounded read-only PromQL range query against the Worker/Durable Object metric store. Range is clamped to at most 6 hours, step is at least 5 seconds, and at most ~1500 points are returned.',
    inputSchema: {
      type: 'object',
      properties: {
        promql: { type: 'string' },
        start: { type: 'string' },
        end: { type: 'string' },
        step: { type: ['string', 'number'] },
      },
      required: ['promql'],
    },
  },
  {
    name: 'get_order_trace',
    title: 'Trace an order across services',
    description:
      'Fetch an order from checkout (saga fields, payment, refund, timeline of emitted order events) and correlate it with structured logs across catalog, inventory, checkout, mock-psp and notification by order_id and correlation_id.',
    inputSchema: { type: 'object', properties: { order_id: { type: 'string' } }, required: ['order_id'] },
  },
  {
    name: 'service_health',
    title: 'Service health',
    description: 'Check health and readiness of catalog, inventory, checkout, mock-psp, notification and ops-mcp.',
    inputSchema: { type: 'object', properties: {} },
  },
];

function mcpJson(payload: unknown, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { 'content-type': 'application/json; charset=utf-8' },
  });
}

export function handleMcpRequest(repo: Repo, env: Env, rpc: any): { response: Response; logMessage?: string } {
  if (!rpc || typeof rpc !== 'object') {
    return { response: mcpJson({ jsonrpc: '2.0', error: { code: -32700, message: 'Parse error' }, id: null }, 400) };
  }
  const id = rpc.id ?? null;
  const method = rpc.method;
  if (!method) {
    return { response: mcpJson({ jsonrpc: '2.0', error: { code: -32600, message: 'Invalid Request' }, id }, 400) };
  }
  if (method === 'notifications/initialized' || method === 'notifications/cancelled') {
    return { response: new Response(null, { status: 202 }) };
  }
  if (method === 'initialize') {
    const protocolVersion =
      typeof rpc.params?.protocolVersion === 'string' ? rpc.params.protocolVersion : '2025-03-26';
    return {
      response: mcpJson({
        jsonrpc: '2.0',
        id,
        result: {
          protocolVersion,
          capabilities: { tools: {} },
          serverInfo: { name: 'blinkut-ops-mcp', version: '1.0.0' },
        },
      }),
    };
  }
  if (method === 'tools/list') {
    return {
      response: mcpJson({
        jsonrpc: '2.0',
        id,
        result: { tools: MCP_TOOLS },
      }),
    };
  }
  if (method === 'tools/call') {
    const name = rpc.params?.name;
    const args = rpc.params?.arguments ?? {};
    try {
      let payload: unknown;
      if (name === 'diagnose_checkout_spike') {
        payload = diagnoseCheckoutSpike(repo, env, {
          at: args.at,
          window_seconds: args.window_seconds,
          include_logs: args.include_logs,
        });
      } else if (name === 'search_logs') {
        payload = searchLogs(repo, env, args);
      } else if (name === 'query_metrics') {
        payload = queryMetrics(repo, env, args);
      } else if (name === 'get_order_trace') {
        payload = getOrderTraceOps(repo, args.order_id);
      } else if (name === 'service_health') {
        payload = serviceHealthOps(repo, env);
      } else {
        return {
          response: mcpJson({
            jsonrpc: '2.0',
            id,
            result: { content: [{ type: 'text', text: JSON.stringify({ error: `Unknown tool ${name}` }) }], isError: true },
          }),
        };
      }
      return {
        response: mcpJson({
          jsonrpc: '2.0',
          id,
          result: { content: [{ type: 'text', text: JSON.stringify(payload, null, 2) }] },
        }),
      };
    } catch (err) {
      return {
        response: mcpJson({
          jsonrpc: '2.0',
          id,
          result: {
            content: [{ type: 'text', text: JSON.stringify({ error: err instanceof Error ? err.message : String(err) }) }],
            isError: true,
          },
        }),
      };
    }
  }
  return {
    response: mcpJson({ jsonrpc: '2.0', error: { code: -32601, message: `Method not found: ${method}` }, id }, 404),
  };
}

// ---------------------------------------------------------------------------
// Prometheus text exposition
// ---------------------------------------------------------------------------

function escapePromLabel(value: string): string {
  return value.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
}

function formatPromLabels(labels: Record<string, string>): string {
  const keys = Object.keys(labels).sort();
  if (keys.length === 0) return '';
  return `{${keys.map((k) => `${k}="${escapePromLabel(labels[k] ?? '')}"`).join(',')}}`;
}

export function metricsText(repo: Repo): string {
  const lines: string[] = [];
  const totals = repo.all<{ name: string; service: string; labels: string; value: number }>(
    'SELECT name, service, labels, value FROM metric_totals ORDER BY name, service, labels',
  );
  const seen = new Set<string>();
  for (const row of totals) {
    const labels = labelsFromJson(row.labels);
    if (!labels.service) labels.service = row.service;
    const line = `${row.name}${formatPromLabels(labels)} ${row.value}`;
    if (!seen.has(line)) {
      seen.add(line);
      lines.push(line);
    }
  }
  // Persistent latency histogram (survives request-log retention pruning).
  const buckets = [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1, 2, 5];
  const histRows = repo.all<{
    service: string;
    method: string;
    route: string;
    status: number;
    buckets: string;
    count: number;
    sum_ms: number;
  }>(
    'SELECT service, method, route, status, buckets, count, sum_ms FROM request_latency_totals ORDER BY service, method, route, status',
  );
  for (const row of histRows) {
    let counts: number[] = [];
    try {
      const parsed = JSON.parse(row.buckets) as unknown;
      if (Array.isArray(parsed)) counts = parsed.map((v) => Number(v) || 0);
    } catch {
      counts = [];
    }
    const labels = {
      service: row.service,
      method: row.method,
      route: row.route,
      status: String(row.status),
    };
    let cumulative = 0;
    for (let i = 0; i < buckets.length; i++) {
      cumulative += counts[i] ?? 0;
      lines.push(
        `http_request_duration_seconds_bucket${formatPromLabels({ ...labels, le: String(buckets[i]) })} ${cumulative}`,
      );
    }
    cumulative += counts[buckets.length] ?? 0;
    lines.push(`http_request_duration_seconds_bucket${formatPromLabels({ ...labels, le: '+Inf' })} ${cumulative}`);
    lines.push(`http_request_duration_seconds_sum${formatPromLabels(labels)} ${Number(row.sum_ms) / 1000}`);
    lines.push(`http_request_duration_seconds_count${formatPromLabels(labels)} ${Number(row.count)}`);
  }
  const unpublished = repo.get<{ c: number }>('SELECT count(*) AS c FROM outbox WHERE published_at IS NULL');
  lines.push(`outbox_unpublished{service="inventory"} ${Number(unpublished?.c ?? 0)}`);
  return lines.join('\n') + '\n';
}
