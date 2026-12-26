import {
  lokiQueryRange,
  promRange,
  serviceGet,
  type LogEntry,
} from './clients';
import { opsConfig } from './config';
import { parseAt, parseDurationSeconds } from './time';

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
  } else if (/^-\d+(\.\d+)?[smhd]$/i.test(start)) {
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

const LOGQL_LABEL_REGEX = /^[a-zA-Z0-9_.\-]+$/;

export async function searchLogs(input: {
  query: string;
  start?: string;
  end?: string;
  limit?: number;
  service?: string;
}): Promise<Record<string, unknown>> {
  const cfg = opsConfig();
  const { startMs, endMs } = resolveTimeRange(input.start, input.end, 900, cfg.displayTimezone);
  const limit = Math.max(1, Math.min(500, Math.round(input.limit ?? 100)));
  const rawQuery = String(input.query ?? '').trim();
  let logql: string;
  if (rawQuery.includes('{')) {
    logql = rawQuery;
  } else {
    const selector =
      input.service && LOGQL_LABEL_REGEX.test(input.service)
        ? `{service="${input.service}"}`
        : '{service=~"catalog|inventory|checkout|notification|mock-psp"}';
    const escaped = rawQuery.replace(/\\/g, '\\\\').replace(/"/g, '\\"');
    logql = escaped ? `${selector} |= "${escaped}"` : selector;
  }
  const entries: LogEntry[] = await lokiQueryRange(logql, startMs, endMs, limit);
  return {
    query: logql,
    start: new Date(startMs).toISOString(),
    end: new Date(endMs).toISOString(),
    limit,
    count: entries.length,
    logs: entries.map((e) => ({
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
    })),
  };
}

export async function queryMetrics(input: {
  promql: string;
  start?: string;
  end?: string;
  step?: string | number;
}): Promise<Record<string, unknown>> {
  const cfg = opsConfig();
  const expr = String(input.promql ?? '').trim();
  if (!expr) throw new Error('promql is required');
  if (expr.length > 4000) throw new Error('promql query is too long (max 4000 chars)');
  const { startMs, endMs } = resolveTimeRange(input.start, input.end, 900, cfg.displayTimezone);
  const MAX_RANGE_SEC = 6 * 3600;
  let startSec = Math.floor(startMs / 1000);
  let endSec = Math.floor(endMs / 1000);
  if (endSec - startSec > MAX_RANGE_SEC) startSec = endSec - MAX_RANGE_SEC;
  if (endSec <= startSec) endSec = startSec + 1;
  let stepSec = Math.max(5, Math.floor(parseDurationSeconds(input.step, 15)));
  const MAX_POINTS = 1500;
  if ((endSec - startSec) / stepSec > MAX_POINTS) stepSec = Math.ceil((endSec - startSec) / MAX_POINTS);
  const series = await promRange(expr, startSec, endSec, stepSec);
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

export async function getOrderTrace(input: { order_id: string }): Promise<Record<string, unknown>> {
  const cfg = opsConfig();
  const orderId = String(input.order_id ?? '').trim();
  if (!orderId) throw new Error('order_id is required');
  let order: Record<string, unknown>;
  try {
    order = await serviceGet<Record<string, unknown>>(
      cfg.services.checkout!,
      `/internal/orders/${encodeURIComponent(orderId)}`,
      { internalToken: cfg.internalToken, timeoutMs: 4000 },
    );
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
  let logs: LogEntry[] = [];
  let logError: string | undefined;
  try {
    logs = await lokiQueryRange(
      `{service=~"catalog|inventory|checkout|notification|mock-psp"} | json | order_id = "${orderId.replace(/"/g, '')}"`,
      startMs,
      endMs,
      300,
      'forward',
    );
  } catch (err) {
    logError = err instanceof Error ? err.message : String(err);
  }

  const correlationIds = new Set<string>();
  for (const l of logs) if (l.correlation_id) correlationIds.add(l.correlation_id);
  if (typeof order.correlation_id === 'string') correlationIds.add(order.correlation_id);

  return {
    order_id: orderId,
    found: true,
    order,
    logs_count: logs.length,
    ...(logError ? { logs_error: logError } : {}),
    correlation_ids: [...correlationIds],
    logs: logs.map((l) => ({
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

export async function serviceHealth(): Promise<Record<string, unknown>> {
  const cfg = opsConfig();
  const targets: Array<{ name: string; url: string; path: string }> = [
    ...Object.entries(cfg.services).map(([name, base]) => ({ name, url: base, path: '/healthz' })),
    { name: 'prometheus', url: cfg.prometheusUrl, path: '/-/ready' },
    { name: 'loki', url: cfg.lokiUrl, path: '/ready' },
  ];

  const results = await Promise.all(
    targets.map(async (t) => {
      const started = Date.now();
      try {
        const res = await fetch(`${t.url}${t.path}`, { signal: AbortSignal.timeout(2500) });
        const ok = res.ok;
        let body: unknown = undefined;
        try {
          body = await res.json();
        } catch {
          body = await res.text().catch(() => undefined);
        }
        let ready = ok;
        if (ok && t.path === '/healthz') {
          try {
            const readyRes = await fetch(`${t.url}/readyz`, { signal: AbortSignal.timeout(2500) });
            ready = readyRes.ok;
          } catch {
            ready = false;
          }
        }
        return {
          name: t.name,
          status: ok && ready ? 'up' : 'degraded',
          http_status: res.status,
          ready,
          latency_ms: Date.now() - started,
          ...(body && typeof body === 'object' ? { details: body } : {}),
        };
      } catch (err) {
        return {
          name: t.name,
          status: 'down',
          ready: false,
          latency_ms: Date.now() - started,
          error: err instanceof Error ? err.message : String(err),
        };
      }
    }),
  );

  const down = results.filter((r) => r.status === 'down').map((r) => r.name);
  const degraded = results.filter((r) => r.status === 'degraded').map((r) => r.name);
  return {
    checked_at: new Date().toISOString(),
    overall: down.length > 0 ? 'down' : degraded.length > 0 ? 'degraded' : 'healthy',
    down,
    degraded,
    services: results,
  };
}
