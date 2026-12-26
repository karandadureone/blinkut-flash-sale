import { opsConfig } from './config';

export interface MetricSample {
  metric: Record<string, string>;
  value: number;
}

export interface MetricSeries {
  metric: Record<string, string>;
  values: Array<[number, number]>;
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

async function httpJson<T>(url: string, timeoutMs = 8000): Promise<T> {
  const res = await fetch(url, { signal: AbortSignal.timeout(timeoutMs), headers: { accept: 'application/json' } });
  const text = await res.text();
  if (!res.ok) throw new Error(`HTTP ${res.status} from ${url.split('?')[0]}: ${text.slice(0, 200)}`);
  return JSON.parse(text) as T;
}

export async function promInstant(expr: string, timeSec: number): Promise<MetricSample[]> {
  const { prometheusUrl } = opsConfig();
  const url = `${prometheusUrl}/api/v1/query?query=${encodeURIComponent(expr)}&time=${timeSec}`;
  const json = await httpJson<{
    status: string;
    error?: string;
    data?: { result?: Array<{ metric: Record<string, string>; value: [number, string] }> };
  }>(url);
  if (json.status !== 'success') throw new Error(`Prometheus query failed: ${json.error ?? json.status}`);
  return (json.data?.result ?? []).map((r) => ({ metric: r.metric ?? {}, value: Number(r.value[1]) }));
}

export async function promRange(
  expr: string,
  startSec: number,
  endSec: number,
  stepSec: number,
): Promise<MetricSeries[]> {
  const { prometheusUrl } = opsConfig();
  const url = `${prometheusUrl}/api/v1/query_range?query=${encodeURIComponent(expr)}&start=${startSec}&end=${endSec}&step=${stepSec}`;
  const json = await httpJson<{
    status: string;
    error?: string;
    data?: { result?: Array<{ metric: Record<string, string>; values: Array<[number, string]> }> };
  }>(url);
  if (json.status !== 'success') throw new Error(`Prometheus range query failed: ${json.error ?? json.status}`);
  return (json.data?.result ?? []).map((r) => ({
    metric: r.metric ?? {},
    values: (r.values ?? []).map(([t, v]) => [Number(t), Number(v)] as [number, number]),
  }));
}

/** Average & max of the first series returned by a range query; zero when there is no data. */
export async function windowStat(
  expr: string,
  startSec: number,
  endSec: number,
  stepSec = 15,
): Promise<{ avg: number; max: number; last: number; samples: number }> {
  try {
    const series = await promRange(expr, startSec, endSec, stepSec);
    const values = series.flatMap((s) => s.values.map(([, v]) => v)).filter((v) => Number.isFinite(v));
    if (values.length === 0) return { avg: 0, max: 0, last: 0, samples: 0 };
    const sum = values.reduce((a, b) => a + b, 0);
    return { avg: sum / values.length, max: Math.max(...values), last: values[values.length - 1]!, samples: values.length };
  } catch {
    return { avg: 0, max: 0, last: 0, samples: 0 };
  }
}

export interface LokiStreamResult {
  streams: Array<{ stream: Record<string, string>; values: Array<[string, string]> }>;
  bytes: number;
}

export async function lokiQueryRange(
  query: string,
  startMs: number,
  endMs: number,
  limit = 500,
  direction: 'backward' | 'forward' = 'backward',
): Promise<LogEntry[]> {
  const { lokiUrl } = opsConfig();
  const params = new URLSearchParams({
    query,
    start: `${startMs * 1_000_000}`,
    end: `${endMs * 1_000_000}`,
    limit: String(Math.max(1, Math.min(limit, 1000))),
    direction,
  });
  const url = `${lokiUrl}/loki/api/v1/query_range?${params.toString()}`;
  const json = await httpJson<{
    status: string;
    error?: string;
    data?: { result?: Array<{ stream: Record<string, string>; values: Array<[string, string]> }> };
  }>(url, 12000);
  if (json.status !== 'success') throw new Error(`Loki query failed: ${json.error ?? json.status}`);
  const entries: LogEntry[] = [];
  for (const stream of json.data?.result ?? []) {
    for (const [ns, line] of stream.values ?? []) {
      entries.push(parseLogLine(ns, line, stream.stream ?? {}));
    }
  }
  entries.sort((a, b) => (a.timestamp < b.timestamp ? 1 : -1));
  return entries;
}

function parseLogLine(ns: string, line: string, stream: Record<string, string>): LogEntry {
  const ts = new Date(Number(BigInt(ns) / 1_000_000n)).toISOString();
  let parsed: Record<string, unknown> = {};
  try {
    const maybe = JSON.parse(line) as unknown;
    if (maybe && typeof maybe === 'object') parsed = maybe as Record<string, unknown>;
  } catch {
    // non-JSON line (e.g. startup output)
  }
  const errObj = parsed.err as Record<string, unknown> | string | undefined;
  const errText =
    typeof errObj === 'string'
      ? errObj
      : errObj && typeof errObj === 'object' && typeof errObj.message === 'string'
        ? errObj.message
        : undefined;
  const msg = String(parsed.msg ?? parsed.message ?? errText ?? line.slice(0, 400));
  const service = stream.service ?? (typeof parsed.service === 'string' ? parsed.service : '');
  const level = stream.level ?? (typeof parsed.level === 'string' ? parsed.level : '');
  return {
    timestamp: ts,
    service,
    level,
    msg,
    correlation_id: typeof parsed.correlation_id === 'string' ? parsed.correlation_id : undefined,
    order_id: typeof parsed.order_id === 'string' ? parsed.order_id : undefined,
    event_id: typeof parsed.event_id === 'string' ? parsed.event_id : undefined,
    route: typeof parsed.route === 'string' ? parsed.route : undefined,
    status: typeof parsed.status === 'number' ? parsed.status : undefined,
    raw: parsed,
  };
}

export async function serviceGet<T>(
  baseUrl: string,
  path: string,
  opts: { internalToken?: string; timeoutMs?: number } = {},
): Promise<T> {
  const res = await fetch(`${baseUrl}${path}`, {
    signal: AbortSignal.timeout(opts.timeoutMs ?? 3000),
    headers: {
      accept: 'application/json',
      ...(opts.internalToken ? { 'x-internal-token': opts.internalToken } : {}),
    },
  });
  const text = await res.text();
  let parsed: unknown;
  try {
    parsed = text ? JSON.parse(text) : {};
  } catch {
    parsed = { raw: text };
  }
  if (!res.ok) {
    const msg = (parsed as { error?: { message?: string } })?.error?.message ?? `HTTP ${res.status}`;
    throw new Error(msg);
  }
  return parsed as T;
}
