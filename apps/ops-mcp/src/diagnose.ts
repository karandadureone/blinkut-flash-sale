import {
  lokiQueryRange,
  promInstant,
  promRange,
  windowStat,
  type LogEntry,
} from './clients';
import { opsConfig } from './config';
import { formatInTz, parseAt } from './time';

interface SignalDef {
  key: string;
  label: string;
  expr: string;
  unit: string;
  threshold: number;
  weight?: number;
  explanation: (d: number, b: number, max: number) => string;
  actions: string[];
}

const SIGNALS: SignalDef[] = [
  {
    key: 'webhook_invalid_signature',
    label: 'Payment webhooks rejected: invalid signature/timestamp',
    expr: 'sum(rate(webhook_events_total{service="checkout",result="invalid_signature"}[1m]))',
    unit: 'reqps',
    threshold: 0.005,
    weight: 3,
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
    expr: 'sum(rate(saga_errors_total{service="checkout",reason=~"webhook_dependency_.*"}[1m]))',
    unit: 'reqps',
    threshold: 0.005,
    weight: 2,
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
    expr: 'sum(rate(http_requests_total{service="checkout",status=~"5.."}[1m]))',
    unit: 'reqps',
    threshold: 0.005,
    weight: 2,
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
    expr: 'sum(rate(http_requests_total{service="checkout",status="429"}[1m]))',
    unit: 'reqps',
    threshold: 0.01,
    weight: 1.5,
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
    expr: 'sum(rate(psp_webhook_deliveries_total{result=~"retry|error"}[1m]))',
    unit: 'reqps',
    threshold: 0.005,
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
    expr: 'sum(rate(http_requests_total{service="inventory",status=~"5.."}[1m]))',
    unit: 'reqps',
    threshold: 0.005,
    weight: 2,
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
    expr: 'sum(rate(http_requests_total{service="inventory",status="429"}[1m]))',
    unit: 'reqps',
    threshold: 0.02,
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
    expr: 'max_over_time(db_pool_connections{service="checkout",state="waiting"}[1m])',
    unit: 'short',
    threshold: 0.5,
    weight: 1.5,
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
    expr: 'max(outbox_unpublished)',
    unit: 'short',
    threshold: 0.5,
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
    expr: 'sum(increase(dlq_events_total[5m]))',
    unit: 'short',
    threshold: 0.5,
    explanation: (d, b, max) =>
      `Events are landing in DLQ topics (${max.toFixed(0)} over the window): consumers are failing after retries, so catalog/notification projections can drift until the DLQ is replayed.`,
    actions: [
      'List failed events with the dlq tool, fix the handler/config, then replay from the DLQ.',
    ],
  },
  {
    key: 'checkout_p95_latency',
    label: 'Checkout p95 latency (seconds)',
    expr: 'histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{service="checkout"}[1m])) by (le))',
    unit: 's',
    threshold: 0.2,
    weight: 4,
    explanation: (d, b, max) =>
      `Checkout p95 latency degraded to ${d.toFixed(3)}s on average (peak ${max.toFixed(3)}s) from ${b.toFixed(3)}s before, consistent with dependency slowness or contention rather than pure error shedding.`,
    actions: [
      'Inspect the slowest checkout routes and their downstream calls (inventory/PSP timeouts, DB pool waiters).',
    ],
  },
];

export interface DiagnoseInput {
  at?: string;
  window_seconds?: number;
  include_logs?: boolean;
}

interface SignalResult {
  key: string;
  label: string;
  unit: string;
  during_avg: number;
  during_max: number;
  before_avg: number;
  before_max: number;
  delta: number;
  score: number;
  elevated: boolean;
  explanation: string;
  actions: string[];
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

export async function diagnoseCheckoutSpike(input: DiagnoseInput): Promise<Record<string, unknown>> {
  const cfg = opsConfig();
  const tz = cfg.displayTimezone;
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

  const [
    rpsDuring,
    rpsBefore,
    errRateDuring,
    errRateBefore,
    err5xxDuring,
    p95During,
    p95Before,
    duringSignals,
    beforeSignals,
  ] = await Promise.all([
    windowStat('sum(rate(http_requests_total{service="checkout"}[1m]))', duringStart, duringEnd, stepSec),
    windowStat('sum(rate(http_requests_total{service="checkout"}[1m]))', beforeStart, beforeEnd, stepSec),
    windowStat(
      'sum(rate(http_errors_total{service="checkout"}[1m])) / clamp_min(sum(rate(http_requests_total{service="checkout"}[1m])), 1e-9)',
      duringStart,
      duringEnd,
      stepSec,
    ),
    windowStat(
      'sum(rate(http_errors_total{service="checkout"}[1m])) / clamp_min(sum(rate(http_requests_total{service="checkout"}[1m])), 1e-9)',
      beforeStart,
      beforeEnd,
      stepSec,
    ),
    windowStat('sum(rate(http_requests_total{service="checkout",status=~"5.."}[1m]))', duringStart, duringEnd, stepSec),
    windowStat(
      'histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{service="checkout"}[1m])) by (le))',
      duringStart,
      duringEnd,
      stepSec,
    ),
    windowStat(
      'histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{service="checkout"}[1m])) by (le))',
      beforeStart,
      beforeEnd,
      stepSec,
    ),
    Promise.all(SIGNALS.map((s) => windowStat(s.expr, duringStart, duringEnd, stepSec))),
    Promise.all(SIGNALS.map((s) => windowStat(s.expr, beforeStart, beforeEnd, stepSec))),
  ]);

  const signals: SignalResult[] = SIGNALS.map((def, i) => {
    const d = duringSignals[i]!;
    const b = beforeSignals[i]!;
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

  // Status/route breakdown for checkout during the window (instant at the window end).
  let breakdown: Array<{ route: string; status: string; rate: number }> = [];
  try {
    const samples = await promInstant(
      'sum by (route, status) (rate(http_requests_total{service="checkout",status=~"[45].."}[2m]))',
      duringEnd,
    );
    breakdown = samples
      .filter((s) => s.value > 0)
      .map((s) => ({ route: s.metric.route ?? '', status: s.metric.status ?? '', rate: round(s.value) }))
      .sort((a, b) => b.rate - a.rate)
      .slice(0, 8);
  } catch {
    breakdown = [];
  }

  let logSummary: ReturnType<typeof classifyLogs> | null = null;
  if (input.include_logs !== false) {
    try {
      const primary = await lokiQueryRange(
        '{service=~"catalog|inventory|checkout|notification|mock-psp"} | json | level =~ "error|warn"',
        startMs,
        endMs,
        500,
      );
      let entries = primary;
      if (entries.length === 0) {
        entries = await lokiQueryRange(
          '{service=~"checkout|inventory|mock-psp"} | json | level = "error"',
          startMs,
          endMs,
          500,
        );
      }
      logSummary = classifyLogs(entries);
    } catch (err) {
      logSummary = {
        total_matched: 0,
        by_service: [],
        top_messages: [
          {
            service: 'ops-mcp',
            level: 'warn',
            msg: `Loki query failed: ${err instanceof Error ? err.message : String(err)}`,
            count: 0,
            first_seen: new Date().toISOString(),
            last_seen: new Date().toISOString(),
            sample_correlation_ids: [],
            sample_order_ids: [],
          },
        ],
        sample_correlation_ids: [],
      };
    }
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

  // Timeline of checkout errors and the top signal over the window (15s buckets).
  let timeline: Array<Record<string, unknown>> = [];
  try {
    const topSignalDef = top ? SIGNALS.find((s) => s.key === top.key) : null;
    const httpErr = await promRange('sum(rate(http_errors_total{service="checkout"}[1m]))', startSec, endSec, stepSec);
    const httpAll = await promRange('sum(rate(http_requests_total{service="checkout"}[1m]))', startSec, endSec, stepSec);
    const topSeries = topSignalDef
      ? await promRange(topSignalDef.expr, startSec, endSec, stepSec)
      : ([] as Awaited<ReturnType<typeof promRange>>);
    const bucket = new Map<number, Record<string, number>>();
    const add = (series: Awaited<ReturnType<typeof promRange>>, field: string) => {
      for (const s of series) {
        for (const [t, v] of s.values) {
          const b = bucket.get(t) ?? {};
          b[field] = (b[field] ?? 0) + v;
          bucket.set(t, b);
        }
      }
    };
    add(httpErr, 'checkout_error_rps');
    add(httpAll, 'checkout_rps');
    if (topSignalDef) add(topSeries, topSignalDef.key);
    timeline = [...bucket.entries()]
      .sort((a, b) => a[0] - b[0])
      .map(([t, v]): Record<string, unknown> => ({
        time: new Date(t * 1000).toISOString(),
        checkout_rps: round(v.checkout_rps ?? 0, 3),
        checkout_error_rps: round(v.checkout_error_rps ?? 0, 3),
        checkout_error_rate: round((v.checkout_error_rps ?? 0) / Math.max(v.checkout_rps ?? 0, 1e-9), 4),
        ...(topSignalDef ? { [topSignalDef.key]: round(v[topSignalDef.key] ?? 0, 3) } : {}),
      }))
      .filter((p) => Number(p.checkout_error_rps) > 0 || (top ? Number(p[top.key] ?? 0) > 0 : false))
      .slice(0, 60);
  } catch {
    timeline = [];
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

export function formatDiagnosisReport(result: Record<string, unknown>): string {
  const r = result as {
    window: { at_local: string; start_local: string; end_local: string; window_seconds: number; baseline: { start: string; end: string } };
    summary: string;
    verdict: { root_cause: string; label: string; confidence: string; explanation: string; suggested_actions: string[]; supporting_log_messages: string[] };
    impact: Record<string, unknown>;
    causes_ranked: Array<{ key: string; label: string; during_avg: number; during_max: number; before_avg: number; elevated: boolean; unit: string }>;
    logs: { total_matched: number; by_service: Array<{ service: string; count: number }>; top_messages: Array<{ service: string; level: string; msg: string; count: number; sample_correlation_ids: string[] }>; sample_correlation_ids: string[] } | null;
    timeline: Array<Record<string, unknown>>;
  };
  const lines: string[] = [];
  lines.push('=== Blinkut AI Ops Diagnosis ===');
  lines.push(`Question: ${String((result as { question?: string }).question ?? '')}`);
  lines.push(`Window:   ${r.window.start_local} → ${r.window.end_local} (${r.window.window_seconds}s; baseline ${r.window.baseline.start} → ${r.window.baseline.end})`);
  lines.push('');
  lines.push(`Summary: ${r.summary}`);
  lines.push('');
  lines.push(`ROOT CAUSE: ${r.verdict.label} [${r.verdict.root_cause}] (confidence: ${r.verdict.confidence})`);
  lines.push(r.verdict.explanation);
  lines.push('');
  lines.push('Impact:');
  for (const [k, v] of Object.entries(r.impact)) {
    if (Array.isArray(v)) {
      if (v.length > 0) lines.push(`  ${k}: ${v.map((x) => JSON.stringify(x)).join(', ')}`);
    } else {
      lines.push(`  ${k}: ${String(v)}`);
    }
  }
  lines.push('');
  lines.push('Signals (during vs before):');
  for (const c of r.causes_ranked.filter((c) => c.elevated || c.during_max > 0).slice(0, 8)) {
    lines.push(`  ${c.elevated ? '[*]' : '   '} ${c.key}: avg ${c.during_avg} max ${c.during_max} ${c.unit} (before avg ${c.before_avg})`);
  }
  const topLogs = r.logs?.top_messages.filter((m) => m.count > 0).slice(0, 5) ?? [];
  if (topLogs.length > 0) {
    lines.push('');
    lines.push(`Logs matching window (${r.logs?.total_matched ?? 0}):`);
    for (const m of topLogs) {
      lines.push(`  [${m.service}] ${m.level} x${m.count}: ${m.msg}`);
      if (m.sample_correlation_ids.length > 0) lines.push(`      correlation_ids: ${m.sample_correlation_ids.join(', ')}`);
    }
  }
  if (r.logs && r.logs.sample_correlation_ids.length > 0) {
    lines.push(`Sample correlation IDs: ${r.logs.sample_correlation_ids.join(', ')}`);
  }
  if (r.timeline.length > 0) {
    lines.push('');
    lines.push('Timeline (non-zero buckets):');
    for (const p of r.timeline.slice(0, 15)) {
      const extras = Object.entries(p)
        .filter(([k]) => !['time', 'checkout_rps', 'checkout_error_rps', 'checkout_error_rate'].includes(k) || k === 'checkout_error_rate')
        .map(([k, v]) => `${k}=${v}`)
        .join(' ');
      lines.push(`  ${String(p.time)}  ${extras}  (rps=${p.checkout_rps}, error_rps=${p.checkout_error_rps})`);
    }
  }
  lines.push('');
  lines.push('Suggested actions:');
  for (const a of r.verdict.suggested_actions) lines.push(`  - ${a}`);
  return lines.join('\n');
}
