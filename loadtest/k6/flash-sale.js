import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import {
  checkout,
  getCatalog,
  getEvalState,
  getOrder,
  reserve,
  setupEval,
} from './lib.js';

const USERS = parseInt(__ENV.USERS || '300', 10);
const STOCK = parseInt(__ENV.STOCK || '50', 10);
const RUN_ID = Date.now().toString(36);
const STORE_ID = __ENV.STORE_ID || `k6-flash-${RUN_ID}`;
const PRODUCT_ID = __ENV.PRODUCT_ID || `flash-${RUN_ID}`;
const SETTLE_TIMEOUT_SECONDS = parseInt(__ENV.SETTLE_TIMEOUT || '35', 10);
const TERMINAL = ['CONFIRMED', 'PAYMENT_FAILED', 'CANCELLED', 'REFUNDED'];

export const options = {
  scenarios: {
    flash_sale: {
      executor: 'per-vu-iterations',
      vus: USERS,
      iterations: 1,
      maxDuration: '3m',
    },
  },
  thresholds: {
    // 409 SOLD_OUT and 429 shedding are expected in a flash sale; these track real failures only.
    reserve_5xx: ['count==0'],
    checkout_5xx: ['count==0'],
    catalog_errors: ['count==0'],
    http_req_failed: ['rate<0.01'],
    'http_req_duration{name:catalog_products}': ['p(95)<1000'],
    'http_req_duration{name:cart_reserve}': ['p(95)<1500'],
    'http_req_duration{name:checkout}': ['p(95)<2000'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const orderConfirmed = new Counter('order_confirmed');
const orderPaymentFailed = new Counter('order_payment_failed');
const orderCancelled = new Counter('order_cancelled');
const orderRefunded = new Counter('order_refunded');
const orderUnsettled = new Counter('order_unsettled');
const settleMs = new Trend('settle_ms', true);
const OUTCOME_COUNTERS = {
  CONFIRMED: orderConfirmed,
  PAYMENT_FAILED: orderPaymentFailed,
  CANCELLED: orderCancelled,
  REFUNDED: orderRefunded,
};

export function setup() {
  const setup = setupEval({
    store_id: STORE_ID,
    product_id: PRODUCT_ID,
    stock: STOCK,
    users: USERS,
    name: 'Blinkut Flash Phone 5G (k6)',
    price_cents: 49900,
  });
  console.log(`SETUP store=${STORE_ID} product=${PRODUCT_ID} stock=${STOCK} users=${USERS}`);
  return { store_id: STORE_ID, product_id: PRODUCT_ID, users: setup.users };
}

export default function (data) {
  const idx = (__VU - 1) % data.users.length;
  const token = data.users[idx].token;

  // 1) Browse the catalog read model (cached, independent of inventory).
  getCatalog(token, data.store_id);

  // 2) Race for one unit.
  const res = reserve(
    token,
    { store_id: data.store_id, product_id: data.product_id, qty: 1 },
    `k6-res-${data.store_id}-${idx}`,
  );

  // 3) Accepted reservations go straight to checkout with a unique Idempotency-Key, then poll until settled.
  if (res.status !== 201) return;
  const reservationId = res.json('reservation_id');
  const chk = checkout(token, reservationId, `k6-chk-${data.store_id}-${idx}`);
  if (chk.status !== 201 && chk.status !== 200) return;
  const orderId = chk.json('id');
  const started = Date.now();
  const deadline = started + 30_000;
  let settled = null;
  while (Date.now() < deadline) {
    sleep(0.4);
    const orderRes = getOrder(token, orderId);
    if (orderRes.status !== 200) continue;
    const status = orderRes.json('status');
    if (TERMINAL.includes(status)) {
      settled = status;
      if (status === 'CONFIRMED') settleMs.add(Date.now() - started);
      break;
    }
  }
  if (settled && OUTCOME_COUNTERS[settled]) OUTCOME_COUNTERS[settled].add(1);
  else orderUnsettled.add(1);
  check(orderId, { 'order id present': (id) => typeof id === 'string' && id.startsWith('ord_') });
}

export function teardown(data) {
  // Give the timeout sweeper time to release any reservation that never settled, then verify the invariant.
  sleep(SETTLE_TIMEOUT_SECONDS);
  const stateRes = getEvalState(data.store_id, data.product_id);
  const state = stateRes.status === 200 ? stateRes.json() : {};
  const oversell = Math.max(0, (state.reserved || 0) + (state.sold || 0) - (state.on_hand || 0));
  check(state, {
    'zero oversell (reserved + sold <= on_hand)': () => oversell === 0,
    'available >= 0': () => (state.available || 0) >= 0,
    'invariant available == on_hand - reserved - sold': () =>
      state.available === (state.on_hand || 0) - (state.reserved || 0) - (state.sold || 0),
  });
  console.log(
    `INVENTORY_FINAL ${JSON.stringify({
      store_id: data.store_id,
      product_id: data.product_id,
      on_hand: state.on_hand,
      reserved: state.reserved,
      sold: state.sold,
      available: state.available,
      stock_version: state.stock_version,
      oversell,
    })}`,
  );
}

export function handleSummary(data) {
  const m = data.metrics;
  const val = (name, key = 'count') => (m[name] && m[name].values ? m[name].values[key] : undefined);
  const t = (name) => {
    const v = m[name] && m[name].values ? m[name].values : {};
    return { avg_ms: v.avg, p50_ms: v.med, p95_ms: v['p(95)'], p99_ms: v['p(99)'], max_ms: v.max };
  };
  const summary = {
    scenario: 'flash_sale',
    metrics: {
      http_reqs: val('http_reqs'),
      iterations: val('iterations'),
      http_req_failed_rate: val('http_req_failed', 'rate'),
      http_req_duration: t('http_req_duration'),
      catalog_products: t('http_req_duration{name:catalog_products}'),
      cart_reserve: t('http_req_duration{name:cart_reserve}'),
      checkout: t('http_req_duration{name:checkout}'),
      reserve_created: val('reserve_created') ?? 0,
      reserve_sold_out: val('reserve_sold_out') ?? 0,
      reserve_429: val('reserve_429') ?? 0,
      reserve_other_4xx: val('reserve_other_4xx') ?? 0,
      reserve_5xx: val('reserve_5xx') ?? 0,
      checkout_created: val('checkout_created') ?? 0,
      checkout_replay: val('checkout_replay') ?? 0,
      checkout_429: val('checkout_429') ?? 0,
      checkout_5xx: val('checkout_5xx') ?? 0,
      checkout_other_errors: val('checkout_other_errors') ?? 0,
      catalog_ok: val('catalog_ok') ?? 0,
      catalog_errors: val('catalog_errors') ?? 0,
      order_outcome: {
        CONFIRMED: val('order_confirmed') ?? 0,
        PAYMENT_FAILED: val('order_payment_failed') ?? 0,
        CANCELLED: val('order_cancelled') ?? 0,
        REFUNDED: val('order_refunded') ?? 0,
        UNSETTLED: val('order_unsettled') ?? 0,
      },
      settle_ms: t('settle_ms'),
    },
    threshold_failed: Object.entries(m).flatMap(([name, metric]) =>
      metric.thresholds ? Object.entries(metric.thresholds).filter(([, r]) => !r.ok).map(([t]) => `${name}: ${t}`) : [],
    ),
    raw_metrics: m,
  };
  const out = {};
  out.stdout = `\n=== flash-sale summary ===\n${JSON.stringify({ ...summary, raw_metrics: undefined }, null, 2)}\n`;
  if (__ENV.SUMMARY_OUT) out[__ENV.SUMMARY_OUT] = JSON.stringify(summary, null, 2);
  return out;
}
