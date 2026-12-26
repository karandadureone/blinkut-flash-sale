import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

export const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
export const JSON_HEADERS = { 'Content-Type': 'application/json' };

// k6 treats every non-2xx as a failed request by default, which would mislabel expected 409 SOLD_OUT and 429
// shedding as errors. Controlled statuses are "expected"; 5xx and everything else still count as failed.
http.setResponseCallback(http.expectedStatuses({ min: 200, max: 201 }, 400, 403, 404, 409, 429));

export const reserveCreated = new Counter('reserve_created');
export const reserveSoldOut = new Counter('reserve_sold_out');
export const reserveRateLimited = new Counter('reserve_429');
export const reserveOther4xx = new Counter('reserve_other_4xx');
export const reserve5xx = new Counter('reserve_5xx');
export const checkoutCreated = new Counter('checkout_created');
export const checkoutReplay = new Counter('checkout_replay');
export const checkoutRateLimited = new Counter('checkout_429');
export const checkout5xx = new Counter('checkout_5xx');
export const checkoutOtherErrors = new Counter('checkout_other_errors');
export const catalogOk = new Counter('catalog_ok');
export const catalogErrors = new Counter('catalog_errors');
export const reserveLatency = new Trend('reserve_latency_ms', true);
export const checkoutLatency = new Trend('checkout_latency_ms', true);
export const catalogLatency = new Trend('catalog_latency_ms', true);

export function setupEval({ store_id, product_id, stock, users, name, price_cents }) {
  const res = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({ store_id, product_id, stock, users, name, price_cents }),
    { headers: JSON_HEADERS, timeout: '30s', tags: { name: 'eval_setup' } },
  );
  if (res.status !== 201 && res.status !== 200) {
    throw new Error(`eval/setup failed: HTTP ${res.status} ${res.body}`);
  }
  return res.json();
}

export function authHeaders(token, extra) {
  return { headers: { Authorization: `Bearer ${token}`, ...JSON_HEADERS, ...(extra || {}) }, tags: { name: 'api' } };
}

export function getCatalog(token, storeId) {
  const res = http.get(`${BASE_URL}/api/stores/${encodeURIComponent(storeId)}/products`, {
    headers: { Authorization: `Bearer ${token}` },
    tags: { name: 'catalog_products' },
  });
  catalogLatency.add(res.timings.duration);
  if (res.status === 200) catalogOk.add(1);
  else catalogErrors.add(1);
  check(res, { 'catalog 200': (r) => r.status === 200 });
  return res;
}

export function reserve(token, body, idempotencyKey, admissionToken) {
  const headers = { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' };
  if (idempotencyKey) headers['Idempotency-Key'] = idempotencyKey;
  if (admissionToken) headers['X-Admission-Token'] = admissionToken;
  const res = http.post(`${BASE_URL}/api/cart/reserve`, JSON.stringify(body), {
    headers,
    tags: { name: 'cart_reserve' },
    timeout: '20s',
  });
  reserveLatency.add(res.timings.duration);
  const code = res.status === 409 || res.status === 429 ? (res.json('error.code') || '') : '';
  if (res.status === 201) reserveCreated.add(1);
  else if (res.status === 409) reserveSoldOut.add(1);
  else if (res.status === 429) reserveRateLimited.add(1);
  else if (res.status >= 500) reserve5xx.add(1);
  else reserveOther4xx.add(1);
  check(res, {
    'reserve status is 201/409/429 or controlled error': (r) => [201, 409, 429, 400, 404].includes(r.status),
    '409 is SOLD_OUT': () => res.status !== 409 || code === 'SOLD_OUT',
    '429 has Retry-After': (r) => r.status !== 429 || r.headers['Retry-After'] !== undefined,
  });
  return res;
}

export function checkout(token, reservationId, idempotencyKey) {
  const res = http.post(
    `${BASE_URL}/api/checkout`,
    JSON.stringify({ reservation_id: reservationId }),
    {
      headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json', 'Idempotency-Key': idempotencyKey },
      tags: { name: 'checkout' },
      timeout: '25s',
    },
  );
  checkoutLatency.add(res.timings.duration);
  if (res.status === 201) checkoutCreated.add(1);
  else if (res.status === 200) checkoutReplay.add(1);
  else if (res.status === 429) checkoutRateLimited.add(1);
  else if (res.status >= 500) checkout5xx.add(1);
  else checkoutOtherErrors.add(1);
  check(res, {
    'checkout is 201/200 or 429 shed or 409/400/503 controlled': (r) => [200, 201, 400, 403, 404, 409, 429, 503].includes(r.status),
    'checkout 429 has Retry-After': (r) => r.status !== 429 || r.headers['Retry-After'] !== undefined,
  });
  return res;
}

export function getOrder(token, orderId) {
  return http.get(`${BASE_URL}/api/orders/${encodeURIComponent(orderId)}`, {
    headers: { Authorization: `Bearer ${token}` },
    tags: { name: 'orders_get' },
    timeout: '10s',
  });
}

export function getEvalState(storeId, productId) {
  return http.get(
    `${BASE_URL}/api/eval/state?store_id=${encodeURIComponent(storeId)}&product_id=${encodeURIComponent(productId)}`,
    { tags: { name: 'eval_state' } },
  );
}

export function summaryPath(prefix) {
  // k6 writes --summary-export relative to the k6 process cwd; we mount /scripts in Docker.
  return __ENV.SUMMARY_OUT || `/scripts/results/${prefix}`;
}
