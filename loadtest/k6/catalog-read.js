import { sleep } from 'k6';
import {
  getCatalog,
  setupEval,
} from './lib.js';

// Cached catalog read benchmark: constant arrival rate against GET /api/stores/:id/products.
const RATE = parseInt(__ENV.RATE || '1000', 10);
const DURATION = __ENV.DURATION || '30s';
const PRE_ALLOCATED_VUS = parseInt(__ENV.PRE_VUS || '100', 10);
const MAX_VUS = parseInt(__ENV.MAX_VUS || '400', 10);
const USERS = 20;
const RUN_ID = Date.now().toString(36);
const STORE_ID = __ENV.STORE_ID || `k6-catalog-${RUN_ID}`;
const PRODUCT_ID = `product-${RUN_ID}`;

export const options = {
  scenarios: {
    catalog_reads: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: PRE_ALLOCATED_VUS,
      maxVUs: MAX_VUS,
    },
  },
  thresholds: {
    catalog_errors: ['count==0'],
    'http_req_duration{name:catalog_products}': ['p(95)<100'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
  const setup = setupEval({
    store_id: STORE_ID,
    product_id: PRODUCT_ID,
    stock: 100,
    users: USERS,
    name: 'Blinkut Catalog Benchmark Phone',
    price_cents: 49900,
  });
  return { store_id: STORE_ID, product_id: PRODUCT_ID, users: setup.users };
}

export default function (data) {
  const token = data.users[Math.floor(Math.random() * data.users.length)].token;
  getCatalog(token, data.store_id);
  sleep(0.01);
}

export function handleSummary(data) {
  const m = data.metrics;
  const v = (name) => (m[name] && m[name].values ? m[name].values : {});
  const d = v('http_req_duration');
  const durSec = parseFloat(DURATION.endsWith('s') ? DURATION : DURATION.endsWith('m') ? `${parseInt(DURATION, 10) * 60}` : DURATION) || 30;
  const summary = {
    scenario: 'catalog_read',
    target_rate_rps: RATE,
    duration: DURATION,
    achieved_rps: Math.round(((v('http_reqs').count || 0) / durSec) * 10) / 10,
    requests: v('http_reqs').count,
    cached_hits: v('catalog_ok').count,
    errors: v('catalog_errors').count,
    latency_ms: { avg: d.avg, p50: d.med, p95: d['p(95)'], p99: d['p(99)'], max: d.max },
    http_req_failed_rate: v('http_req_failed').rate,
    threshold_failed: Object.entries(m).flatMap(([name, metric]) =>
      metric.thresholds ? Object.entries(metric.thresholds).filter(([, r]) => !r.ok).map(([t]) => `${name}: ${t}`) : [],
    ),
  };
  const out = { stdout: `\n=== catalog-read summary ===\n${JSON.stringify(summary, null, 2)}\n` };
  if (__ENV.SUMMARY_OUT) out[__ENV.SUMMARY_OUT] = JSON.stringify(summary, null, 2);
  return out;
}
