import { signWebhook } from '@blinkut/shared';

function base(name: string, fallback: string): string {
  return (process.env[name] || fallback).replace(/\/$/, '');
}

export const cfg = {
  get publicBaseUrl() {
    return base('PUBLIC_BASE_URL', 'http://localhost:8080');
  },
  get inventoryUrl() {
    return base('INVENTORY_URL', 'http://localhost:53001');
  },
  get catalogUrl() {
    return base('CATALOG_URL', 'http://localhost:53002');
  },
  get checkoutUrl() {
    return base('CHECKOUT_URL', 'http://localhost:53003');
  },
  get notificationUrl() {
    return base('NOTIFICATION_URL', 'http://localhost:53004');
  },
  get pspUrl() {
    return base('MOCK_PSP_URL', 'http://localhost:53006');
  },
  get internalToken() {
    return process.env.INTERNAL_TOKEN || 'dev-internal-token-change-me';
  },
  get webhookSecret() {
    return process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test';
  },
  get kafkaBrokers() {
    return process.env.KAFKA_BROKERS || 'localhost:59092';
  },
};

export interface ApiResponse<T = any> {
  status: number;
  ok: boolean;
  headers: Headers;
  body: T;
  text: string;
}

export async function request<T = any>(
  baseUrl: string,
  method: string,
  path: string,
  opts: { token?: string; body?: unknown; rawBody?: string; headers?: Record<string, string>; internal?: boolean; timeoutMs?: number } = {},
): Promise<ApiResponse<T>> {
  const headers: Record<string, string> = { accept: 'application/json', ...(opts.headers ?? {}) };
  if (opts.token) headers.authorization = `Bearer ${opts.token}`;
  if (opts.internal) headers['x-internal-token'] = cfg.internalToken;
  let body: string | undefined;
  if (opts.rawBody !== undefined) {
    body = opts.rawBody;
    headers['content-type'] = headers['content-type'] ?? 'application/json';
  } else if (opts.body !== undefined) {
    body = JSON.stringify(opts.body);
    headers['content-type'] = 'application/json';
  }
  const res = await fetch(`${baseUrl}${path}`, {
    method,
    headers,
    body,
    signal: AbortSignal.timeout(opts.timeoutMs ?? 15000),
  });
  const text = await res.text();
  let parsed: unknown = undefined;
  try {
    parsed = text ? JSON.parse(text) : undefined;
  } catch {
    parsed = undefined;
  }
  return { status: res.status, ok: res.ok, headers: res.headers, body: parsed as T, text };
}

export function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

export async function waitFor<T>(
  fn: () => Promise<T | null | undefined | false>,
  opts: { timeoutMs?: number; intervalMs?: number; label?: string } = {},
): Promise<T> {
  const timeoutMs = opts.timeoutMs ?? 20_000;
  const intervalMs = opts.intervalMs ?? 150;
  const deadline = Date.now() + timeoutMs;
  let lastError: unknown;
  while (Date.now() < deadline) {
    try {
      const value = await fn();
      if (value) return value;
    } catch (err) {
      lastError = err;
    }
    await sleep(intervalMs);
  }
  throw new Error(
    `Timed out after ${timeoutMs}ms waiting for ${opts.label ?? 'condition'}${lastError ? `: ${lastError instanceof Error ? lastError.message : String(lastError)}` : ''}`,
  );
}

export interface EvalUser {
  id: string;
  token: string;
}

export interface EvalSetupResponse {
  users: EvalUser[];
  store_id: string;
  product_id: string;
  stock: number;
  stock_version: number;
  catalog_synced: boolean;
}

export async function evalSetup(input: {
  store_id: string;
  product_id: string;
  stock: number;
  users: number;
  name?: string;
  price_cents?: number;
  currency?: string;
}): Promise<EvalSetupResponse> {
  const res = await request<EvalSetupResponse>(cfg.publicBaseUrl, 'POST', '/api/eval/setup', { body: input, timeoutMs: 20000 });
  if (res.status !== 201 && res.status !== 200) {
    throw new Error(`eval setup failed: HTTP ${res.status} ${res.text.slice(0, 300)}`);
  }
  return res.body;
}

export async function evalState(storeId: string, productId: string): Promise<ApiResponse<any>> {
  return request(
    cfg.publicBaseUrl,
    'GET',
    `/api/eval/state?store_id=${encodeURIComponent(storeId)}&product_id=${encodeURIComponent(productId)}`,
  );
}

export async function getCatalog(token: string, storeId: string): Promise<ApiResponse<any>> {
  return request(cfg.publicBaseUrl, 'GET', `/api/stores/${encodeURIComponent(storeId)}/products`, { token });
}

export async function reserve(
  token: string,
  body: { store_id: string; product_id: string; qty: number; allow_nearest_store?: boolean },
  opts: { idempotencyKey?: string; admissionToken?: string } = {},
): Promise<ApiResponse<any>> {
  const headers: Record<string, string> = {};
  if (opts.idempotencyKey) headers['idempotency-key'] = opts.idempotencyKey;
  if (opts.admissionToken) headers['x-admission-token'] = opts.admissionToken;
  return request(cfg.publicBaseUrl, 'POST', '/api/cart/reserve', { token, body, headers });
}

export async function checkout(
  token: string,
  reservationId: string,
  idempotencyKey?: string,
): Promise<ApiResponse<any>> {
  return request(cfg.publicBaseUrl, 'POST', '/api/checkout', {
    token,
    body: { reservation_id: reservationId },
    headers: idempotencyKey ? { 'idempotency-key': idempotencyKey } : {},
  });
}

export async function getOrder(token: string, orderId: string): Promise<ApiResponse<any>> {
  return request(cfg.publicBaseUrl, 'GET', `/api/orders/${encodeURIComponent(orderId)}`, { token });
}

export async function getOrderInternal(orderId: string): Promise<ApiResponse<any>> {
  return request(cfg.checkoutUrl, 'GET', `/internal/orders/${encodeURIComponent(orderId)}`, {
    headers: { 'x-internal-token': cfg.internalToken },
  });
}

export function makeWebhookPayload(input: {
  id?: string;
  type: 'payment.succeeded' | 'payment.failed';
  order_id: string;
  payment_id: string;
  amount_cents: number;
  currency: string;
  failure_code?: string;
}): Record<string, unknown> {
  return {
    id: input.id ?? `evt_${crypto.randomUUID()}`,
    type: input.type,
    created_at: new Date().toISOString(),
    data: {
      payment_id: input.payment_id,
      order_id: input.order_id,
      amount_cents: input.amount_cents,
      currency: input.currency,
      ...(input.failure_code ? { failure_code: input.failure_code } : {}),
    },
  };
}

export async function postWebhook(
  payload: unknown,
  opts: { secret?: string; timestamp?: number; signature?: string; rawBody?: string; baseUrl?: string } = {},
): Promise<ApiResponse<any>> {
  const rawBody = opts.rawBody ?? JSON.stringify(payload);
  const signature =
    opts.signature ??
    signWebhook(opts.secret ?? cfg.webhookSecret, rawBody, opts.timestamp ?? Math.floor(Date.now() / 1000));
  return request(opts.baseUrl ?? cfg.publicBaseUrl, 'POST', '/api/payments/webhook', {
    rawBody,
    headers: { 'x-signature': signature },
  });
}

export async function setPspConfig(patch: {
  force_outcome?: 'random' | 'success' | 'failure';
  failure_rate?: number;
  min_delay_ms?: number;
  max_delay_ms?: number;
}): Promise<ApiResponse<any>> {
  return request(cfg.pspUrl, 'POST', '/internal/test/config', {
    body: patch,
    headers: { 'x-internal-token': cfg.internalToken },
  });
}

export async function notificationCount(orderId: string): Promise<{ count: number; notifications: any[] }> {
  const res = await request(cfg.notificationUrl, 'GET', `/internal/notifications/count?order_id=${encodeURIComponent(orderId)}`, {
    headers: { 'x-internal-token': cfg.internalToken },
  });
  if (!res.ok) throw new Error(`notification count failed: HTTP ${res.status} ${res.text.slice(0, 200)}`);
  return res.body;
}

export async function catalogSnapshot(): Promise<any> {
  const res = await request(cfg.catalogUrl, 'GET', '/internal/snapshot', {
    headers: { 'x-internal-token': cfg.internalToken },
  });
  if (!res.ok) throw new Error(`catalog snapshot failed: HTTP ${res.status} ${res.text.slice(0, 200)}`);
  return res.body;
}

export async function waitForCatalogStock(
  token: string,
  storeId: string,
  productId: string,
  predicate: (product: any) => boolean,
  timeoutMs = 5000,
): Promise<any> {
  return waitFor(
    async () => {
      const res = await getCatalog(token, storeId);
      if (!res.ok) return null;
      const product = (res.body.products as any[]).find((p) => p.product_id === productId);
      return product && predicate(product) ? product : null;
    },
    { timeoutMs, intervalMs: 150, label: `catalog product ${storeId}/${productId}` },
  );
}

export class CheckRunner {
  private passedCount = 0;
  private failedCount = 0;
  private readonly failures: string[] = [];

  constructor(private readonly suite: string) {}

  section(title: string): void {
    console.log(`\n── ${title} ──`);
  }

  pass(name: string, detail = ''): void {
    this.passedCount++;
    console.log(`  PASS  ${name}${detail ? ` — ${detail}` : ''}`);
  }

  fail(name: string, detail = ''): void {
    this.failedCount++;
    this.failures.push(`${name}: ${detail}`);
    console.log(`  FAIL  ${name}${detail ? ` — ${detail}` : ''}`);
  }

  check(name: string, condition: boolean, detail = ''): boolean {
    if (condition) this.pass(name, detail);
    else this.fail(name, detail);
    return condition;
  }

  summary(): { passed: number; failed: number; failures: string[] } {
    console.log(`\n${this.suite}: ${this.passedCount} passed, ${this.failedCount} failed`);
    for (const f of this.failures) console.log(`  - ${f}`);
    return { passed: this.passedCount, failed: this.failedCount, failures: this.failures };
  }
}

export function parseArgs(argv = process.argv.slice(2)): Record<string, string | boolean> {
  const out: Record<string, string | boolean> = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (!arg.startsWith('--')) continue;
    const eq = arg.indexOf('=');
    const key = eq >= 0 ? arg.slice(2, eq) : arg.slice(2);
    if (eq >= 0) out[key] = arg.slice(eq + 1);
    else if (i + 1 < argv.length && !argv[i + 1]!.startsWith('--')) out[key] = argv[++i]!;
    else out[key] = true;
  }
  return out;
}
