import { z } from 'zod';
import type { Engine } from './engine';
import {
  AppError,
  constantTimeEquals,
  envInt,
  envStr,
  errorToResponse,
  headerString,
  nowIso,
} from './util';
import {
  handleEvalSetup,
  handleEvalState,
  handleReservationClaim,
  handleReservationConfirm,
  handleReservationGet,
  handleReservationRelease,
  handleReserve,
  handleWaitingRoomEnter,
  parseJson,
} from './inventory';
import {
  handleCatalogProducts,
  handleReplayApply,
  handleReplayReset,
  handleRestockSuggestions,
  handleSnapshot,
} from './catalog';
import {
  handleListNotifications,
  handleNotificationCount,
  handleNotificationsByOrder,
} from './notifications';
import {
  cancelPayment,
  handleCancelPaymentRoute,
  handlePaymentIntentsRoute,
  handlePspTestConfigGet,
  handlePspTestConfigPost,
  handleRefundPaymentRoute,
} from './psp';
import {
  createCheckout,
  getOrderForUser,
  orderViewFor,
  processPaymentWebhook,
} from './checkout';
import { getOrderTraceFromDb, handleMcpRequest, metricsText } from './ops';
import { listDlq, listOutboxEvents, replayDlqRecord, seedDlqRecord, seedOutboxEvent } from './dlq';

export interface RequestMeta {
  route: string;
  service: string;
  userId?: string;
}

const CheckoutBody = z.object({
  reservation_id: z.string().min(1).max(128),
});

function jsonResponse(status: number, body: unknown, headers?: Record<string, string>): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json; charset=utf-8', ...(headers ?? {}) },
  });
}

function decodeSegment(raw: string): string {
  try {
    return decodeURIComponent(raw);
  } catch {
    throw new AppError(400, 'VALIDATION_ERROR', 'Malformed URL encoding');
  }
}

function paramId(raw: string): string {
  return z.string().min(1).max(128).parse(decodeSegment(raw));
}

function requireInternal(eng: Engine, request: Request): void {
  const expected = envStr(eng.env, 'INTERNAL_TOKEN', 'dev-internal-token-change-me');
  const provided = headerString(request.headers, 'x-internal-token');
  if (!provided || !constantTimeEquals(provided, expected)) {
    throw new AppError(401, 'UNAUTHORIZED', 'Missing or invalid internal service token');
  }
}

function authenticate(eng: Engine, request: Request, meta: RequestMeta): string {
  const user = eng.requireUser(request);
  meta.userId = user.sub;
  return user.sub;
}

async function handleCheckout(
  eng: Engine,
  request: Request,
  correlationId: string,
  meta: RequestMeta,
): Promise<Response> {
  const userId = authenticate(eng, request, meta);
  const idempotencyKey = headerString(request.headers, 'idempotency-key')?.trim();
  if (!idempotencyKey) {
    throw new AppError(400, 'IDEMPOTENCY_KEY_REQUIRED', 'Idempotency-Key header is required');
  }
  if (idempotencyKey.length > 200) {
    throw new AppError(400, 'VALIDATION_ERROR', 'Idempotency-Key header is too long');
  }
  const body = CheckoutBody.parse(await parseJson(request));

  eng.enforceRateLimit(
    'checkout',
    `rl:checkout:user:${userId}`,
    envInt(eng.env, 'CHECKOUT_USER_CAPACITY', 50),
    envInt(eng.env, 'CHECKOUT_USER_REFILL_PER_SEC', 10),
    'user',
  );
  eng.enforceRateLimit(
    'checkout',
    'rl:checkout:global',
    envInt(eng.env, 'CHECKOUT_GLOBAL_CAPACITY', 5000),
    envInt(eng.env, 'CHECKOUT_GLOBAL_REFILL_PER_SEC', 3000),
    'global',
  );

  let result;
  try {
    result = createCheckout(
      eng,
      {
        userId,
        idempotencyKey,
        reservationId: body.reservation_id,
        paymentTimeoutMs: envInt(eng.env, 'PAYMENT_TIMEOUT_MS', 20_000),
      },
      correlationId,
    );
  } catch (err) {
    if (err instanceof AppError) {
      eng.log('checkout', 'warn', 'checkout request rejected', {
        correlation_id: correlationId,
        route: meta.route,
        status: err.statusCode,
        fields: {
          error_code: err.code,
          reservation_id: body.reservation_id,
          status: err.statusCode,
        },
      });
      if (err.code === 'DEPENDENCY_UNAVAILABLE') {
        eng.inc(
          'saga_errors_total',
          'checkout',
          { service: 'checkout', reason: 'checkout_dependency_unavailable' },
          1,
        );
      }
    }
    throw err;
  }

  eng.log('checkout', 'info', result.created ? 'checkout order created' : 'checkout replayed', {
    correlation_id: correlationId,
    order_id: result.order.id,
    route: meta.route,
    fields: {
      order_id: result.order.id,
      reservation_id: result.order.reservation_id,
      order_status: result.order.status,
      payment_id: result.order.payment_id,
      replayed: !result.created,
    },
  });
  return jsonResponse(result.created ? 201 : 200, orderViewFor(result.order));
}

async function handleWebhook(
  eng: Engine,
  request: Request,
  correlationId: string,
  meta: RequestMeta,
): Promise<Response> {
  const rawBody = await request.text();
  const signature = headerString(request.headers, 'x-signature');
  const result = processPaymentWebhook(eng, {
    rawBody,
    signature,
    correlationId,
    route: meta.route,
  });
  return jsonResponse(result.status, result.body);
}

async function handleMcp(eng: Engine, request: Request): Promise<Response> {
  const raw = await request.text();
  let rpc: unknown;
  try {
    rpc = raw ? JSON.parse(raw) : undefined;
  } catch {
    return jsonResponse(400, {
      jsonrpc: '2.0',
      error: { code: -32700, message: 'Parse error' },
      id: null,
    });
  }
  const result = handleMcpRequest(eng.repo, eng.env, rpc);
  if (result.logMessage) {
    eng.log('ops-mcp', 'info', result.logMessage, {});
  }
  return result.response;
}

export async function routeRequest(
  eng: Engine,
  request: Request,
  url: URL,
  correlationId: string,
  meta: RequestMeta,
): Promise<Response> {
  const method = request.method.toUpperCase();
  const path = url.pathname;

  const setMeta = (route: string, service: string): void => {
    meta.route = route;
    meta.service = service;
  };

  // ---- Edge / ops endpoints ----
  if (path === '/healthz' && method === 'GET') {
    setMeta('/healthz', 'edge');
    return jsonResponse(200, { status: 'ok', service: 'edge' });
  }
  if (path === '/readyz' && method === 'GET') {
    setMeta('/readyz', 'edge');
    try {
      eng.repo.get('SELECT 1 AS ok');
      return jsonResponse(200, { status: 'ready', service: 'edge' });
    } catch {
      return jsonResponse(503, { status: 'not_ready', service: 'edge' });
    }
  }
  if (path === '/metrics' && method === 'GET') {
    setMeta('/metrics', 'edge');
    return new Response(metricsText(eng.repo), {
      status: 200,
      headers: { 'content-type': 'text/plain; version=0.0.4; charset=utf-8' },
    });
  }
  if (path === '/mcp') {
    setMeta('/mcp', 'ops-mcp');
    if (method === 'POST') return handleMcp(eng, request);
    return jsonResponse(
      405,
      {
        jsonrpc: '2.0',
        error: { code: -32000, message: 'Method not allowed; this stateless MCP endpoint only accepts POST.' },
        id: null,
      },
      { allow: 'POST' },
    );
  }

  // ---- Public API ----
  if (path === '/api/eval/setup' && method === 'POST') {
    setMeta('/api/eval/setup', 'inventory');
    const result = await handleEvalSetup(eng, request, correlationId);
    return jsonResponse(result.status, result.body);
  }
  if (path === '/api/eval/state' && method === 'GET') {
    setMeta('/api/eval/state', 'inventory');
    const result = await handleEvalState(eng, url);
    return jsonResponse(result.status, result.body);
  }
  if (path === '/api/waiting-room/enter' && method === 'POST') {
    setMeta('/api/waiting-room/enter', 'inventory');
    const userId = authenticate(eng, request, meta);
    const result = await handleWaitingRoomEnter(eng, request, userId);
    return jsonResponse(result.status, result.body);
  }
  if (path === '/api/cart/reserve' && method === 'POST') {
    setMeta('/api/cart/reserve', 'inventory');
    const userId = authenticate(eng, request, meta);
    const result = await handleReserve(eng, request, userId, correlationId);
    return jsonResponse(result.status, result.body);
  }

  {
    const m = /^\/api\/stores\/([^/]+)\/products$/.exec(path);
    if (m && method === 'GET') {
      setMeta('/api/stores/:storeId/products', 'catalog');
      authenticate(eng, request, meta);
      const storeId = paramId(m[1]!);
      return handleCatalogProducts(eng, storeId);
    }
    const r = /^\/api\/stores\/([^/]+)\/restock-suggestions$/.exec(path);
    if (r && method === 'GET') {
      setMeta('/api/stores/:storeId/restock-suggestions', 'catalog');
      authenticate(eng, request, meta);
      const storeId = paramId(r[1]!);
      const result = handleRestockSuggestions(eng, storeId, url);
      return jsonResponse(result.status, result.body);
    }
  }

  if (path === '/api/checkout' && method === 'POST') {
    setMeta('/api/checkout', 'checkout');
    return handleCheckout(eng, request, correlationId, meta);
  }
  if (path === '/api/payments/webhook' && method === 'POST') {
    setMeta('/api/payments/webhook', 'checkout');
    return handleWebhook(eng, request, correlationId, meta);
  }
  {
    const m = /^\/api\/orders\/([^/]+)$/.exec(path);
    if (m && method === 'GET') {
      setMeta('/api/orders/:id', 'checkout');
      const userId = authenticate(eng, request, meta);
      const orderId = paramId(m[1]!);
      const trace = getOrderForUser(eng, orderId, userId);
      return jsonResponse(200, trace);
    }
  }
  if (path === '/api/notifications' && method === 'GET') {
    setMeta('/api/notifications', 'notification');
    const userId = authenticate(eng, request, meta);
    const result = handleListNotifications(eng, userId);
    return jsonResponse(result.status, result.body);
  }

  // ---- Internal API ----
  {
    const action = /^\/internal\/reservations\/([^/]+)\/(claim|confirm|release)$/.exec(path);
    if (action && method === 'POST') {
      const id = paramId(action[1]!);
      const verb = action[2]!;
      setMeta(`/internal/reservations/:id/${verb}`, 'inventory');
      requireInternal(eng, request);
      let result;
      if (verb === 'claim') result = await handleReservationClaim(eng, id, request, correlationId);
      else if (verb === 'confirm') result = await handleReservationConfirm(eng, id, request, correlationId);
      else result = await handleReservationRelease(eng, id, request, correlationId);
      return jsonResponse(result.status, result.body);
    }
    const one = /^\/internal\/reservations\/([^/]+)$/.exec(path);
    if (one && method === 'GET') {
      setMeta('/internal/reservations/:id', 'inventory');
      requireInternal(eng, request);
      const id = paramId(one[1]!);
      const result = handleReservationGet(eng, id);
      return jsonResponse(result.status, result.body);
    }
  }

  {
    const m = /^\/internal\/orders\/([^/]+)$/.exec(path);
    if (m && method === 'GET') {
      setMeta('/internal/orders/:id', 'checkout');
      requireInternal(eng, request);
      const orderId = paramId(m[1]!);
      return jsonResponse(200, getOrderTraceFromDb(eng.repo, orderId));
    }
  }

  if (path === '/internal/payment_intents') {
    setMeta('/internal/payment_intents', 'mock-psp');
    if (method === 'POST') {
      requireInternal(eng, request);
      const result = await handlePaymentIntentsRoute(eng, request, correlationId);
      return jsonResponse(result.status, result.body);
    }
  }

  {
    const cancel = /^\/internal\/payments\/([^/]+)\/cancel$/.exec(path);
    if (cancel && method === 'POST') {
      setMeta('/internal/payments/:id/cancel', 'mock-psp');
      requireInternal(eng, request);
      const id = paramId(cancel[1]!);
      const result = await handleCancelPaymentRoute(eng, id, correlationId);
      return jsonResponse(result.status, result.body);
    }
    const refund = /^\/internal\/payments\/([^/]+)\/refund$/.exec(path);
    if (refund && method === 'POST') {
      setMeta('/internal/payments/:id/refund', 'mock-psp');
      requireInternal(eng, request);
      const id = paramId(refund[1]!);
      const result = await handleRefundPaymentRoute(eng, id, request, correlationId);
      return jsonResponse(result.status, result.body);
    }
  }

  if (path === '/internal/notifications/count' && method === 'GET') {
    setMeta('/internal/notifications/count', 'notification');
    requireInternal(eng, request);
    const result = handleNotificationCount(eng, url);
    return jsonResponse(result.status, result.body);
  }
  {
    const m = /^\/internal\/notifications\/([^/]+)$/.exec(path);
    if (m && method === 'GET') {
      setMeta('/internal/notifications/:orderId', 'notification');
      requireInternal(eng, request);
      const orderId = paramId(m[1]!);
      const result = handleNotificationsByOrder(eng, orderId);
      return jsonResponse(result.status, result.body);
    }
  }

  if (path === '/internal/snapshot' && method === 'GET') {
    setMeta('/internal/snapshot', 'catalog');
    requireInternal(eng, request);
    const result = handleSnapshot(eng);
    return jsonResponse(result.status, result.body);
  }
  if (path === '/internal/replay/reset' && method === 'POST') {
    setMeta('/internal/replay/reset', 'catalog');
    requireInternal(eng, request);
    const result = handleReplayReset(eng, correlationId);
    return jsonResponse(result.status, result.body);
  }
  if (path === '/internal/replay/apply' && method === 'POST') {
    setMeta('/internal/replay/apply', 'catalog');
    requireInternal(eng, request);
    const result = await handleReplayApply(eng, request);
    return jsonResponse(result.status, result.body);
  }
  if (path === '/internal/outbox' && method === 'GET') {
    setMeta('/internal/outbox', 'edge');
    requireInternal(eng, request);
    const limitRaw = url.searchParams.get('limit');
    const afterRaw = url.searchParams.get('after_id');
    return jsonResponse(
      200,
      listOutboxEvents(eng, {
        topic: url.searchParams.get('topic') ?? undefined,
        afterId: afterRaw ? Number(afterRaw) : 0,
        limit: limitRaw ? Number(limitRaw) : 1000,
      }),
    );
  }
  if (path === '/internal/dlq' && method === 'GET') {
    setMeta('/internal/dlq', 'edge');
    requireInternal(eng, request);
    const limitRaw = url.searchParams.get('limit');
    return jsonResponse(200, listDlq(eng, limitRaw ? Number(limitRaw) : 100));
  }
  {
    const replay = /^\/internal\/dlq\/(\d+)\/replay$/.exec(path);
    if (replay && method === 'POST') {
      setMeta('/internal/dlq/:id/replay', 'edge');
      requireInternal(eng, request);
      const result = replayDlqRecord(eng, Number(replay[1]));
      return jsonResponse(200, result);
    }
  }
  if (path === '/internal/eval/outbox' && method === 'POST') {
    setMeta('/internal/eval/outbox', 'edge');
    requireInternal(eng, request);
    const body = (await parseJson(request)) as { topic?: string; key?: string; event?: Record<string, any> };
    return jsonResponse(200, seedOutboxEvent(eng, body));
  }
  if (path === '/internal/eval/dlq' && method === 'POST') {
    setMeta('/internal/eval/dlq', 'edge');
    requireInternal(eng, request);
    const body = (await parseJson(request)) as Record<string, any>;
    return jsonResponse(200, seedDlqRecord(eng, body));
  }
  if (path === '/internal/telemetry/flush' && method === 'POST') {
    setMeta('/internal/telemetry/flush', 'edge');
    requireInternal(eng, request);
    const result = await eng.flushTelemetry(true);
    return jsonResponse(200, result);
  }

  {
    const cfgPath = '/internal/test/config';
    if (path === cfgPath && method === 'GET') {
      setMeta(cfgPath, 'mock-psp');
      requireInternal(eng, request);
      const result = handlePspTestConfigGet(eng);
      return jsonResponse(result.status, result.body);
    }
    if (path === cfgPath && method === 'POST') {
      setMeta(cfgPath, 'mock-psp');
      requireInternal(eng, request);
      const result = await handlePspTestConfigPost(eng, request, correlationId);
      return jsonResponse(result.status, result.body);
    }
  }

  throw new AppError(404, 'NOT_FOUND', `Route ${method} ${path}${url.search} not found`);
}

// Re-exported for tests that want to exercise the error envelope directly.
export { errorToResponse, cancelPayment, nowIso };
