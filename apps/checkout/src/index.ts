import { fileURLToPath } from 'node:url';
import {
  AppError,
  Bulkhead,
  BulkheadRejectedError,
  TokenBucketLimiter,
  createApp,
  createKafka,
  createLogger,
  createPool,
  createProducer,
  createRedis,
  domain,
  envInt,
  envStr,
  headerString,
  makeUserAuth,
  requireInternal,
  requireUserId,
  retryAfterSecondsFromMs,
  runMigrations,
  runWithCorrelation,
  startApp,
  startOutboxRelay,
  verifyWebhookSignature,
} from '@blinkut/shared';
import { z } from 'zod';
import { makeSagaDeps } from './clients';
import {
  advanceOrder,
  createCheckout,
  getOrderForUser,
  getOrderTrace,
  handlePaymentWebhook,
  orderView,
  type WebhookPayload,
} from './core';

const SERVICE = 'checkout';
const PORT = envInt('PORT', 3003);
const DATABASE_URL = envStr('DATABASE_URL', 'postgres://blinkut:blinkut@localhost:55432/checkout');
const REDIS_URL = envStr('REDIS_URL', 'redis://localhost:56379');
const KAFKA_BROKERS = envStr('KAFKA_BROKERS', 'localhost:59092');
const INVENTORY_URL = envStr('INVENTORY_URL', 'http://inventory:3001');
const PSP_URL = envStr('MOCK_PSP_URL', 'http://mock-psp:3006');
const JWT_SECRET = envStr('JWT_SECRET', 'dev-jwt-secret-change-me');
const INTERNAL_TOKEN = envStr('INTERNAL_TOKEN', 'dev-internal-token-change-me');
const PAYMENT_WEBHOOK_SECRET = envStr('PAYMENT_WEBHOOK_SECRET', 'whsec_aiopen_r2_test');
const WEBHOOK_TOLERANCE_SECONDS = envInt('WEBHOOK_TOLERANCE_SECONDS', 300);
const PAYMENT_TIMEOUT_MS = envInt('PAYMENT_TIMEOUT_MS', 20_000);
const SWEEP_INTERVAL_MS = envInt('ORDER_SWEEP_INTERVAL_MS', 1000);
const INVENTORY_TIMEOUT_MS = envInt('INVENTORY_TIMEOUT_MS', 2500);
const PSP_TIMEOUT_MS = envInt('PSP_TIMEOUT_MS', 3000);

const CheckoutBody = z.object({
  reservation_id: z.string().min(1).max(128),
});

const WebhookPayloadSchema = z
  .object({
    id: z.string().min(1).max(128),
    type: z.string().min(1).max(128),
    created_at: z.string().optional(),
    data: z
      .object({
        payment_id: z.string().min(1).max(128),
        order_id: z.string().min(1).max(128),
        amount_cents: z.number().int().min(0),
        currency: z.string().min(3).max(3),
        failure_code: z.string().max(128).nullable().optional(),
      })
      .passthrough(),
  })
  .passthrough();

async function main(): Promise<void> {
  const log = createLogger(SERVICE);
  const pool = createPool(SERVICE, DATABASE_URL);
  const applied = await runMigrations(pool, fileURLToPath(new URL('../migrations', import.meta.url)));
  log.info({ migrations: applied }, 'migrations applied');

  const redis = createRedis(REDIS_URL);
  redis.on('error', (err) => log.warn({ err: err.message }, 'redis client error'));
  const kafka = createKafka('checkout-service', KAFKA_BROKERS);
  const producer = await createProducer(kafka);
  const limiter = new TokenBucketLimiter(redis, 'rl:checkout');
  const bulkhead = new Bulkhead({
    maxConcurrent: envInt('CHECKOUT_BULKHEAD_MAX_CONCURRENT', 128),
    maxQueue: envInt('CHECKOUT_BULKHEAD_MAX_QUEUE', 2000),
    waitTimeoutMs: envInt('CHECKOUT_BULKHEAD_WAIT_TIMEOUT_MS', 2500),
    retryAfterSeconds: 1,
  });
  const checkoutUserCapacity = envInt('CHECKOUT_USER_CAPACITY', 50);
  const checkoutUserRefill = envInt('CHECKOUT_USER_REFILL_PER_SEC', 10);
  const checkoutGlobalCapacity = envInt('CHECKOUT_GLOBAL_CAPACITY', 5000);
  const checkoutGlobalRefill = envInt('CHECKOUT_GLOBAL_REFILL_PER_SEC', 3000);

  const deps = makeSagaDeps({
    inventoryUrl: INVENTORY_URL,
    pspUrl: PSP_URL,
    internalToken: INTERNAL_TOKEN,
    inventoryTimeoutMs: INVENTORY_TIMEOUT_MS,
    pspTimeoutMs: PSP_TIMEOUT_MS,
    circuitFailureThreshold: envInt('DEPENDENCY_CIRCUIT_FAILURE_THRESHOLD', 5),
    circuitOpenMs: envInt('DEPENDENCY_CIRCUIT_OPEN_MS', 5000),
    onCircuitTransition: (state, previous, name) => {
      domain.circuitBreakerTransitions.inc({ service: SERVICE, dependency: name, state });
      log.warn({ dependency: name, circuit_state: state, previous_state: previous }, 'dependency circuit breaker transition');
    },
  });

  const app = createApp({
    service: SERVICE,
    readyCheck: async () => {
      await pool.query('SELECT 1');
      return true;
    },
  });
  const authenticate = makeUserAuth(JWT_SECRET);

  // Capture the exact raw bytes for webhook signature verification.
  app.removeContentTypeParser('application/json');
  app.addContentTypeParser('application/json', { parseAs: 'buffer' }, (request, body, done) => {
    const buf = Buffer.isBuffer(body) ? body : Buffer.from(String(body ?? ''));
    request.rawBody = buf;
    if (buf.length === 0) {
      done(null, {});
      return;
    }
    try {
      done(null, JSON.parse(buf.toString('utf8')));
    } catch {
      const err = new Error('Malformed JSON body') as Error & { statusCode?: number; code?: string };
      err.statusCode = 400;
      err.code = 'FST_ERR_CTP_INVALID_JSON_BODY';
      done(err, undefined);
    }
  });
  app.addContentTypeParser('*', { parseAs: 'buffer' }, (request, body, done) => {
    const buf = Buffer.isBuffer(body) ? body : Buffer.from(String(body ?? ''));
    request.rawBody = buf;
    try {
      done(null, buf.length === 0 ? {} : JSON.parse(buf.toString('utf8')));
    } catch {
      const err = new Error('Malformed request body') as Error & { statusCode?: number; code?: string };
      err.statusCode = 400;
      err.code = 'FST_ERR_CTP_INVALID_JSON_BODY';
      done(err, undefined);
    }
  });

  async function enforceRateLimit(bucketKey: string, capacity: number, refillPerSec: number, reason: string): Promise<void> {
    try {
      const result = await limiter.consume({ key: bucketKey, capacity, refillPerSec });
      if (!result.allowed) {
        domain.rateLimited.inc({ service: SERVICE, reason });
        throw new AppError(429, 'RATE_LIMITED', 'Too many requests; slow down', {
          retryAfterSeconds: retryAfterSecondsFromMs(result.retryAfterMs),
        });
      }
    } catch (err) {
      if (err instanceof AppError) throw err;
      app.log.warn({ err }, 'rate limiter unavailable; failing open');
    }
  }

  // ---- Public API ----

  app.post('/api/checkout', { preHandler: authenticate }, async (request, reply) => {
    const userId = requireUserId(request);
    const idempotencyKey = headerString(request, 'idempotency-key')?.trim();
    if (!idempotencyKey) {
      throw new AppError(400, 'IDEMPOTENCY_KEY_REQUIRED', 'Idempotency-Key header is required');
    }
    if (idempotencyKey.length > 200) {
      throw new AppError(400, 'VALIDATION_ERROR', 'Idempotency-Key header is too long');
    }
    const body = CheckoutBody.parse(request.body);

    await enforceRateLimit(`user:${userId}`, checkoutUserCapacity, checkoutUserRefill, 'user');
    await enforceRateLimit('global:checkout', checkoutGlobalCapacity, checkoutGlobalRefill, 'global');

    let result;
    try {
      result = await bulkhead.run(() =>
        createCheckout(pool, deps, {
          userId,
          idempotencyKey,
          reservationId: body.reservation_id,
          paymentTimeoutMs: PAYMENT_TIMEOUT_MS,
        }),
      );
    } catch (err) {
      if (err instanceof BulkheadRejectedError) {
        domain.rateLimited.inc({ service: SERVICE, reason: 'bulkhead' });
        domain.sagaErrors.inc({ service: SERVICE, reason: 'bulkhead_shed' });
        throw new AppError(429, 'LOAD_SHED', 'Checkout capacity is saturated; retry shortly', {
          retryAfterSeconds: err.retryAfterSeconds,
        });
      }
      if (err instanceof AppError) {
        request.log.warn(
          { error_code: err.code, reservation_id: body.reservation_id, status: err.statusCode },
          'checkout request rejected',
        );
        if (err.code === 'DEPENDENCY_UNAVAILABLE') {
          domain.sagaErrors.inc({ service: SERVICE, reason: 'checkout_dependency_unavailable' });
        }
      }
      throw err;
    }

    request.log.info(
      {
        order_id: result.order.id,
        reservation_id: result.order.reservation_id,
        order_status: result.order.status,
        payment_id: result.order.payment_id,
        replayed: !result.created,
      },
      result.created ? 'checkout order created' : 'checkout replayed',
    );
    return reply.code(result.created ? 201 : 200).send(orderView(result.order));
  });

  app.post('/api/payments/webhook', async (request, reply) => {
    const rawBody =
      request.rawBody ??
      Buffer.from(typeof request.body === 'string' ? request.body : JSON.stringify(request.body ?? {}));
    const signature = headerString(request, 'x-signature');
    const verification = verifyWebhookSignature(signature, rawBody, PAYMENT_WEBHOOK_SECRET, {
      toleranceSeconds: WEBHOOK_TOLERANCE_SECONDS,
    });
    if (!verification.valid) {
      domain.webhookEvents.inc({ service: SERVICE, result: 'invalid_signature' });
      request.log.warn(
        { reason: verification.reason, has_signature: Boolean(signature) },
        'payment webhook rejected: invalid signature',
      );
      throw new AppError(401, 'UNAUTHORIZED', 'Invalid webhook signature');
    }

    let json: unknown;
    try {
      json = JSON.parse(rawBody.toString('utf8'));
    } catch {
      throw new AppError(400, 'VALIDATION_ERROR', 'Malformed JSON body');
    }
    const payload = WebhookPayloadSchema.parse(json) as unknown as WebhookPayload;
    const outcome = await handlePaymentWebhook(pool, deps, payload);
    request.log.info(
      {
        event_id: payload.id,
        event_type: payload.type,
        order_id: payload.data.order_id,
        payment_id: payload.data.payment_id,
        duplicate: outcome.duplicate,
        ignored: outcome.ignored,
        order_status: outcome.order_status,
        action: outcome.action,
      },
      'payment webhook handled',
    );
    return reply.code(200).send({ received: true, ...outcome });
  });

  app.get('/api/orders/:id', { preHandler: authenticate }, async (request) => {
    const userId = requireUserId(request);
    const { id } = z.object({ id: z.string().min(1).max(128) }).parse(request.params);
    const view = await getOrderForUser(pool, id, userId);
    return view;
  });

  // ---- Internal API (not routed by Caddy) ----

  app.get('/internal/orders/:id', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    const { id } = z.object({ id: z.string().min(1).max(128) }).parse(request.params);
    return getOrderTrace(pool, id);
  });

  // ---- Background workers ----

  const relay = startOutboxRelay({ pool, producer, service: SERVICE, logger: app.log });

  let sweeping = false;
  const sweeper = setInterval(() => {
    if (sweeping) return;
    sweeping = true;
    void runWithCorrelation(undefined, async () => {
      try {
        const due = await pool.query<{ id: string }>(
          `SELECT id FROM orders
           WHERE (status IN ('CREATED', 'PAYMENT_PENDING') AND (payment_deadline <= now() OR payment_status IN ('SUCCEEDED', 'FAILED')))
              OR status = 'REFUND_PENDING'
           ORDER BY updated_at ASC
           LIMIT $1`,
          [envInt('ORDER_SWEEP_BATCH', 100)],
        );
        const chunkSize = 8;
        for (let i = 0; i < due.rows.length; i += chunkSize) {
          const chunk = due.rows.slice(i, i + chunkSize);
          await Promise.all(
            chunk.map(async (row) => {
              try {
                const result = await advanceOrder(pool, deps, row.id);
                if (result.action !== 'NOOP') {
                  app.log.info(
                    { order_id: row.id, order_status: result.order.status, action: result.action, via: 'sweeper' },
                    'order advanced by sweeper',
                  );
                }
              } catch (err) {
                domain.sagaErrors.inc({ service: SERVICE, reason: 'sweeper_advance_failed' });
                app.log.error({ err, order_id: row.id, via: 'sweeper' }, 'order advance failed in sweeper');
              }
            }),
          );
        }
      } catch (err) {
        app.log.error({ err }, 'order timeout sweep failed');
      } finally {
        sweeping = false;
      }
    });
  }, SWEEP_INTERVAL_MS);
  sweeper.unref();

  await startApp(app, PORT);
  app.log.info(
    {
      port: PORT,
      payment_timeout_ms: PAYMENT_TIMEOUT_MS,
      sweep_interval_ms: SWEEP_INTERVAL_MS,
      webhook_tolerance_seconds: WEBHOOK_TOLERANCE_SECONDS,
    },
    'checkout service started',
  );

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    app.log.info({ signal }, 'shutting down checkout service');
    clearInterval(sweeper);
    await relay.stop();
    await app.close().catch(() => undefined);
    await producer.disconnect().catch(() => undefined);
    await redis.quit().catch(() => undefined);
    await pool.end().catch(() => undefined);
    process.exit(0);
  };
  process.once('SIGTERM', () => void shutdown('SIGTERM'));
  process.once('SIGINT', () => void shutdown('SIGINT'));
}

main().catch((err) => {
  const log = createLogger(SERVICE);
  log.error({ err }, 'checkout service failed to start');
  process.exit(1);
});
