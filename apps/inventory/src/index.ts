import { createHash } from 'node:crypto';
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
  envBool,
  envInt,
  envStr,
  headerString,
  makeUserAuth,
  parseList,
  requireInternal,
  requireUserId,
  retryAfterSecondsFromMs,
  runMigrations,
  runWithCorrelation,
  signAdmissionToken,
  signUserToken,
  startApp,
  startOutboxRelay,
  verifyAdmissionToken,
} from '@blinkut/shared';
import { z } from 'zod';
import {
  claimReservation,
  confirmReservation,
  expireReservations,
  getEvalState,
  getReservation,
  releaseReservation,
  reserveStock,
  seedStock,
} from './core';
import { WaitingRoom, isWaitingRoomRequired, type WaitingRoomConfig } from './waiting-room';

const SERVICE = 'inventory';
const PORT = envInt('PORT', 3001);
const DATABASE_URL = envStr('DATABASE_URL', 'postgres://blinkut:blinkut@localhost:55432/inventory');
const REDIS_URL = envStr('REDIS_URL', 'redis://localhost:56379');
const KAFKA_BROKERS = envStr('KAFKA_BROKERS', 'localhost:59092');
const JWT_SECRET = envStr('JWT_SECRET', 'dev-jwt-secret-change-me');
const INTERNAL_TOKEN = envStr('INTERNAL_TOKEN', 'dev-internal-token-change-me');
const ADMISSION_SECRET = envStr('ADMISSION_SECRET', `${JWT_SECRET}:admission`);
const EVAL_MODE = envBool('EVAL_MODE', false);
const RESERVATION_TTL_SECONDS = envInt('RESERVATION_TTL_SECONDS', 30);
const CATALOG_URL = envStr('CATALOG_URL', 'http://catalog:3002');
const EVAL_CATALOG_SYNC_TIMEOUT_MS = envInt('EVAL_CATALOG_SYNC_TIMEOUT_MS', 5000);
const JWT_TTL_SECONDS = envInt('JWT_TTL_SECONDS', 86_400);
const ADMISSION_TOKEN_TTL_SECONDS = envInt('ADMISSION_TOKEN_TTL_SECONDS', 60);
const SWEEP_INTERVAL_MS = envInt('RESERVATION_SWEEP_INTERVAL_MS', 1000);

const waitingConfig: WaitingRoomConfig = {
  products: new Set(parseList(envStr('WAITING_ROOM_PRODUCTS', ''))),
  batchSize: envInt('WAITING_ROOM_BATCH_SIZE', 100),
  leaseMs: envInt('WAITING_ROOM_LEASE_MS', 1000),
  maxQueue: envInt('WAITING_ROOM_MAX_QUEUE', 5000),
};

const ReserveBody = z.object({
  store_id: z.string().min(1).max(128),
  product_id: z.string().min(1).max(128),
  qty: z.number().int().positive().max(1_000_000),
  allow_nearest_store: z.boolean().optional(),
});

const SetupBody = z.object({
  store_id: z.string().min(1).max(128),
  product_id: z.string().min(1).max(128),
  stock: z.number().int().min(0).max(2_000_000_000),
  users: z.number().int().min(1).max(10_000),
  name: z.string().min(1).max(200).optional(),
  price_cents: z.number().int().min(0).max(100_000_000).optional(),
  currency: z.string().min(3).max(3).optional(),
});

const EnterBody = z.object({
  store_id: z.string().min(1).max(128),
  product_id: z.string().min(1).max(128),
});

const ClaimBody = z.object({ order_id: z.string().min(1).max(128), user_id: z.string().min(1).max(128) });
const ConfirmBody = z.object({ order_id: z.string().min(1).max(128) });
const ReleaseBody = z.object({
  order_id: z.string().min(1).max(128).optional(),
  reason: z.string().min(1).max(64).default('RELEASED'),
});

function bodyHash(input: { store_id: string; product_id: string; qty: number; allow_nearest_store?: boolean }): string {
  return createHash('sha256')
    .update(JSON.stringify({ ...input, allow_nearest_store: input.allow_nearest_store === true }))
    .digest('hex');
}

async function main(): Promise<void> {
  const log = createLogger(SERVICE);
  const pool = createPool(SERVICE, DATABASE_URL);
  const applied = await runMigrations(pool, fileURLToPath(new URL('../migrations', import.meta.url)));
  log.info({ migrations: applied }, 'migrations applied');

  const redis = createRedis(REDIS_URL);
  const kafka = createKafka('inventory-service', KAFKA_BROKERS);
  const producer = await createProducer(kafka);
  const limiter = new TokenBucketLimiter(redis, 'rl:inventory');
  const waitingRoom = new WaitingRoom(redis, waitingConfig);
  const bulkhead = new Bulkhead({
    maxConcurrent: envInt('BULKHEAD_MAX_CONCURRENT', 32),
    maxQueue: envInt('BULKHEAD_MAX_QUEUE', 2000),
    waitTimeoutMs: envInt('BULKHEAD_WAIT_TIMEOUT_MS', 2000),
    retryAfterSeconds: 1,
  });

  const userCapacity = envInt('RESERVE_USER_CAPACITY', 50);
  const userRefill = envInt('RESERVE_USER_REFILL_PER_SEC', 10);
  const globalCapacity = envInt('RESERVE_GLOBAL_CAPACITY', 5000);
  const globalRefill = envInt('RESERVE_GLOBAL_REFILL_PER_SEC', 3000);

  const app = createApp({
    service: SERVICE,
    readyCheck: async () => {
      await pool.query('SELECT 1');
      return true;
    },
  });
  const authenticate = makeUserAuth(JWT_SECRET);

  async function enforceRateLimit(
    bucketKey: string,
    capacity: number,
    refillPerSec: number,
    reason: string,
  ): Promise<void> {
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

  app.post('/api/eval/setup', async (request, reply) => {
    if (!EVAL_MODE) throw new AppError(404, 'NOT_FOUND', 'Not found');
    const body = SetupBody.parse(request.body);
    const counters = await seedStock(pool, {
      storeId: body.store_id,
      productId: body.product_id,
      stock: body.stock,
      name: body.name ?? `Flash Product ${body.product_id}`,
      priceCents: body.price_cents ?? 49_900,
      currency: body.currency ?? 'INR',
    });
    const users = Array.from({ length: body.users }, () => {
      const id = `usr_${crypto.randomUUID()}`;
      return { id, token: signUserToken(id, JWT_SECRET, JWT_TTL_SECONDS) };
    });

    let catalogSynced = false;
    const deadline = Date.now() + EVAL_CATALOG_SYNC_TIMEOUT_MS;
    while (Date.now() < deadline) {
      try {
        const resp = await fetch(`${CATALOG_URL.replace(/\/$/, '')}/api/stores/${encodeURIComponent(body.store_id)}/products`, {
          headers: {
            authorization: `Bearer ${users[0]!.token}`,
            'x-correlation-id': String(request.id),
          },
          signal: AbortSignal.timeout(1000),
        });
        if (resp.ok) {
          const data = (await resp.json()) as { products?: Array<{ product_id: string; stock: number; stock_version: number }> };
          const product = data.products?.find((p) => p.product_id === body.product_id);
          if (product && product.stock_version >= counters.stock_version && product.stock === counters.available) {
            catalogSynced = true;
            break;
          }
        }
      } catch {
        // catalog may still be starting or catching up; retry until timeout
      }
      await new Promise((r) => setTimeout(r, 50));
    }
    request.log.info(
      { store_id: body.store_id, product_id: body.product_id, stock_version: counters.stock_version, catalog_synced: catalogSynced },
      'eval setup seeded stock',
    );
    return reply.code(201).send({
      users,
      store_id: body.store_id,
      product_id: body.product_id,
      stock: counters.available,
      stock_version: counters.stock_version,
      catalog_synced: catalogSynced,
    });
  });

  app.get('/api/eval/state', async (request) => {
    if (!EVAL_MODE) throw new AppError(404, 'NOT_FOUND', 'Not found');
    const query = z.object({ store_id: z.string().min(1), product_id: z.string().min(1) }).parse(request.query);
    const state = await getEvalState(pool, query.store_id, query.product_id);
    if (!state) throw new AppError(404, 'PRODUCT_NOT_FOUND', 'Product not seeded at this store');
    return state;
  });

  app.post('/api/waiting-room/enter', { preHandler: authenticate }, async (request) => {
    const userId = requireUserId(request);
    const body = EnterBody.parse(request.body);
    if (!isWaitingRoomRequired(waitingConfig, body.store_id, body.product_id)) {
      domain.waitingRoom.inc({ service: SERVICE, result: 'not_required' });
      return { admitted: true, admission_token: null, position: 0, retry_after_seconds: 0 };
    }
    let decision;
    try {
      decision = await waitingRoom.enter(body.store_id, body.product_id, userId);
    } catch (err) {
      request.log.error({ err }, 'waiting room unavailable');
      throw new AppError(503, 'DEPENDENCY_UNAVAILABLE', 'Waiting room temporarily unavailable', { retryAfterSeconds: 1 });
    }
    if (decision.full) {
      domain.waitingRoom.inc({ service: SERVICE, result: 'full' });
      domain.rateLimited.inc({ service: SERVICE, reason: 'waiting_room_full' });
      throw new AppError(429, 'LOAD_SHED', 'Waiting room is full; retry later', {
        retryAfterSeconds: retryAfterSecondsFromMs(decision.retryAfterMs),
      });
    }
    if (!decision.admitted) {
      domain.waitingRoom.inc({ service: SERVICE, result: 'queued' });
      return {
        admitted: false,
        admission_token: null,
        position: decision.position,
        retry_after_seconds: retryAfterSecondsFromMs(decision.retryAfterMs),
      };
    }
    const admissionToken = signAdmissionToken(
      { sub: userId, store_id: body.store_id, product_id: body.product_id },
      ADMISSION_SECRET,
      ADMISSION_TOKEN_TTL_SECONDS,
    );
    domain.waitingRoom.inc({ service: SERVICE, result: 'admitted' });
    return {
      admitted: true,
      admission_token: admissionToken,
      position: 0,
      retry_after_seconds: 0,
      expires_in_seconds: ADMISSION_TOKEN_TTL_SECONDS,
    };
  });

  app.post('/api/cart/reserve', { preHandler: authenticate }, async (request, reply) => {
    const userId = requireUserId(request);
    const body = ReserveBody.parse(request.body);
    const idempotencyKey = headerString(request, 'idempotency-key');

    if (isWaitingRoomRequired(waitingConfig, body.store_id, body.product_id)) {
      const token = headerString(request, 'x-admission-token');
      try {
        if (!token) throw new Error('missing admission token');
        const payload = verifyAdmissionToken(token, ADMISSION_SECRET);
        if (payload.sub !== userId || payload.store_id !== body.store_id || payload.product_id !== body.product_id) {
          throw new Error('admission token does not match request');
        }
      } catch {
        domain.waitingRoom.inc({ service: SERVICE, result: 'rejected' });
        domain.rateLimited.inc({ service: SERVICE, reason: 'waiting_room' });
        throw new AppError(429, 'WAITING_ROOM_REQUIRED', 'Join the waiting room and retry with X-Admission-Token', {
          retryAfterSeconds: 1,
        });
      }
    }

    await enforceRateLimit(`user:${userId}`, userCapacity, userRefill, 'user');
    await enforceRateLimit('global:reserve', globalCapacity, globalRefill, 'global');

    let result;
    try {
      result = await bulkhead.run(() =>
        reserveStock(pool, {
          userId,
          storeId: body.store_id,
          productId: body.product_id,
          qty: body.qty,
          ttlSeconds: RESERVATION_TTL_SECONDS,
          idempotencyKey,
          requestHash: bodyHash(body),
          allowNearestStore: body.allow_nearest_store === true,
        }),
      );
    } catch (err) {
      if (err instanceof BulkheadRejectedError) {
        domain.rateLimited.inc({ service: SERVICE, reason: 'bulkhead' });
        domain.reservationsRejected.inc({ service: SERVICE, reason: 'load_shed' });
        throw new AppError(429, 'LOAD_SHED', 'Reserve capacity is saturated; retry shortly', {
          retryAfterSeconds: err.retryAfterSeconds,
        });
      }
      if (err instanceof AppError) {
        if (err.code === 'SOLD_OUT') domain.reservationsRejected.inc({ service: SERVICE, reason: 'sold_out' });
        throw err;
      }
      throw err;
    }

    if (!result.replayed) domain.reservationsCreated.inc({ service: SERVICE });
    return reply.code(result.replayed ? 200 : 201).send({
      reservation_id: result.reservation.id,
      reservation_status: result.reservation.status,
      store_id: result.reservation.store_id,
      product_id: result.reservation.product_id,
      qty: result.reservation.qty,
      expires_at: result.reservation.expires_at.toISOString(),
      stock: result.stock,
      requested_store_id: body.store_id,
      fulfilled_by_store_id: result.reservation.store_id,
      fulfilled_from_other_store: result.reservation.store_id !== body.store_id,
    });
  });

  // ---- Internal API (not routed by Caddy) ----

  app.get('/internal/reservations/:id', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    const { id } = z.object({ id: z.string().min(1) }).parse(request.params);
    const reservation = await getReservation(pool, id);
    if (!reservation) throw new AppError(404, 'RESERVATION_NOT_FOUND', 'Reservation not found');
    return {
      ...reservation,
      expired: reservation.status === 'RESERVED' && reservation.expires_at.getTime() <= Date.now(),
    };
  });

  app.post('/internal/reservations/:id/claim', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    const { id } = z.object({ id: z.string().min(1) }).parse(request.params);
    const body = ClaimBody.parse(request.body);
    return claimReservation(pool, { reservationId: id, orderId: body.order_id, userId: body.user_id });
  });

  app.post('/internal/reservations/:id/confirm', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    const { id } = z.object({ id: z.string().min(1) }).parse(request.params);
    const body = ConfirmBody.parse(request.body);
    const result = await confirmReservation(pool, { reservationId: id, orderId: body.order_id });
    if (result.outcome === 'confirmed' || result.outcome === 'already_confirmed') {
      domain.reservationTransitions.inc({ service: SERVICE, status: 'CONFIRMED', reason: 'CHECKOUT' });
    } else if (result.outcome === 'expired') {
      domain.reservationTransitions.inc({ service: SERVICE, status: 'EXPIRED', reason: 'EXPIRED' });
    }
    return result;
  });

  app.post('/internal/reservations/:id/release', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    const { id } = z.object({ id: z.string().min(1) }).parse(request.params);
    const body = ReleaseBody.parse(request.body);
    const result = await releaseReservation(pool, { reservationId: id, orderId: body.order_id, reason: body.reason });
    if (result.outcome === 'released') {
      domain.reservationTransitions.inc({
        service: SERVICE,
        status: result.reservation?.status ?? 'RELEASED',
        reason: body.reason,
      });
    }
    return result;
  });

  // ---- Background workers ----

  const relay = startOutboxRelay({ pool, producer, service: SERVICE, logger: app.log });
  let sweeping = false;
  const sweeper = setInterval(() => {
    if (sweeping) return;
    sweeping = true;
    void runWithCorrelation(undefined, async () => {
      try {
        const expired = await expireReservations(pool, 200);
        if (expired > 0) {
          app.log.info({ expired }, 'expired due reservations');
          for (let i = 0; i < expired; i++) {
            domain.reservationTransitions.inc({ service: SERVICE, status: 'EXPIRED', reason: 'TTL' });
          }
        }
      } catch (err) {
        app.log.error({ err }, 'reservation expiry sweep failed');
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
      eval_mode: EVAL_MODE,
      reservation_ttl_seconds: RESERVATION_TTL_SECONDS,
      waiting_room_products: [...waitingConfig.products],
    },
    'inventory service started',
  );

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    app.log.info({ signal }, 'shutting down inventory service');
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
  log.error({ err }, 'inventory service failed to start');
  process.exit(1);
});
