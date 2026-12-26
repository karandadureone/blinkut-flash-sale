import { fileURLToPath } from 'node:url';
import {
  AppError,
  EVENT_TYPES,
  TOPICS,
  createApp,
  createKafka,
  createLogger,
  createPool,
  createProducer,
  createRedis,
  domain,
  envInt,
  envStr,
  makeUserAuth,
  requireInternal,
  runConsumer,
  runMigrations,
  startApp,
  withTransaction,
  type EventEnvelope,
} from '@blinkut/shared';
import { z } from 'zod';

const SERVICE = 'catalog';
const CONSUMER = 'catalog-projection';
const PORT = envInt('PORT', 3002);
const DATABASE_URL = envStr('DATABASE_URL', 'postgres://blinkut:blinkut@localhost:55432/catalog');
const REDIS_URL = envStr('REDIS_URL', 'redis://localhost:56379');
const KAFKA_BROKERS = envStr('KAFKA_BROKERS', 'localhost:59092');
const JWT_SECRET = envStr('JWT_SECRET', 'dev-jwt-secret-change-me');
const INTERNAL_TOKEN = envStr('INTERNAL_TOKEN', 'dev-internal-token-change-me');
const CACHE_TTL_SECONDS = envInt('CATALOG_CACHE_TTL_SECONDS', 30);
const cacheEnabled = envStr('CATALOG_CACHE_ENABLED', 'true') !== 'false';

const StockEventSchema = z.object({
  store_id: z.string().min(1),
  product_id: z.string().min(1),
  product: z.object({
    name: z.string().min(1),
    price_cents: z.number().int().min(0),
    currency: z.string().min(1),
  }),
  on_hand: z.number().int().min(0),
  reserved: z.number().int().min(0),
  sold: z.number().int().min(0),
  available: z.number().int().min(0),
  stock_version: z.number().int().min(1),
  qty: z.number().int().positive().optional(),
  order_id: z.string().nullable().optional(),
});

const KNOWN_INVENTORY_EVENTS = new Set<string>([
  EVENT_TYPES.PRODUCT_SEEDED,
  EVENT_TYPES.STOCK_RESERVED,
  EVENT_TYPES.STOCK_CONFIRMED,
  EVENT_TYPES.STOCK_RELEASED,
]);

interface CatalogRow {
  store_id: string;
  product_id: string;
  name: string;
  price_cents: number;
  currency: string;
  stock: number;
  stock_version: string | number;
  updated_at: Date;
}

async function main(): Promise<void> {
  const log = createLogger(SERVICE);
  const pool = createPool(SERVICE, DATABASE_URL, envInt('CATALOG_DB_POOL_MAX', 10));
  const applied = await runMigrations(pool, fileURLToPath(new URL('../migrations', import.meta.url)));
  log.info({ migrations: applied }, 'migrations applied');

  const redis = createRedis(REDIS_URL);
  redis.on('error', (err) => log.warn({ err: err.message }, 'redis client error'));
  const kafka = createKafka('catalog-service', KAFKA_BROKERS);
  const producer = await createProducer(kafka);

  async function applyInventoryEvent(event: EventEnvelope): Promise<'processed' | 'duplicate'> {
    if (!KNOWN_INVENTORY_EVENTS.has(event.type)) {
      throw new Error(`Unsupported inventory event type: ${event.type}`);
    }
    const data = StockEventSchema.parse(event.data);
    const productKey = `${data.store_id}:${data.product_id}`;

    return withTransaction(pool, async (client) => {
      const inbox = await client.query(
        `INSERT INTO processed_events (consumer, event_id, event_type)
         VALUES ($1, $2, $3)
         ON CONFLICT (consumer, event_id) DO NOTHING
         RETURNING event_id`,
        [CONSUMER, event.id, event.type],
      );
      if ((inbox.rowCount ?? 0) === 0) return 'duplicate' as const;

      const existing = await client.query<{ stock_version: string }>(
        'SELECT stock_version FROM products WHERE store_id = $1 AND product_id = $2',
        [data.store_id, data.product_id],
      );
      const currentVersion = existing.rows[0] ? Number(existing.rows[0].stock_version) : 0;
      if (data.stock_version <= currentVersion) {
        // A re-delivery under a different event id with an older aggregate version: inbox recorded, no state change.
        return 'duplicate' as const;
      }

      await client.query(
        `INSERT INTO products (store_id, product_id, name, price_cents, currency, stock, stock_version, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, now())
         ON CONFLICT (store_id, product_id) DO UPDATE
         SET name = EXCLUDED.name,
             price_cents = EXCLUDED.price_cents,
             currency = EXCLUDED.currency,
             stock = EXCLUDED.stock,
             stock_version = EXCLUDED.stock_version,
             updated_at = now()
         WHERE EXCLUDED.stock_version > products.stock_version`,
        [data.store_id, data.product_id, data.product.name, data.product.price_cents, data.product.currency, data.available, data.stock_version],
      );
      await client.query(
        `INSERT INTO store_catalog_version (store_id, version, updated_at)
         VALUES ($1, 1, now())
         ON CONFLICT (store_id) DO UPDATE
         SET version = store_catalog_version.version + 1, updated_at = now()`,
        [data.store_id],
      );
      if (event.type === EVENT_TYPES.STOCK_CONFIRMED && data.qty) {
        const occurredAt = Number.isNaN(Date.parse(event.occurred_at)) ? new Date() : new Date(event.occurred_at);
        await client.query(
          `INSERT INTO sales_ledger (event_id, store_id, product_id, order_id, qty, occurred_at)
           VALUES ($1, $2, $3, $4, $5, $6)
           ON CONFLICT (event_id) DO NOTHING`,
          [event.id, data.store_id, data.product_id, data.order_id ?? null, data.qty, occurredAt],
        );
      }
      log.debug({ event_id: event.id, type: event.type, key: productKey, stock_version: data.stock_version }, 'catalog projection applied');
      return 'processed' as const;
    });
  }

  const consumer = await runConsumer({
    kafka,
    groupId: CONSUMER,
    topic: TOPICS.INVENTORY,
    service: SERVICE,
    logger: log,
    producer,
    handler: applyInventoryEvent,
    maxAttempts: envInt('CONSUMER_MAX_ATTEMPTS', 3),
    retryBackoffMs: envInt('CONSUMER_RETRY_BACKOFF_MS', 150),
  });

  async function loadCatalog(storeId: string): Promise<{ body: string; cache: 'HIT' | 'MISS' | 'BYPASS' } | null> {
    const versionRes = await pool.query<{ version: string }>(
      'SELECT version FROM store_catalog_version WHERE store_id = $1',
      [storeId],
    );
    if (!versionRes.rows[0]) return null;
    const version = Number(versionRes.rows[0].version);
    const cacheKey = `catalog:store:${storeId}:v${version}`;

    if (cacheEnabled) {
      try {
        const cached = await redis.get(cacheKey);
        if (cached) {
          domain.cacheRequests.inc({ service: SERVICE, result: 'hit' });
          return { body: cached, cache: 'HIT' };
        }
      } catch (err) {
        log.warn({ err }, 'catalog cache read failed; falling back to postgres');
        domain.cacheRequests.inc({ service: SERVICE, result: 'bypass_error' });
      }
    }

    // Single statement = one MVCC snapshot, so the rows and the embedded version always agree.
    // Reading the version separately from the rows could otherwise cache v4 rows under a v3 key,
    // or vice versa, producing a body whose embedded version does not match its contents.
    const build = async (): Promise<{ version: number; body: string }> => {
      const rows = await pool.query<CatalogRow & { version: string }>(
        `SELECT v.version, p.product_id, p.name, p.price_cents, p.currency, p.stock, p.stock_version, p.updated_at
         FROM store_catalog_version v
         LEFT JOIN products p ON p.store_id = v.store_id
         WHERE v.store_id = $1
         ORDER BY p.product_id ASC`,
        [storeId],
      );
      if (rows.rows.length === 0) return { version: 0, body: '' };
      const snapshotVersion = Number(rows.rows[0]!.version);
      const products = rows.rows
        .filter((r) => r.product_id !== null)
        .map((r) => ({
          product_id: r.product_id,
          name: r.name,
          price_cents: r.price_cents,
          currency: r.currency,
          stock: r.stock,
          stock_version: Number(r.stock_version),
          updated_at: r.updated_at.toISOString(),
        }));
      return {
        version: snapshotVersion,
        body: JSON.stringify({ store_id: storeId, version: snapshotVersion, products }),
      };
    };

    if (cacheEnabled) {
      // Coalesce concurrent misses for the same immutable version key within this process.
      const existing = inFlight.get(cacheKey);
      if (existing) {
        const built = await existing;
        domain.cacheRequests.inc({ service: SERVICE, result: 'miss_coalesced' });
        return built.body ? { body: built.body, cache: 'MISS' } : null;
      }
      const promise = build();
      inFlight.set(cacheKey, promise);
      try {
        const built = await promise;
        if (!built.body) return null;
        try {
          // Cache under the version embedded in the snapshot, which may be newer than the key we missed on.
          await redis.set(`catalog:store:${storeId}:v${built.version}`, built.body, 'EX', CACHE_TTL_SECONDS);
          domain.cacheRequests.inc({ service: SERVICE, result: 'miss' });
        } catch (err) {
          log.warn({ err }, 'catalog cache write failed; serving from postgres');
          domain.cacheRequests.inc({ service: SERVICE, result: 'bypass_error' });
        }
        return { body: built.body, cache: 'MISS' };
      } finally {
        inFlight.delete(cacheKey);
      }
    }

    const built = await build();
    return built.body ? { body: built.body, cache: 'BYPASS' } : null;
  }

  const inFlight = new Map<string, Promise<{ version: number; body: string }>>();
  const app = createApp({
    service: SERVICE,
    readyCheck: async () => {
      await pool.query('SELECT 1');
      return true;
    },
  });
  const authenticate = makeUserAuth(JWT_SECRET);

  app.get('/api/stores/:storeId/products', { preHandler: authenticate }, async (request, reply) => {
    const { storeId } = z.object({ storeId: z.string().min(1).max(128) }).parse(request.params);
    const result = await loadCatalog(storeId);
    if (!result) throw new AppError(404, 'STORE_NOT_FOUND', 'Store not found in catalog');
    reply.header('x-cache', result.cache).header('content-type', 'application/json; charset=utf-8').send(result.body);
  });

  // Bonus: restock suggestions from confirmed-sales velocity and days of cover.
  app.get('/api/stores/:storeId/restock-suggestions', { preHandler: authenticate }, async (request) => {
    const { storeId } = z.object({ storeId: z.string().min(1).max(128) }).parse(request.params);
    const query = z
      .object({
        window_hours: z.coerce.number().int().min(1).max(720).default(24),
        lead_time_days: z.coerce.number().min(0).max(90).default(3),
        target_days: z.coerce.number().min(1).max(180).default(7),
      })
      .parse(request.query);
    const storeExists = await pool.query('SELECT 1 FROM store_catalog_version WHERE store_id = $1', [storeId]);
    if ((storeExists.rowCount ?? 0) === 0) throw new AppError(404, 'STORE_NOT_FOUND', 'Store not found in catalog');

    const rows = await pool.query<{
      product_id: string;
      name: string;
      stock: number;
      stock_version: string;
      units_sold: number;
    }>(
      `SELECT p.product_id, p.name, p.stock, p.stock_version, COALESCE(s.units_sold, 0)::int AS units_sold
       FROM products p
       LEFT JOIN (
         SELECT product_id, sum(qty)::int AS units_sold
         FROM sales_ledger
         WHERE store_id = $1 AND occurred_at >= now() - make_interval(hours => $2::int)
         GROUP BY product_id
       ) s ON s.product_id = p.product_id
       WHERE p.store_id = $1
       ORDER BY p.product_id ASC`,
      [storeId, query.window_hours],
    );
    const windowDays = query.window_hours / 24;
    const suggestions = rows.rows
      .map((r) => {
        const velocityPerDay = r.units_sold / windowDays;
        const daysOfCover = velocityPerDay > 0 ? r.stock / velocityPerDay : null;
        const reorderPoint = velocityPerDay * query.lead_time_days;
        const targetLevel = velocityPerDay * (query.lead_time_days + query.target_days);
        const suggestedReorderQty = velocityPerDay > 0 ? Math.max(0, Math.ceil(targetLevel - r.stock)) : 0;
        const needsRestock = suggestedReorderQty > 0;
        const reason = !needsRestock
          ? 'sufficient_stock'
          : daysOfCover !== null && daysOfCover <= query.lead_time_days
            ? 'stockout_risk_before_lead_time'
            : 'below_target_level';
        return {
          product_id: r.product_id,
          name: r.name,
          current_stock: r.stock,
          stock_version: Number(r.stock_version),
          units_sold_in_window: r.units_sold,
          velocity_units_per_day: Math.round(velocityPerDay * 1000) / 1000,
          days_of_cover: daysOfCover === null ? null : Math.round(daysOfCover * 100) / 100,
          reorder_point: Math.round(reorderPoint * 1000) / 1000,
          target_level: Math.round(targetLevel * 1000) / 1000,
          suggested_reorder_qty: suggestedReorderQty,
          needs_restock: needsRestock,
          reason,
        };
      })
      .sort((a, b) => Number(b.needs_restock) - Number(a.needs_restock) || b.suggested_reorder_qty - a.suggested_reorder_qty || a.product_id.localeCompare(b.product_id));

    return {
      store_id: storeId,
      generated_at: new Date().toISOString(),
      params: {
        window_hours: query.window_hours,
        lead_time_days: query.lead_time_days,
        target_days: query.target_days,
      },
      formula: {
        velocity_units_per_day: 'units_sold_in_window / (window_hours / 24)',
        days_of_cover: 'current_stock / velocity_units_per_day (null when no sales)',
        reorder_point: 'velocity_units_per_day * lead_time_days',
        target_level: 'velocity_units_per_day * (lead_time_days + target_days)',
        suggested_reorder_qty: 'ceil(target_level - current_stock), floored at 0',
      },
      suggestions,
    };
  });

  // ---- Internal API (not routed by Caddy): projection rebuild / replay + snapshot ----

  app.get('/internal/snapshot', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    const products = await pool.query<CatalogRow>(
      `SELECT product_id, name, price_cents, currency, stock, stock_version, updated_at, store_id
       FROM products ORDER BY store_id ASC, product_id ASC`,
    );
    const versions = await pool.query<{ store_id: string; version: string }>(
      'SELECT store_id, version FROM store_catalog_version ORDER BY store_id ASC',
    );
    const sales = await pool.query<{ count: number; qty: number }>(
      'SELECT count(*)::int AS count, COALESCE(sum(qty), 0)::int AS qty FROM sales_ledger',
    );
    return {
      store_versions: Object.fromEntries(versions.rows.map((v) => [v.store_id, Number(v.version)])),
      products: products.rows.map((r) => ({
        store_id: r.store_id,
        product_id: r.product_id,
        name: r.name,
        price_cents: r.price_cents,
        currency: r.currency,
        stock: r.stock,
        stock_version: Number(r.stock_version),
      })),
      sales_ledger: sales.rows[0] ?? { count: 0, qty: 0 },
      processed_events: (await pool.query<{ count: number }>('SELECT count(*)::int AS count FROM processed_events')).rows[0]?.count ?? 0,
    };
  });

  app.post('/internal/replay/reset', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    await withTransaction(pool, async (client) => {
      await client.query('TRUNCATE TABLE products, store_catalog_version, processed_events, sales_ledger RESTART IDENTITY');
    });
    request.log.warn('catalog projection reset for replay');
    return { reset: true };
  });

  app.post('/internal/replay/apply', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    const event = request.body as EventEnvelope;
    if (!event || typeof event !== 'object' || typeof event.id !== 'string' || typeof event.type !== 'string' || !event.data) {
      throw new AppError(400, 'VALIDATION_ERROR', 'Body must be an event envelope {id,type,occurred_at,data}');
    }
    const result = await applyInventoryEvent({
      ...event,
      occurred_at: typeof event.occurred_at === 'string' ? event.occurred_at : new Date().toISOString(),
      correlation_id: typeof event.correlation_id === 'string' ? event.correlation_id : 'replay',
      causation_id: typeof event.causation_id === 'string' ? event.causation_id : 'replay',
      producer: typeof event.producer === 'string' ? event.producer : 'replay',
    });
    return { result };
  });

  await startApp(app, PORT);
  app.log.info({ port: PORT, cache_ttl_seconds: CACHE_TTL_SECONDS }, 'catalog service started');

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    app.log.info({ signal }, 'shutting down catalog service');
    await consumer.disconnect().catch(() => undefined);
    await producer.disconnect().catch(() => undefined);
    await app.close().catch(() => undefined);
    await redis.quit().catch(() => undefined);
    await pool.end().catch(() => undefined);
    process.exit(0);
  };
  process.once('SIGTERM', () => void shutdown('SIGTERM'));
  process.once('SIGINT', () => void shutdown('SIGINT'));
}

main().catch((err) => {
  const log = createLogger(SERVICE);
  log.error({ err }, 'catalog service failed to start');
  process.exit(1);
});
