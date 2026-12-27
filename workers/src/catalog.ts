import { z } from 'zod';
import type { Engine } from './engine';
import { EVENT_TYPES, TOPICS, type EventEnvelope } from './events';
import { AppError, envBool, envInt, envStr, nowIso } from './util';
import { parseJson } from './inventory';

const CONSUMER = 'catalog-projection';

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
  stock_version: number;
  updated_at: string;
}

/**
 * Apply an inventory event to the catalog read model. Caller owns the transaction.
 * Idempotent via the inbox table and guarded by stock_version monotonicity.
 */
export function applyInventoryEvent(eng: Engine, event: EventEnvelope): 'processed' | 'duplicate' {
  if (!KNOWN_INVENTORY_EVENTS.has(event.type)) {
    throw new Error(`Unsupported inventory event type: ${event.type}`);
  }
  const data = StockEventSchema.parse(event.data);
  const inboxKey = eng.repo.get<{ event_id: string }>(
    'SELECT event_id FROM catalog_processed_events WHERE consumer = ? AND event_id = ?',
    CONSUMER,
    event.id,
  );
  if (inboxKey) return 'duplicate';
  eng.repo.run(
    'INSERT INTO catalog_processed_events (consumer, event_id, event_type) VALUES (?, ?, ?)',
    CONSUMER,
    event.id,
    event.type,
  );
  const existing = eng.repo.get<{ stock_version: number }>(
    'SELECT stock_version FROM catalog_products WHERE store_id = ? AND product_id = ?',
    data.store_id,
    data.product_id,
  );
  const currentVersion = existing ? Number(existing.stock_version) : 0;
  if (data.stock_version <= currentVersion) {
    return 'duplicate';
  }
  const now = nowIso();
  if (existing) {
    eng.repo.run(
      `UPDATE catalog_products
       SET name = ?, price_cents = ?, currency = ?, stock = ?, stock_version = ?, updated_at = ?
       WHERE store_id = ? AND product_id = ? AND stock_version < ?`,
      data.product.name,
      data.product.price_cents,
      data.product.currency,
      data.available,
      data.stock_version,
      now,
      data.store_id,
      data.product_id,
      data.stock_version,
    );
  } else {
    eng.repo.run(
      `INSERT INTO catalog_products (store_id, product_id, name, price_cents, currency, stock, stock_version, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      data.store_id,
      data.product_id,
      data.product.name,
      data.product.price_cents,
      data.product.currency,
      data.available,
      data.stock_version,
      now,
    );
  }
  const versionRow = eng.repo.get<{ version: number }>(
    'SELECT version FROM store_catalog_version WHERE store_id = ?',
    data.store_id,
  );
  if (versionRow) {
    eng.repo.run(
      'UPDATE store_catalog_version SET version = version + 1, updated_at = ? WHERE store_id = ?',
      now,
      data.store_id,
    );
  } else {
    eng.repo.run(
      'INSERT INTO store_catalog_version (store_id, version, updated_at) VALUES (?, 1, ?)',
      data.store_id,
      now,
    );
  }
  if (event.type === EVENT_TYPES.STOCK_CONFIRMED && data.qty) {
    const occurredAt = Number.isNaN(Date.parse(event.occurred_at)) ? now : new Date(event.occurred_at).toISOString();
    eng.repo.run(
      `INSERT INTO sales_ledger (event_id, store_id, product_id, order_id, qty, occurred_at)
       VALUES (?, ?, ?, ?, ?, ?)
       ON CONFLICT(event_id) DO NOTHING`,
      event.id,
      data.store_id,
      data.product_id,
      data.order_id ?? null,
      data.qty,
      occurredAt,
    );
  }
  return 'processed';
}

interface CachedCatalog {
  body: string;
  cache: 'HIT' | 'MISS' | 'BYPASS';
}

function loadCatalog(eng: Engine, storeId: string): CachedCatalog | null {
  const versionRow = eng.repo.get<{ version: number }>(
    'SELECT version FROM store_catalog_version WHERE store_id = ?',
    storeId,
  );
  if (!versionRow) return null;
  const version = Number(versionRow.version);
  const cacheEnabled = envStr(eng.env, 'CATALOG_CACHE_ENABLED', 'true') !== 'false';
  const cacheKey = `catalog:store:${storeId}:v${version}`;
  const ttlSeconds = envInt(eng.env, 'CATALOG_CACHE_TTL_SECONDS', 30);
  if (cacheEnabled) {
    const cached = eng.repo.get<{ body: string; expires_at: number }>(
      'SELECT body, expires_at FROM catalog_cache WHERE cache_key = ?',
      cacheKey,
    );
    if (cached && Number(cached.expires_at) > Date.now()) {
      eng.inc('catalog_cache_requests_total', 'catalog', { service: 'catalog', result: 'hit' }, 1);
      return { body: cached.body, cache: 'HIT' };
    }
  }
  const rows = eng.repo.all<
    CatalogRow & { version: number }
  >(
    `SELECT v.version, p.store_id, p.product_id, p.name, p.price_cents, p.currency, p.stock, p.stock_version, p.updated_at
     FROM store_catalog_version v
     LEFT JOIN catalog_products p ON p.store_id = v.store_id
     WHERE v.store_id = ?
     ORDER BY p.product_id ASC`,
    storeId,
  );
  if (rows.length === 0) return null;
  const snapshotVersion = Number(rows[0]!.version);
  const products = rows
    .filter((r) => r.product_id !== null && r.product_id !== undefined)
    .map((r) => ({
      product_id: r.product_id,
      name: r.name,
      price_cents: Number(r.price_cents),
      currency: r.currency,
      stock: Number(r.stock),
      stock_version: Number(r.stock_version),
      updated_at: r.updated_at,
    }));
  const body = JSON.stringify({ store_id: storeId, version: snapshotVersion, products });
  if (!cacheEnabled) return { body, cache: 'BYPASS' };
  const embeddedKey = `catalog:store:${storeId}:v${snapshotVersion}`;
  eng.repo.run(
    `INSERT INTO catalog_cache (cache_key, body, expires_at) VALUES (?, ?, ?)
     ON CONFLICT(cache_key) DO UPDATE SET body = excluded.body, expires_at = excluded.expires_at`,
    embeddedKey,
    body,
    Date.now() + ttlSeconds * 1000,
  );
  eng.inc('catalog_cache_requests_total', 'catalog', { service: 'catalog', result: 'miss' }, 1);
  return { body, cache: 'MISS' };
}

export function handleCatalogProducts(eng: Engine, storeId: string): Response {
  const result = loadCatalog(eng, storeId);
  if (!result) throw new AppError(404, 'STORE_NOT_FOUND', 'Store not found in catalog');
  return new Response(result.body, {
    status: 200,
    headers: { 'content-type': 'application/json; charset=utf-8', 'x-cache': result.cache },
  });
}

const RestockQuery = z.object({
  window_hours: z.coerce.number().int().min(1).max(720).default(24),
  lead_time_days: z.coerce.number().min(0).max(90).default(3),
  target_days: z.coerce.number().min(1).max(180).default(7),
});

export function handleRestockSuggestions(eng: Engine, storeId: string, url: URL): { status: number; body: unknown } {
  const raw: Record<string, string | undefined> = {};
  for (const key of ['window_hours', 'lead_time_days', 'target_days']) {
    const v = url.searchParams.get(key);
    if (v !== null) raw[key] = v;
  }
  const query = RestockQuery.parse(raw);
  const storeExists = eng.repo.get<{ x: number }>(
    'SELECT 1 AS x FROM store_catalog_version WHERE store_id = ?',
    storeId,
  );
  if (!storeExists) throw new AppError(404, 'STORE_NOT_FOUND', 'Store not found in catalog');
  const cutoff = new Date(Date.now() - query.window_hours * 3600_000).toISOString();
  const rows = eng.repo.all<{
    product_id: string;
    name: string;
    stock: number;
    stock_version: number;
    units_sold: number;
  }>(
    `SELECT p.product_id, p.name, p.stock, p.stock_version, COALESCE(s.units_sold, 0) AS units_sold
     FROM catalog_products p
     LEFT JOIN (
       SELECT product_id, SUM(qty) AS units_sold
       FROM sales_ledger
       WHERE store_id = ? AND occurred_at >= ?
       GROUP BY product_id
     ) s ON s.product_id = p.product_id
     WHERE p.store_id = ?
     ORDER BY p.product_id ASC`,
    storeId,
    cutoff,
    storeId,
  );
  const windowDays = query.window_hours / 24;
  const suggestions = rows
    .map((r) => {
      const unitsSold = Number(r.units_sold);
      const currentStock = Number(r.stock);
      const velocityPerDay = unitsSold / windowDays;
      const daysOfCover = velocityPerDay > 0 ? currentStock / velocityPerDay : null;
      const reorderPoint = velocityPerDay * query.lead_time_days;
      const targetLevel = velocityPerDay * (query.lead_time_days + query.target_days);
      const suggestedReorderQty = velocityPerDay > 0 ? Math.max(0, Math.ceil(targetLevel - currentStock)) : 0;
      const needsRestock = suggestedReorderQty > 0;
      const reason = !needsRestock
        ? 'sufficient_stock'
        : daysOfCover !== null && daysOfCover <= query.lead_time_days
          ? 'stockout_risk_before_lead_time'
          : 'below_target_level';
      return {
        product_id: r.product_id,
        name: r.name,
        current_stock: currentStock,
        stock_version: Number(r.stock_version),
        units_sold_in_window: unitsSold,
        velocity_units_per_day: Math.round(velocityPerDay * 1000) / 1000,
        days_of_cover: daysOfCover === null ? null : Math.round(daysOfCover * 100) / 100,
        reorder_point: Math.round(reorderPoint * 1000) / 1000,
        target_level: Math.round(targetLevel * 1000) / 1000,
        suggested_reorder_qty: suggestedReorderQty,
        needs_restock: needsRestock,
        reason,
      };
    })
    .sort(
      (a, b) =>
        Number(b.needs_restock) - Number(a.needs_restock) ||
        b.suggested_reorder_qty - a.suggested_reorder_qty ||
        a.product_id.localeCompare(b.product_id),
    );
  return {
    status: 200,
    body: {
      store_id: storeId,
      generated_at: nowIso(),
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
    },
  };
}

export function handleSnapshot(eng: Engine): { status: number; body: unknown } {
  const products = eng.repo.all<CatalogRow>(
    'SELECT store_id, product_id, name, price_cents, currency, stock, stock_version, updated_at FROM catalog_products ORDER BY store_id ASC, product_id ASC',
  );
  const versions = eng.repo.all<{ store_id: string; version: number }>(
    'SELECT store_id, version FROM store_catalog_version ORDER BY store_id ASC',
  );
  const sales = eng.repo.get<{ count: number; qty: number }>(
    'SELECT count(*) AS count, COALESCE(sum(qty), 0) AS qty FROM sales_ledger',
  );
  const processed = eng.repo.get<{ count: number }>(
    'SELECT count(*) AS count FROM catalog_processed_events',
  );
  return {
    status: 200,
    body: {
      store_versions: Object.fromEntries(versions.map((v) => [v.store_id, Number(v.version)])),
      products: products.map((r) => ({
        store_id: r.store_id,
        product_id: r.product_id,
        name: r.name,
        price_cents: Number(r.price_cents),
        currency: r.currency,
        stock: Number(r.stock),
        stock_version: Number(r.stock_version),
      })),
      sales_ledger: { count: Number(sales?.count ?? 0), qty: Number(sales?.qty ?? 0) },
      processed_events: Number(processed?.count ?? 0),
    },
  };
}

export function handleReplayReset(eng: Engine, correlationId: string): { status: number; body: unknown } {
  eng.tx(() => {
    eng.repo.run('DELETE FROM catalog_products');
    eng.repo.run('DELETE FROM store_catalog_version');
    eng.repo.run('DELETE FROM catalog_processed_events');
    eng.repo.run('DELETE FROM sales_ledger');
    eng.repo.run('DELETE FROM catalog_cache');
    eng.log('catalog', 'warn', 'catalog projection reset for replay', { correlation_id: correlationId });
  });
  return { status: 200, body: { reset: true } };
}

export async function handleReplayApply(
  eng: Engine,
  request: Request,
): Promise<{ status: number; body: unknown }> {
  const raw = await parseJson(request, true);
  const event = raw as Partial<EventEnvelope> | null;
  if (!event || typeof event !== 'object' || typeof event.id !== 'string' || typeof event.type !== 'string' || !event.data) {
    throw new AppError(400, 'VALIDATION_ERROR', 'Body must be an event envelope {id,type,occurred_at,data}');
  }
  const normalized: EventEnvelope = {
    ...(event as EventEnvelope),
    occurred_at: typeof event.occurred_at === 'string' ? event.occurred_at : nowIso(),
    correlation_id: typeof event.correlation_id === 'string' ? event.correlation_id : 'replay',
    causation_id: typeof event.causation_id === 'string' ? event.causation_id : 'replay',
    producer: typeof event.producer === 'string' ? event.producer : 'replay',
  };
  const result = eng.tx(() => applyInventoryEvent(eng, normalized));
  return { status: 200, body: { result } };
}

export function replayTopicFor(): string {
  return TOPICS.INVENTORY;
}
