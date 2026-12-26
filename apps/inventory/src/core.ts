import {
  AppError,
  EVENT_TYPES,
  TOPICS,
  availableOf,
  enqueueOutbox,
  getCorrelationId,
  makeEvent,
  withTransaction,
  type EventEnvelope,
  type InventoryProductSeededData,
  type InventoryStockEventData,
  type ProductInfo,
  type StockCounters,
} from '@blinkut/shared';
import type { Pool, PoolClient } from 'pg';

export interface StockRow {
  store_id: string;
  product_id: string;
  name: string;
  price_cents: number;
  currency: string;
  on_hand: number;
  reserved: number;
  sold: number;
  version: string | number;
  epoch: string | number;
  updated_at: Date;
}

export interface ReservationRow {
  id: string;
  user_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  status: 'RESERVED' | 'CONFIRMED' | 'RELEASED' | 'EXPIRED';
  order_id: string | null;
  expires_at: Date;
  created_at: Date;
  updated_at: Date;
  release_reason: string | null;
}

export interface ReservationView extends ReservationRow {
  name: string;
  price_cents: number;
  currency: string;
}

function productOf(stock: StockRow): ProductInfo {
  return { name: stock.name, price_cents: stock.price_cents, currency: stock.currency };
}

export function countersOf(stock: StockRow): StockCounters {
  return {
    on_hand: stock.on_hand,
    reserved: stock.reserved,
    sold: stock.sold,
    available: availableOf(stock.on_hand, stock.reserved, stock.sold),
    stock_version: Number(stock.version),
  };
}

function stockKey(storeId: string, productId: string): string {
  return `${storeId}:${productId}`;
}

function correlation(): string {
  return getCorrelationId() ?? 'internal';
}

function reservationViewOf(row: ReservationRow & { name?: string; price_cents?: number; currency?: string }): ReservationView {
  return {
    ...row,
    name: row.name ?? '',
    price_cents: row.price_cents ?? 0,
    currency: row.currency ?? 'INR',
  };
}

export interface SeedInput {
  storeId: string;
  productId: string;
  stock: number;
  name: string;
  priceCents: number;
  currency: string;
}

export async function seedStock(pool: Pool, input: SeedInput): Promise<StockCounters> {
  return withTransaction(pool, async (client) => {
    const existingRes = await client.query<StockRow>(
      'SELECT * FROM stock WHERE store_id = $1 AND product_id = $2 FOR UPDATE',
      [input.storeId, input.productId],
    );
    let row: StockRow;
    if (existingRes.rows[0]) {
      const old = existingRes.rows[0];
      const nextVersion = Number(old.version) + 1;
      const nextEpoch = Number(old.epoch) + 1;
      const upd = await client.query<StockRow>(
        `UPDATE stock
         SET name = $3, price_cents = $4, currency = $5, on_hand = $6, reserved = 0, sold = 0,
             version = $7, epoch = $8, updated_at = now()
         WHERE store_id = $1 AND product_id = $2
         RETURNING *`,
        [input.storeId, input.productId, input.name, input.priceCents, input.currency, input.stock, nextVersion, nextEpoch],
      );
      row = upd.rows[0]!;
      await client.query(
        `UPDATE reservations
         SET status = 'RELEASED', release_reason = 'EVAL_RESET', updated_at = now()
         WHERE store_id = $1 AND product_id = $2 AND status = 'RESERVED'`,
        [input.storeId, input.productId],
      );
    } else {
      const ins = await client.query<StockRow>(
        `INSERT INTO stock (store_id, product_id, name, price_cents, currency, on_hand, reserved, sold, version, epoch)
         VALUES ($1, $2, $3, $4, $5, $6, 0, 0, 1, 1)
         RETURNING *`,
        [input.storeId, input.productId, input.name, input.priceCents, input.currency, input.stock],
      );
      row = ins.rows[0]!;
    }
    const counters = countersOf(row);
    const event = makeEvent<InventoryProductSeededData>(
      EVENT_TYPES.PRODUCT_SEEDED,
      {
        store_id: row.store_id,
        product_id: row.product_id,
        product: productOf(row),
        ...counters,
      },
      { producer: 'inventory-service', correlationId: correlation(), causationId: correlation() },
    );
    await enqueueOutbox(client, TOPICS.INVENTORY, stockKey(row.store_id, row.product_id), event);
    return counters;
  });
}

export interface ReserveInput {
  userId: string;
  storeId: string;
  productId: string;
  qty: number;
  ttlSeconds: number;
  idempotencyKey?: string;
  requestHash?: string;
  /**
   * Opt-in nearest-store fulfilment: when the requested store is sold out, try other stores
   * that hold the same product_id and reserve there instead. Default behaviour is unchanged.
   */
  allowNearestStore?: boolean;
}

export interface ReserveResult {
  reservation: ReservationView;
  stock: StockCounters;
  replayed: boolean;
}

export async function reserveStock(pool: Pool, input: ReserveInput): Promise<ReserveResult> {
  return withTransaction(pool, async (client) => {
    if (input.idempotencyKey) {
      await client.query("SELECT pg_advisory_xact_lock(hashtext('reserve-idem'), hashtext($1))", [
        `${input.userId}:${input.idempotencyKey}`,
      ]);
      const prev = await client.query<{ request_hash: string; reservation_id: string }>(
        'SELECT request_hash, reservation_id FROM reserve_idempotency WHERE user_id = $1 AND idempotency_key = $2',
        [input.userId, input.idempotencyKey],
      );
      if (prev.rows[0]) {
        if (prev.rows[0].request_hash !== (input.requestHash ?? '')) {
          throw new AppError(409, 'IDEMPOTENCY_CONFLICT', 'Idempotency-Key was already used with a different request');
        }
        const res = await client.query<ReservationRow & { name: string; price_cents: number; currency: string }>(
          `SELECT r.*, s.name, s.price_cents, s.currency
           FROM reservations r JOIN stock s ON s.store_id = r.store_id AND s.product_id = r.product_id
           WHERE r.id = $1`,
          [prev.rows[0].reservation_id],
        );
        const stockRes = await client.query<StockRow>('SELECT * FROM stock WHERE store_id = $1 AND product_id = $2', [
          res.rows[0]!.store_id,
          res.rows[0]!.product_id,
        ]);
        return {
          reservation: reservationViewOf(res.rows[0]!),
          stock: countersOf(stockRes.rows[0]!),
          replayed: true,
        };
      }
    }

    const updated = await client.query<StockRow>(
      `UPDATE stock
       SET reserved = reserved + $3, version = version + 1, updated_at = now()
       WHERE store_id = $1 AND product_id = $2 AND (on_hand - reserved - sold) >= $3
       RETURNING *`,
      [input.storeId, input.productId, input.qty],
    );
    let stock: StockRow | undefined = updated.rows[0];
    if (!stock) {
      const existing = await client.query<StockRow>(
        'SELECT * FROM stock WHERE store_id = $1 AND product_id = $2',
        [input.storeId, input.productId],
      );
      if (!existing.rows[0]) throw new AppError(404, 'PRODUCT_NOT_FOUND', 'Product not found at this store');
      if (input.allowNearestStore) {
        // Opt-in only: find another store holding the same product with enough available stock.
        const candidates = await client.query<{ store_id: string }>(
          `SELECT store_id FROM stock
           WHERE product_id = $1 AND store_id <> $2 AND (on_hand - reserved - sold) >= $3
           ORDER BY (on_hand - reserved - sold) ASC, store_id ASC
           LIMIT 10`,
          [input.productId, input.storeId, input.qty],
        );
        for (const candidate of candidates.rows) {
          const alt = await client.query<StockRow>(
            `UPDATE stock
             SET reserved = reserved + $3, version = version + 1, updated_at = now()
             WHERE store_id = $1 AND product_id = $2 AND (on_hand - reserved - sold) >= $3
             RETURNING *`,
            [candidate.store_id, input.productId, input.qty],
          );
          if (alt.rows[0]) {
            stock = alt.rows[0];
            break;
          }
        }
      }
      if (!stock) {
        throw new AppError(409, 'SOLD_OUT', 'Not enough stock available', {
          details: {
            available: availableOf(existing.rows[0].on_hand, existing.rows[0].reserved, existing.rows[0].sold),
            nearest_store_tried: input.allowNearestStore === true,
          },
        });
      }
    }
    const reservationId = `res_${crypto.randomUUID()}`;
    const expiresAt = new Date(Date.now() + input.ttlSeconds * 1000);
    const inserted = await client.query<ReservationRow>(
      `INSERT INTO reservations (id, user_id, store_id, product_id, qty, status, expires_at)
       VALUES ($1, $2, $3, $4, $5, 'RESERVED', $6)
       RETURNING *`,
      [reservationId, input.userId, stock.store_id, input.productId, input.qty, expiresAt],
    );
    const reservation = inserted.rows[0]!;
    const counters = countersOf(stock);
    const event = makeEvent<InventoryStockEventData>(
      EVENT_TYPES.STOCK_RESERVED,
      {
        store_id: stock.store_id,
        product_id: stock.product_id,
        product: productOf(stock),
        reservation_id: reservation.id,
        user_id: input.userId,
        qty: input.qty,
        expires_at: expiresAt.toISOString(),
        order_id: null,
        ...counters,
      },
      { producer: 'inventory-service', correlationId: correlation(), causationId: correlation() },
    );
    await enqueueOutbox(client, TOPICS.INVENTORY, stockKey(stock.store_id, stock.product_id), event);
    if (input.idempotencyKey) {
      await client.query(
        `INSERT INTO reserve_idempotency (user_id, idempotency_key, request_hash, reservation_id)
         VALUES ($1, $2, $3, $4)`,
        [input.userId, input.idempotencyKey, input.requestHash ?? '', reservation.id],
      );
    }
    return { reservation: reservationViewOf({ ...reservation, ...productOf(stock) }), stock: counters, replayed: false };
  });
}

export async function getReservation(pool: Pool, reservationId: string): Promise<ReservationView | null> {
  const res = await pool.query<ReservationView>(
    `SELECT r.*, s.name, s.price_cents, s.currency
     FROM reservations r JOIN stock s ON s.store_id = r.store_id AND s.product_id = r.product_id
     WHERE r.id = $1`,
    [reservationId],
  );
  return res.rows[0] ?? null;
}

interface LockedPair {
  stock: StockRow;
  reservation: ReservationRow;
}

async function lockStockAndReservation(client: PoolClient, reservationId: string): Promise<LockedPair | null> {
  const pre = await client.query<ReservationRow>('SELECT * FROM reservations WHERE id = $1', [reservationId]);
  const preRes = pre.rows[0];
  if (!preRes) return null;
  // Lock order is always stock -> reservation everywhere (seed, claim, confirm, release) to avoid deadlocks.
  const stockRes = await client.query<StockRow>(
    'SELECT * FROM stock WHERE store_id = $1 AND product_id = $2 FOR UPDATE',
    [preRes.store_id, preRes.product_id],
  );
  const resRes = await client.query<ReservationRow>('SELECT * FROM reservations WHERE id = $1 FOR UPDATE', [reservationId]);
  return { stock: stockRes.rows[0]!, reservation: resRes.rows[0]! };
}

async function releaseLocked(
  client: PoolClient,
  pair: LockedPair,
  targetStatus: 'RELEASED' | 'EXPIRED',
  reason: string,
): Promise<{ stock: StockRow; reservation: ReservationRow }> {
  const { stock, reservation } = pair;
  const stockUpd = await client.query<StockRow>(
    `UPDATE stock
     SET reserved = reserved - $3, version = version + 1, updated_at = now()
     WHERE store_id = $1 AND product_id = $2
     RETURNING *`,
    [stock.store_id, stock.product_id, reservation.qty],
  );
  const resUpd = await client.query<ReservationRow>(
    `UPDATE reservations
     SET status = $2, release_reason = $3, updated_at = now()
     WHERE id = $1
     RETURNING *`,
    [reservation.id, targetStatus, reason],
  );
  const nextStock = stockUpd.rows[0]!;
  const nextRes = resUpd.rows[0]!;
  const event = makeEvent<InventoryStockEventData>(
    EVENT_TYPES.STOCK_RELEASED,
    {
      store_id: nextStock.store_id,
      product_id: nextStock.product_id,
      product: productOf(nextStock),
      reservation_id: nextRes.id,
      user_id: nextRes.user_id,
      qty: nextRes.qty,
      expires_at: nextRes.expires_at.toISOString(),
      order_id: nextRes.order_id,
      reason,
      reservation_status: targetStatus,
      ...countersOf(nextStock),
    },
    { producer: 'inventory-service', correlationId: correlation(), causationId: correlation() },
  );
  await enqueueOutbox(client, TOPICS.INVENTORY, stockKey(nextStock.store_id, nextStock.product_id), event);
  return { stock: nextStock, reservation: nextRes };
}

export type ClaimOutcome = 'claimed' | 'expired' | 'released' | 'confirmed' | 'not_found' | 'mismatch' | 'already_claimed';

export interface ClaimResult {
  outcome: ClaimOutcome;
  reservation?: ReservationRow;
  stock?: StockCounters;
}

export async function claimReservation(
  pool: Pool,
  input: { reservationId: string; orderId: string; userId: string },
): Promise<ClaimResult> {
  return withTransaction(pool, async (client) => {
    const pair = await lockStockAndReservation(client, input.reservationId);
    if (!pair) return { outcome: 'not_found' };
    let { stock, reservation } = pair;
    if (reservation.user_id !== input.userId) return { outcome: 'mismatch' };
    if (reservation.status === 'CONFIRMED') return { outcome: 'confirmed', reservation, stock: countersOf(stock) };
    if (reservation.status === 'RELEASED' || reservation.status === 'EXPIRED') {
      return { outcome: reservation.status === 'EXPIRED' ? 'expired' : 'released', reservation, stock: countersOf(stock) };
    }
    if (reservation.expires_at.getTime() <= Date.now()) {
      const released = await releaseLocked(client, pair, 'EXPIRED', 'EXPIRED');
      return { outcome: 'expired', reservation: released.reservation, stock: countersOf(released.stock) };
    }
    if (reservation.order_id && reservation.order_id !== input.orderId) {
      return { outcome: 'already_claimed', reservation, stock: countersOf(stock) };
    }
    if (!reservation.order_id) {
      const upd = await client.query<ReservationRow>(
        'UPDATE reservations SET order_id = $2, updated_at = now() WHERE id = $1 RETURNING *',
        [reservation.id, input.orderId],
      );
      reservation = upd.rows[0]!;
    }
    return { outcome: 'claimed', reservation, stock: countersOf(stock) };
  });
}

export type ConfirmOutcome = 'confirmed' | 'already_confirmed' | 'expired' | 'released' | 'not_found' | 'mismatch';

export interface ConfirmResult {
  outcome: ConfirmOutcome;
  reservation?: ReservationRow;
  stock?: StockCounters;
}

export async function confirmReservation(
  pool: Pool,
  input: { reservationId: string; orderId: string },
): Promise<ConfirmResult> {
  return withTransaction(pool, async (client) => {
    const pair = await lockStockAndReservation(client, input.reservationId);
    if (!pair) return { outcome: 'not_found' };
    const { stock, reservation } = pair;

    if (reservation.order_id && reservation.order_id !== input.orderId) return { outcome: 'mismatch' };
    if (reservation.status === 'CONFIRMED') return { outcome: 'already_confirmed', reservation, stock: countersOf(stock) };
    if (reservation.status === 'RELEASED') return { outcome: 'released', reservation, stock: countersOf(stock) };
    if (reservation.status === 'EXPIRED') return { outcome: 'expired', reservation, stock: countersOf(stock) };

    if (reservation.expires_at.getTime() <= Date.now()) {
      const released = await releaseLocked(client, pair, 'EXPIRED', 'EXPIRED');
      return { outcome: 'expired', reservation: released.reservation, stock: countersOf(released.stock) };
    }

    const stockUpd = await client.query<StockRow>(
      `UPDATE stock
       SET reserved = reserved - $3, sold = sold + $3, version = version + 1, updated_at = now()
       WHERE store_id = $1 AND product_id = $2
       RETURNING *`,
      [stock.store_id, stock.product_id, reservation.qty],
    );
    const resUpd = await client.query<ReservationRow>(
      `UPDATE reservations
       SET status = 'CONFIRMED', order_id = COALESCE(order_id, $2), updated_at = now()
       WHERE id = $1
       RETURNING *`,
      [reservation.id, input.orderId],
    );
    const nextStock = stockUpd.rows[0]!;
    const nextRes = resUpd.rows[0]!;
    const event = makeEvent<InventoryStockEventData>(
      EVENT_TYPES.STOCK_CONFIRMED,
      {
        store_id: nextStock.store_id,
        product_id: nextStock.product_id,
        product: productOf(nextStock),
        reservation_id: nextRes.id,
        user_id: nextRes.user_id,
        qty: nextRes.qty,
        expires_at: nextRes.expires_at.toISOString(),
        order_id: nextRes.order_id,
        reservation_status: 'CONFIRMED',
        ...countersOf(nextStock),
      },
      { producer: 'inventory-service', correlationId: correlation(), causationId: correlation() },
    );
    await enqueueOutbox(client, TOPICS.INVENTORY, stockKey(nextStock.store_id, nextStock.product_id), event);
    return { outcome: 'confirmed', reservation: nextRes, stock: countersOf(nextStock) };
  });
}

export type ReleaseOutcome = 'released' | 'already_released' | 'confirmed' | 'not_found' | 'mismatch';

export interface ReleaseResult {
  outcome: ReleaseOutcome;
  reservation?: ReservationRow;
  stock?: StockCounters;
}

export async function releaseReservation(
  pool: Pool,
  input: { reservationId: string; orderId?: string; reason: string },
): Promise<ReleaseResult> {
  return withTransaction(pool, async (client) => {
    const pair = await lockStockAndReservation(client, input.reservationId);
    if (!pair) return { outcome: 'not_found' };
    const { stock, reservation } = pair;
    if (input.orderId && reservation.order_id && reservation.order_id !== input.orderId) {
      return { outcome: 'mismatch' };
    }
    if (reservation.status === 'CONFIRMED') return { outcome: 'confirmed', reservation, stock: countersOf(stock) };
    if (reservation.status === 'RELEASED' || reservation.status === 'EXPIRED') {
      return { outcome: 'already_released', reservation, stock: countersOf(stock) };
    }
    const expiredByTime = reservation.expires_at.getTime() <= Date.now();
    const targetStatus: 'RELEASED' | 'EXPIRED' = input.reason === 'EXPIRED' || expiredByTime ? 'EXPIRED' : 'RELEASED';
    const reason = expiredByTime && input.reason !== 'PAYMENT_FAILED' && input.reason !== 'PAYMENT_TIMEOUT' && input.reason !== 'ORDER_CANCELLED'
      ? 'EXPIRED'
      : input.reason;
    const released = await releaseLocked(client, pair, targetStatus, reason);
    return { outcome: 'released', reservation: released.reservation, stock: countersOf(released.stock) };
  });
}

export async function expireReservations(pool: Pool, limit = 200): Promise<number> {
  const due = await pool.query<{ id: string }>(
    `SELECT id FROM reservations
     WHERE status = 'RESERVED' AND expires_at <= now()
     ORDER BY expires_at ASC
     LIMIT $1`,
    [limit],
  );
  let expired = 0;
  for (const row of due.rows) {
    const result = await releaseReservation(pool, { reservationId: row.id, reason: 'EXPIRED' });
    if (result.outcome === 'released') expired++;
  }
  return expired;
}

export async function getEvalState(
  pool: Pool,
  storeId: string,
  productId: string,
): Promise<Record<string, unknown> | null> {
  const stockRes = await pool.query<StockRow>('SELECT * FROM stock WHERE store_id = $1 AND product_id = $2', [
    storeId,
    productId,
  ]);
  const stock = stockRes.rows[0];
  if (!stock) return null;
  const groups = await pool.query<{ status: string; count: number; qty: number }>(
    `SELECT status, count(*)::int AS count, COALESCE(sum(qty), 0)::int AS qty
     FROM reservations WHERE store_id = $1 AND product_id = $2 GROUP BY status`,
    [storeId, productId],
  );
  const reservations: Record<string, { count: number; qty: number }> = {};
  for (const g of groups.rows) reservations[g.status] = { count: g.count, qty: g.qty };
  return {
    store_id: storeId,
    product_id: productId,
    ...countersOf(stock),
    epoch: Number(stock.epoch),
    reservations,
    updated_at: stock.updated_at.toISOString(),
  };
}

export type { EventEnvelope };
