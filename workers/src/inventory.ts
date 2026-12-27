import { createHash } from 'node:crypto';
import { z } from 'zod';
import type { Engine } from './engine';
import {
  EVENT_TYPES,
  TOPICS,
  availableOf,
  countersOf,
  makeEvent,
  productOf,
  type ReservationRow,
  type StockCounters,
  type StockRow,
} from './events';
import {
  AppError,
  envBool,
  envInt,
  envStr,
  headerString,
  newId,
  nowIso,
  parseIsoMs,
  parseList,
  retryAfterSecondsFromMs,
  signAdmissionToken,
  signUserToken,
  verifyAdmissionToken,
} from './util';

export const ReserveBody = z.object({
  store_id: z.string().min(1).max(128),
  product_id: z.string().min(1).max(128),
  qty: z.number().int().positive().max(1_000_000),
  allow_nearest_store: z.boolean().optional(),
});

export const SetupBody = z.object({
  store_id: z.string().min(1).max(128),
  product_id: z.string().min(1).max(128),
  stock: z.number().int().min(0).max(2_000_000_000),
  users: z.number().int().min(1).max(10_000),
  name: z.string().min(1).max(200).optional(),
  price_cents: z.number().int().min(0).max(100_000_000).optional(),
  currency: z.string().min(3).max(3).optional(),
});

export const EnterBody = z.object({
  store_id: z.string().min(1).max(128),
  product_id: z.string().min(1).max(128),
});

export const ClaimBody = z.object({
  order_id: z.string().min(1).max(128),
  user_id: z.string().min(1).max(128),
});
export const ConfirmBody = z.object({ order_id: z.string().min(1).max(128) });
export const ReleaseBody = z.object({
  order_id: z.string().min(1).max(128).optional(),
  reason: z.string().min(1).max(64).default('RELEASED'),
});

export interface WaitingRoomConfig {
  products: Set<string>;
  batchSize: number;
  leaseMs: number;
  maxQueue: number;
}

export function waitingRoomConfig(env: Engine['env']): WaitingRoomConfig {
  return {
    products: new Set(parseList(envStr(env, 'WAITING_ROOM_PRODUCTS', ''))),
    batchSize: envInt(env, 'WAITING_ROOM_BATCH_SIZE', 100),
    leaseMs: envInt(env, 'WAITING_ROOM_LEASE_MS', 1000),
    maxQueue: envInt(env, 'WAITING_ROOM_MAX_QUEUE', 5000),
  };
}

export function isWaitingRoomRequired(config: WaitingRoomConfig, storeId: string, productId: string): boolean {
  return (
    config.products.has('*') ||
    config.products.has(`${storeId}:${productId}`) ||
    config.products.has(productId)
  );
}

export interface WaitingRoomDecision {
  admitted: boolean;
  full: boolean;
  position: number;
  retryAfterMs: number;
}

export function waitingRoomEnter(
  eng: Engine,
  config: WaitingRoomConfig,
  storeId: string,
  productId: string,
  userId: string,
): WaitingRoomDecision {
  const scope = `${storeId}:${productId}`;
  const now = Date.now();
  const lease = config.leaseMs;
  const batch = config.batchSize;
  const maxQueue = config.maxQueue;
  return eng.txRunner(() => {
    // ZREMRANGEBYSCORE admitted -inf now + drop stale queue seats
    eng.repo.run(
      'UPDATE waiting_room_seats SET admitted_until_ms = NULL, updated_at_ms = ? WHERE scope = ? AND admitted_until_ms IS NOT NULL AND admitted_until_ms <= ?',
      now,
      scope,
      now,
    );
    eng.repo.run(
      'DELETE FROM waiting_room_seats WHERE scope = ? AND admitted_until_ms IS NULL AND queue_score IS NULL',
      scope,
    );
    eng.repo.run(
      'DELETE FROM waiting_room_seats WHERE scope = ? AND admitted_until_ms IS NULL AND queue_score IS NOT NULL AND updated_at_ms < ?',
      scope,
      now - 3_600_000,
    );

    const selfRow = eng.repo.get<{ admitted_until_ms: number | null; queue_score: number | null }>(
      'SELECT admitted_until_ms, queue_score FROM waiting_room_seats WHERE scope = ? AND user_id = ?',
      scope,
      userId,
    );
    if (selfRow?.admitted_until_ms != null && Number(selfRow.admitted_until_ms) > now) {
      return { admitted: true, full: false, position: 0, retryAfterMs: Math.max(0, Number(selfRow.admitted_until_ms) - now) };
    }

    let selfAdmitted = false;
    const admit = (member: string) => {
      eng.repo.run(
        `INSERT INTO waiting_room_seats (scope, user_id, admitted_until_ms, queue_score, updated_at_ms)
         VALUES (?, ?, ?, NULL, ?)
         ON CONFLICT(scope, user_id) DO UPDATE SET admitted_until_ms = excluded.admitted_until_ms,
           queue_score = NULL, updated_at_ms = excluded.updated_at_ms`,
        scope,
        member,
        now + lease,
        now,
      );
    };
    const admittedCount = () =>
      Number(
        eng.repo.get<{ c: number }>(
          'SELECT count(*) AS c FROM waiting_room_seats WHERE scope = ? AND admitted_until_ms IS NOT NULL AND admitted_until_ms > ?',
          scope,
          now,
        )?.c ?? 0,
      );
    const queueCount = () =>
      Number(
        eng.repo.get<{ c: number }>(
          'SELECT count(*) AS c FROM waiting_room_seats WHERE scope = ? AND queue_score IS NOT NULL AND admitted_until_ms IS NULL',
          scope,
        )?.c ?? 0,
      );

    while (admittedCount() < batch && queueCount() > 0) {
      const popped = eng.repo.get<{ user_id: string }>(
        'SELECT user_id FROM waiting_room_seats WHERE scope = ? AND queue_score IS NOT NULL AND admitted_until_ms IS NULL ORDER BY queue_score ASC LIMIT 1',
        scope,
      );
      if (!popped) break;
      admit(popped.user_id);
      if (popped.user_id === userId) selfAdmitted = true;
    }
    if (selfAdmitted) {
      return { admitted: true, full: false, position: 0, retryAfterMs: lease };
    }

    const retryAfterFromAdmitted = (): number => {
      const first = eng.repo.get<{ t: number | null }>(
        'SELECT min(admitted_until_ms) AS t FROM waiting_room_seats WHERE scope = ? AND admitted_until_ms IS NOT NULL AND admitted_until_ms > ?',
        scope,
        now,
      );
      const t = first?.t;
      if (t != null) return Math.max(200, Number(t) - now);
      return lease;
    };

    const qRow = eng.repo.get<{ queue_score: number }>(
      'SELECT queue_score FROM waiting_room_seats WHERE scope = ? AND user_id = ? AND queue_score IS NOT NULL AND admitted_until_ms IS NULL',
      scope,
      userId,
    );
    if (qRow) {
      const pos = Number(
        eng.repo.get<{ c: number }>(
          'SELECT count(*) AS c FROM waiting_room_seats WHERE scope = ? AND queue_score IS NOT NULL AND admitted_until_ms IS NULL AND queue_score <= ?',
          scope,
          qRow.queue_score,
        )?.c ?? 1,
      );
      return { admitted: false, full: false, position: Math.max(1, pos), retryAfterMs: retryAfterFromAdmitted() };
    }

    if (admittedCount() < batch) {
      admit(userId);
      return { admitted: true, full: false, position: 0, retryAfterMs: lease };
    }

    if (queueCount() >= maxQueue) {
      return { admitted: false, full: true, position: 0, retryAfterMs: lease };
    }

    const seqKey = `wr:seq:${scope}`;
    const seqRow = eng.repo.get<{ value: string }>('SELECT value FROM meta WHERE key = ?', seqKey);
    const seq = seqRow ? Number(seqRow.value) + 1 : 1;
    eng.repo.run(
      `INSERT INTO meta (key, value) VALUES (?, ?)
       ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
      seqKey,
      String(seq),
    );
    const score = now * 1_000_000 + seq;
    eng.repo.run(
      `INSERT INTO waiting_room_seats (scope, user_id, admitted_until_ms, queue_score, updated_at_ms)
       VALUES (?, ?, NULL, ?, ?)
       ON CONFLICT(scope, user_id) DO UPDATE SET admitted_until_ms = NULL,
         queue_score = excluded.queue_score, updated_at_ms = excluded.updated_at_ms`,
      scope,
      userId,
      score,
      now,
    );
    const pos = Number(
      eng.repo.get<{ c: number }>(
        'SELECT count(*) AS c FROM waiting_room_seats WHERE scope = ? AND queue_score IS NOT NULL AND admitted_until_ms IS NULL AND queue_score <= ?',
        scope,
        score,
      )?.c ?? 1,
    );
    return { admitted: false, full: false, position: Math.max(1, pos), retryAfterMs: retryAfterFromAdmitted() };
  });
}

export interface SeedInput {
  storeId: string;
  productId: string;
  stock: number;
  name: string;
  priceCents: number;
  currency: string;
}

export function seedStock(eng: Engine, input: SeedInput, correlationId: string): StockCounters {
  return eng.txRunner(() => {
    const now = nowIso();
    const existing = eng.repo.get<StockRow>(
      'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
      input.storeId,
      input.productId,
    );
    let row: StockRow;
    if (existing) {
      const nextVersion = Number(existing.version) + 1;
      const nextEpoch = Number(existing.epoch) + 1;
      eng.repo.run(
        `UPDATE stock SET name = ?, price_cents = ?, currency = ?, on_hand = ?, reserved = 0, sold = 0,
           version = ?, epoch = ?, updated_at = ? WHERE store_id = ? AND product_id = ?`,
        input.name,
        input.priceCents,
        input.currency,
        input.stock,
        nextVersion,
        nextEpoch,
        now,
        input.storeId,
        input.productId,
      );
      eng.repo.run(
        "UPDATE reservations SET status = 'RELEASED', release_reason = 'EVAL_RESET', updated_at = ? WHERE store_id = ? AND product_id = ? AND status = 'RESERVED'",
        now,
        input.storeId,
        input.productId,
      );
      row = eng.repo.get<StockRow>(
        'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
        input.storeId,
        input.productId,
      )!;
    } else {
      eng.repo.run(
        `INSERT INTO stock (store_id, product_id, name, price_cents, currency, on_hand, reserved, sold, version, epoch, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, 0, 0, 1, 1, ?)`,
        input.storeId,
        input.productId,
        input.name,
        input.priceCents,
        input.currency,
        input.stock,
        now,
      );
      row = eng.repo.get<StockRow>(
        'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
        input.storeId,
        input.productId,
      )!;
    }
    const counters = countersOf(row);
    const event = makeEvent(
      EVENT_TYPES.PRODUCT_SEEDED,
      {
        store_id: row.store_id,
        product_id: row.product_id,
        product: productOf(row),
        ...counters,
      },
      { producer: 'inventory-service', correlationId, causationId: correlationId },
    );
    eng.enqueueOutbox(TOPICS.INVENTORY, `${row.store_id}:${row.product_id}`, event);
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
  allowNearestStore?: boolean;
}

export interface ReservationView extends ReservationRow {
  name: string;
  price_cents: number;
  currency: string;
}

export function reserveStock(
  eng: Engine,
  input: ReserveInput,
  correlationId: string,
): { reservation: ReservationView; stock: StockCounters; replayed: boolean } {
  return eng.txRunner(() => {
    if (input.idempotencyKey) {
      const prev = eng.repo.get<{ request_hash: string; reservation_id: string }>(
        'SELECT request_hash, reservation_id FROM reserve_idempotency WHERE user_id = ? AND idempotency_key = ?',
        input.userId,
        input.idempotencyKey,
      );
      if (prev) {
        if (prev.request_hash !== (input.requestHash ?? '')) {
          throw new AppError(409, 'IDEMPOTENCY_CONFLICT', 'Idempotency-Key was already used with a different request');
        }
        const res = eng.repo.get<ReservationRow & { name: string; price_cents: number; currency: string }>(
          `SELECT r.*, s.name, s.price_cents, s.currency
           FROM reservations r JOIN stock s ON s.store_id = r.store_id AND s.product_id = r.product_id
           WHERE r.id = ?`,
          prev.reservation_id,
        )!;
        const stock = eng.repo.get<StockRow>(
          'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
          res.store_id,
          res.product_id,
        )!;
        return { reservation: reservationViewOf(res), stock: countersOf(stock), replayed: true };
      }
    }

    let stock = eng.repo.get<StockRow>(
      'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
      input.storeId,
      input.productId,
    );
    if (!stock) throw new AppError(404, 'PRODUCT_NOT_FOUND', 'Product not found at this store');

    let selected: StockRow | null = null;
    if (availableOf(stock.on_hand, stock.reserved, stock.sold) >= input.qty) {
      const now = nowIso();
      eng.repo.run(
        'UPDATE stock SET reserved = reserved + ?, version = version + 1, updated_at = ? WHERE store_id = ? AND product_id = ?',
        input.qty,
        now,
        stock.store_id,
        stock.product_id,
      );
      selected = eng.repo.get<StockRow>(
        'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
        stock.store_id,
        stock.product_id,
      )!;
    } else if (input.allowNearestStore) {
      const candidates = eng.repo.all<{ store_id: string }>(
        `SELECT store_id FROM stock
         WHERE product_id = ? AND store_id <> ? AND (on_hand - reserved - sold) >= ?
         ORDER BY (on_hand - reserved - sold) ASC, store_id ASC
         LIMIT 10`,
        input.productId,
        input.storeId,
        input.qty,
      );
      for (const candidate of candidates) {
        const alt = eng.repo.get<StockRow>(
          'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
          candidate.store_id,
          input.productId,
        );
        if (!alt || availableOf(alt.on_hand, alt.reserved, alt.sold) < input.qty) continue;
        const now = nowIso();
        eng.repo.run(
          'UPDATE stock SET reserved = reserved + ?, version = version + 1, updated_at = ? WHERE store_id = ? AND product_id = ?',
          input.qty,
          now,
          candidate.store_id,
          input.productId,
        );
        selected = eng.repo.get<StockRow>(
          'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
          candidate.store_id,
          input.productId,
        )!;
        break;
      }
    }
    if (!selected) {
      throw new AppError(409, 'SOLD_OUT', 'Not enough stock available', {
        details: {
          available: availableOf(stock.on_hand, stock.reserved, stock.sold),
          nearest_store_tried: input.allowNearestStore === true,
        },
      });
    }
    const reservationId = newId('res');
    const expiresAt = nowIso(Date.now() + input.ttlSeconds * 1000);
    const createdAt = nowIso();
    eng.repo.run(
      `INSERT INTO reservations (id, user_id, store_id, product_id, qty, status, order_id, expires_at, created_at, updated_at, release_reason)
       VALUES (?, ?, ?, ?, ?, 'RESERVED', NULL, ?, ?, ?, NULL)`,
      reservationId,
      input.userId,
      selected.store_id,
      input.productId,
      input.qty,
      expiresAt,
      createdAt,
      createdAt,
    );
    const reservationRow = eng.repo.get<ReservationRow>('SELECT * FROM reservations WHERE id = ?', reservationId)!;
    const counters = countersOf(selected);
    const event = makeEvent(
      EVENT_TYPES.STOCK_RESERVED,
      {
        store_id: selected.store_id,
        product_id: selected.product_id,
        product: productOf(selected),
        reservation_id: reservationRow.id,
        user_id: input.userId,
        qty: input.qty,
        expires_at: expiresAt,
        order_id: null,
        ...counters,
      },
      { producer: 'inventory-service', correlationId, causationId: correlationId },
    );
    eng.enqueueOutbox(TOPICS.INVENTORY, `${selected.store_id}:${selected.product_id}`, event);
    if (input.idempotencyKey) {
      eng.repo.run(
        'INSERT INTO reserve_idempotency (user_id, idempotency_key, request_hash, reservation_id) VALUES (?, ?, ?, ?)',
        input.userId,
        input.idempotencyKey,
        input.requestHash ?? '',
        reservationId,
      );
    }
    return {
      reservation: reservationViewOf({ ...reservationRow, ...productOf(selected) }),
      stock: counters,
      replayed: false,
    };
  });
}

function reservationViewOf(row: ReservationRow & { name?: string; price_cents?: number; currency?: string }): ReservationView {
  return {
    ...row,
    name: row.name ?? '',
    price_cents: Number(row.price_cents ?? 0),
    currency: row.currency ?? 'INR',
  };
}

export function getReservationView(
  eng: Engine,
  reservationId: string,
): (ReservationView & { expired: boolean }) | null {
  const row = eng.repo.get<ReservationRow & { name: string; price_cents: number; currency: string }>(
    `SELECT r.*, s.name, s.price_cents, s.currency
     FROM reservations r JOIN stock s ON s.store_id = r.store_id AND s.product_id = r.product_id
     WHERE r.id = ?`,
    reservationId,
  );
  if (!row) return null;
  return {
    ...reservationViewOf(row),
    expired: row.status === 'RESERVED' && parseIsoMs(row.expires_at) <= Date.now(),
  };
}

export function reservationInfoForCheckout(
  eng: Engine,
  reservationId: string,
): ReservationView & { expired: boolean } {
  const found = getReservationView(eng, reservationId);
  if (!found) throw new AppError(404, 'RESERVATION_NOT_FOUND', 'Reservation not found');
  return found;
}

function releaseLocked(
  eng: Engine,
  stock: StockRow,
  reservation: ReservationRow,
  targetStatus: 'RELEASED' | 'EXPIRED',
  reason: string,
  correlationId: string,
): { stock: StockRow; reservation: ReservationRow } {
  const now = nowIso();
  eng.repo.run(
    'UPDATE stock SET reserved = reserved - ?, version = version + 1, updated_at = ? WHERE store_id = ? AND product_id = ?',
    reservation.qty,
    now,
    stock.store_id,
    stock.product_id,
  );
  eng.repo.run(
    'UPDATE reservations SET status = ?, release_reason = ?, updated_at = ? WHERE id = ?',
    targetStatus,
    reason,
    now,
    reservation.id,
  );
  const nextStock = eng.repo.get<StockRow>(
    'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
    stock.store_id,
    stock.product_id,
  )!;
  const nextRes = eng.repo.get<ReservationRow>('SELECT * FROM reservations WHERE id = ?', reservation.id)!;
  const event = makeEvent(
    EVENT_TYPES.STOCK_RELEASED,
    {
      store_id: nextStock.store_id,
      product_id: nextStock.product_id,
      product: productOf(nextStock),
      reservation_id: nextRes.id,
      user_id: nextRes.user_id,
      qty: nextRes.qty,
      expires_at: nextRes.expires_at,
      order_id: nextRes.order_id ?? null,
      reason,
      reservation_status: targetStatus,
      ...countersOf(nextStock),
    },
    { producer: 'inventory-service', correlationId, causationId: correlationId },
  );
  eng.enqueueOutbox(TOPICS.INVENTORY, `${nextStock.store_id}:${nextStock.product_id}`, event);
  return { stock: nextStock, reservation: nextRes };
}

export type ClaimOutcome = 'claimed' | 'expired' | 'released' | 'confirmed' | 'not_found' | 'mismatch' | 'already_claimed';

export function claimReservation(
  eng: Engine,
  input: { reservationId: string; orderId: string; userId: string },
  correlationId: string,
): { outcome: ClaimOutcome; reservation?: ReservationRow; stock?: StockCounters } {
  return eng.txRunner(() => {
    const reservation = eng.repo.get<ReservationRow>('SELECT * FROM reservations WHERE id = ?', input.reservationId);
    if (!reservation) return { outcome: 'not_found' as const };
    const stock = eng.repo.get<StockRow>(
      'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
      reservation.store_id,
      reservation.product_id,
    )!;
    if (reservation.user_id !== input.userId) return { outcome: 'mismatch' as const };
    if (reservation.status === 'CONFIRMED') return { outcome: 'confirmed' as const, reservation, stock: countersOf(stock) };
    if (reservation.status === 'RELEASED' || reservation.status === 'EXPIRED') {
      return {
        outcome: reservation.status === 'EXPIRED' ? ('expired' as const) : ('released' as const),
        reservation,
        stock: countersOf(stock),
      };
    }
    if (parseIsoMs(reservation.expires_at) <= Date.now()) {
      const released = releaseLocked(eng, stock, reservation, 'EXPIRED', 'EXPIRED', correlationId);
      return { outcome: 'expired' as const, reservation: released.reservation, stock: countersOf(released.stock) };
    }
    if (reservation.order_id && reservation.order_id !== input.orderId) {
      return { outcome: 'already_claimed' as const, reservation, stock: countersOf(stock) };
    }
    let next = reservation;
    if (!reservation.order_id) {
      eng.repo.run(
        'UPDATE reservations SET order_id = ?, updated_at = ? WHERE id = ?',
        input.orderId,
        nowIso(),
        reservation.id,
      );
      next = eng.repo.get<ReservationRow>('SELECT * FROM reservations WHERE id = ?', reservation.id)!;
    }
    return { outcome: 'claimed' as const, reservation: next, stock: countersOf(stock) };
  });
}

export type ConfirmOutcome = 'confirmed' | 'already_confirmed' | 'expired' | 'released' | 'not_found' | 'mismatch';

export function confirmReservation(
  eng: Engine,
  input: { reservationId: string; orderId: string },
  correlationId: string,
): { outcome: ConfirmOutcome; reservation?: ReservationRow; stock?: StockCounters } {
  return eng.txRunner(() => {
    const reservation = eng.repo.get<ReservationRow>('SELECT * FROM reservations WHERE id = ?', input.reservationId);
    if (!reservation) return { outcome: 'not_found' as const };
    const stock = eng.repo.get<StockRow>(
      'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
      reservation.store_id,
      reservation.product_id,
    )!;
    if (reservation.order_id && reservation.order_id !== input.orderId) return { outcome: 'mismatch' as const };
    if (reservation.status === 'CONFIRMED') {
      return { outcome: 'already_confirmed' as const, reservation, stock: countersOf(stock) };
    }
    if (reservation.status === 'RELEASED') return { outcome: 'released' as const, reservation, stock: countersOf(stock) };
    if (reservation.status === 'EXPIRED') return { outcome: 'expired' as const, reservation, stock: countersOf(stock) };
    if (parseIsoMs(reservation.expires_at) <= Date.now()) {
      const released = releaseLocked(eng, stock, reservation, 'EXPIRED', 'EXPIRED', correlationId);
      return { outcome: 'expired' as const, reservation: released.reservation, stock: countersOf(released.stock) };
    }
    const now = nowIso();
    eng.repo.run(
      'UPDATE stock SET reserved = reserved - ?, sold = sold + ?, version = version + 1, updated_at = ? WHERE store_id = ? AND product_id = ?',
      reservation.qty,
      reservation.qty,
      now,
      stock.store_id,
      stock.product_id,
    );
    eng.repo.run(
      "UPDATE reservations SET status = 'CONFIRMED', order_id = COALESCE(order_id, ?), updated_at = ? WHERE id = ?",
      input.orderId,
      now,
      reservation.id,
    );
    const nextStock = eng.repo.get<StockRow>(
      'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
      stock.store_id,
      stock.product_id,
    )!;
    const nextRes = eng.repo.get<ReservationRow>('SELECT * FROM reservations WHERE id = ?', reservation.id)!;
    const event = makeEvent(
      EVENT_TYPES.STOCK_CONFIRMED,
      {
        store_id: nextStock.store_id,
        product_id: nextStock.product_id,
        product: productOf(nextStock),
        reservation_id: nextRes.id,
        user_id: nextRes.user_id,
        qty: nextRes.qty,
        expires_at: nextRes.expires_at,
        order_id: nextRes.order_id ?? null,
        reservation_status: 'CONFIRMED',
        ...countersOf(nextStock),
      },
      { producer: 'inventory-service', correlationId, causationId: correlationId },
    );
    eng.enqueueOutbox(TOPICS.INVENTORY, `${nextStock.store_id}:${nextStock.product_id}`, event);
    return { outcome: 'confirmed' as const, reservation: nextRes, stock: countersOf(nextStock) };
  });
}

export type ReleaseOutcome = 'released' | 'already_released' | 'confirmed' | 'not_found' | 'mismatch';

export function releaseReservation(
  eng: Engine,
  input: { reservationId: string; orderId?: string; reason: string },
  correlationId: string,
): { outcome: ReleaseOutcome; reservation?: ReservationRow; stock?: StockCounters } {
  return eng.txRunner(() => {
    const reservation = eng.repo.get<ReservationRow>('SELECT * FROM reservations WHERE id = ?', input.reservationId);
    if (!reservation) return { outcome: 'not_found' as const };
    const stock = eng.repo.get<StockRow>(
      'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
      reservation.store_id,
      reservation.product_id,
    )!;
    if (input.orderId && reservation.order_id && reservation.order_id !== input.orderId) {
      return { outcome: 'mismatch' as const };
    }
    if (reservation.status === 'CONFIRMED') {
      return { outcome: 'confirmed' as const, reservation, stock: countersOf(stock) };
    }
    if (reservation.status === 'RELEASED' || reservation.status === 'EXPIRED') {
      return { outcome: 'already_released' as const, reservation, stock: countersOf(stock) };
    }
    const expiredByTime = parseIsoMs(reservation.expires_at) <= Date.now();
    const targetStatus: 'RELEASED' | 'EXPIRED' = input.reason === 'EXPIRED' || expiredByTime ? 'EXPIRED' : 'RELEASED';
    const reason =
      expiredByTime &&
      input.reason !== 'PAYMENT_FAILED' &&
      input.reason !== 'PAYMENT_TIMEOUT' &&
      input.reason !== 'ORDER_CANCELLED'
        ? 'EXPIRED'
        : input.reason;
    const released = releaseLocked(eng, stock, reservation, targetStatus, reason, correlationId);
    return { outcome: 'released' as const, reservation: released.reservation, stock: countersOf(released.stock) };
  });
}

export function expireDueReservations(eng: Engine, correlationId: string): number {
  const now = nowIso();
  const due = eng.repo.all<{ id: string }>(
    "SELECT id FROM reservations WHERE status = 'RESERVED' AND expires_at <= ? ORDER BY expires_at ASC LIMIT 200",
    now,
  );
  let expired = 0;
  for (const row of due) {
    const result = releaseReservation(eng, { reservationId: row.id, reason: 'EXPIRED' }, correlationId);
    if (result.outcome === 'released') {
      expired++;
      eng.inc('reservation_transitions_total', 'inventory', { service: 'inventory', status: 'EXPIRED', reason: 'TTL' }, 1);
    }
  }
  if (expired > 0) {
    eng.log('inventory', 'info', 'expired due reservations', {
      correlation_id: correlationId,
      fields: { expired },
    });
  }
  return expired;
}

export function getEvalState(eng: Engine, storeId: string, productId: string): Record<string, unknown> | null {
  const stock = eng.repo.get<StockRow>(
    'SELECT * FROM stock WHERE store_id = ? AND product_id = ?',
    storeId,
    productId,
  );
  if (!stock) return null;
  const groups = eng.repo.all<{ status: string; count: number; qty: number }>(
    'SELECT status, count(*) AS count, COALESCE(sum(qty), 0) AS qty FROM reservations WHERE store_id = ? AND product_id = ? GROUP BY status',
    storeId,
    productId,
  );
  const reservations: Record<string, { count: number; qty: number }> = {};
  for (const g of groups) reservations[g.status] = { count: Number(g.count), qty: Number(g.qty) };
  return {
    store_id: storeId,
    product_id: productId,
    ...countersOf(stock),
    epoch: Number(stock.epoch),
    reservations,
    updated_at: stock.updated_at,
  };
}

export function bodyHash(input: {
  store_id: string;
  product_id: string;
  qty: number;
  allow_nearest_store?: boolean;
}): string {
  return createHash('sha256')
    .update(
      JSON.stringify({
        store_id: input.store_id,
        product_id: input.product_id,
        qty: input.qty,
        allow_nearest_store: input.allow_nearest_store === true,
      }),
    )
    .digest('hex');
}

// ---- Route handlers ----

export async function handleEvalSetup(
  eng: Engine,
  request: Request,
  correlationId: string,
): Promise<{ status: number; body: unknown }> {
  if (!envBool(eng.env, 'EVAL_MODE', false)) throw new AppError(404, 'NOT_FOUND', 'Not found');
  const body = SetupBody.parse(await parseJson(request));
  const counters = eng.tx(() =>
    seedStock(
      eng,
      {
        storeId: body.store_id,
        productId: body.product_id,
        stock: body.stock,
        name: body.name ?? `Flash Product ${body.product_id}`,
        priceCents: body.price_cents ?? 49_900,
        currency: body.currency ?? 'INR',
      },
      correlationId,
    ),
  );
  const jwtSecret = envStr(eng.env, 'JWT_SECRET', 'dev-jwt-secret-change-me');
  const jwtTtl = envInt(eng.env, 'JWT_TTL_SECONDS', 86_400);
  const users = Array.from({ length: body.users }, () => {
    const id = newId('usr');
    return { id, token: signUserToken(id, jwtSecret, jwtTtl) };
  });
  const versionRow = eng.repo.get<{ version: number }>(
    'SELECT version FROM store_catalog_version WHERE store_id = ?',
    body.store_id,
  );
  const catProduct = eng.repo.get<{ stock: number; stock_version: number }>(
    'SELECT stock, stock_version FROM catalog_products WHERE store_id = ? AND product_id = ?',
    body.store_id,
    body.product_id,
  );
  const catalogSynced =
    Boolean(versionRow && catProduct) &&
    Number(catProduct!.stock_version) >= counters.stock_version &&
    Number(catProduct!.stock) === counters.available;
  eng.log('inventory', 'info', 'eval setup seeded stock', {
    correlation_id: correlationId,
    fields: {
      store_id: body.store_id,
      product_id: body.product_id,
      stock_version: counters.stock_version,
      catalog_synced: catalogSynced,
    },
  });
  return {
    status: 201,
    body: {
      users,
      store_id: body.store_id,
      product_id: body.product_id,
      stock: counters.available,
      stock_version: counters.stock_version,
      catalog_synced: catalogSynced,
    },
  };
}

export async function handleEvalState(eng: Engine, url: URL): Promise<{ status: number; body: unknown }> {
  if (!envBool(eng.env, 'EVAL_MODE', false)) throw new AppError(404, 'NOT_FOUND', 'Not found');
  const query = z
    .object({ store_id: z.string().min(1), product_id: z.string().min(1) })
    .parse({
      store_id: url.searchParams.get('store_id') ?? undefined,
      product_id: url.searchParams.get('product_id') ?? undefined,
    });
  const state = getEvalState(eng, query.store_id, query.product_id);
  if (!state) throw new AppError(404, 'PRODUCT_NOT_FOUND', 'Product not seeded at this store');
  return { status: 200, body: state };
}

export async function handleWaitingRoomEnter(
  eng: Engine,
  request: Request,
  userId: string,
): Promise<{ status: number; body: unknown }> {
  const body = EnterBody.parse(await parseJson(request));
  const config = waitingRoomConfig(eng.env);
  const admissionTtl = envInt(eng.env, 'ADMISSION_TOKEN_TTL_SECONDS', 60);
  const admissionSecret = envStr(eng.env, 'ADMISSION_SECRET', `${envStr(eng.env, 'JWT_SECRET', 'dev-jwt-secret-change-me')}:admission`);
  if (!isWaitingRoomRequired(config, body.store_id, body.product_id)) {
    eng.inc('waiting_room_requests_total', 'inventory', { service: 'inventory', result: 'not_required' }, 1);
    return { status: 200, body: { admitted: true, admission_token: null, position: 0, retry_after_seconds: 0 } };
  }
  const decision = waitingRoomEnter(eng, config, body.store_id, body.product_id, userId);
  if (decision.full) {
    eng.inc('waiting_room_requests_total', 'inventory', { service: 'inventory', result: 'full' }, 1);
    eng.inc('rate_limited_total', 'inventory', { service: 'inventory', reason: 'waiting_room_full' }, 1);
    throw new AppError(429, 'LOAD_SHED', 'Waiting room is full; retry later', {
      retryAfterSeconds: retryAfterSecondsFromMs(decision.retryAfterMs),
    });
  }
  if (!decision.admitted) {
    eng.inc('waiting_room_requests_total', 'inventory', { service: 'inventory', result: 'queued' }, 1);
    return {
      status: 200,
      body: {
        admitted: false,
        admission_token: null,
        position: decision.position,
        retry_after_seconds: retryAfterSecondsFromMs(decision.retryAfterMs),
      },
    };
  }
  const admissionToken = signAdmissionToken(
    { sub: userId, store_id: body.store_id, product_id: body.product_id },
    admissionSecret,
    admissionTtl,
  );
  eng.inc('waiting_room_requests_total', 'inventory', { service: 'inventory', result: 'admitted' }, 1);
  return {
    status: 200,
    body: {
      admitted: true,
      admission_token: admissionToken,
      position: 0,
      retry_after_seconds: 0,
      expires_in_seconds: admissionTtl,
    },
  };
}

export async function handleReserve(
  eng: Engine,
  request: Request,
  userId: string,
  correlationId: string,
): Promise<{ status: number; body: unknown }> {
  const body = ReserveBody.parse(await parseJson(request));
  const idempotencyKey = headerString(request.headers, 'idempotency-key');
  const config = waitingRoomConfig(eng.env);
  if (isWaitingRoomRequired(config, body.store_id, body.product_id)) {
    const token = headerString(request.headers, 'x-admission-token');
    try {
      if (!token) throw new Error('missing admission token');
      const admissionSecret = envStr(
        eng.env,
        'ADMISSION_SECRET',
        `${envStr(eng.env, 'JWT_SECRET', 'dev-jwt-secret-change-me')}:admission`,
      );
      const payload = verifyAdmissionToken(token, admissionSecret);
      if (payload.sub !== userId || payload.store_id !== body.store_id || payload.product_id !== body.product_id) {
        throw new Error('admission token does not match request');
      }
    } catch {
      eng.inc('waiting_room_requests_total', 'inventory', { service: 'inventory', result: 'rejected' }, 1);
      eng.inc('rate_limited_total', 'inventory', { service: 'inventory', reason: 'waiting_room' }, 1);
      throw new AppError(429, 'WAITING_ROOM_REQUIRED', 'Join the waiting room and retry with X-Admission-Token', {
        retryAfterSeconds: 1,
      });
    }
  }

  eng.enforceRateLimit(
    'inventory',
    `rl:inventory:user:${userId}`,
    envInt(eng.env, 'RESERVE_USER_CAPACITY', 50),
    envInt(eng.env, 'RESERVE_USER_REFILL_PER_SEC', 10),
    'user',
  );
  eng.enforceRateLimit(
    'inventory',
    'rl:inventory:global:reserve',
    envInt(eng.env, 'RESERVE_GLOBAL_CAPACITY', 5000),
    envInt(eng.env, 'RESERVE_GLOBAL_REFILL_PER_SEC', 3000),
    'global',
  );

  let result;
  try {
    result = eng.tx(() =>
      reserveStock(
        eng,
        {
          userId,
          storeId: body.store_id,
          productId: body.product_id,
          qty: body.qty,
          ttlSeconds: envInt(eng.env, 'RESERVATION_TTL_SECONDS', 30),
          idempotencyKey,
          requestHash: bodyHash(body),
          allowNearestStore: body.allow_nearest_store === true,
        },
        correlationId,
      ),
    );
  } catch (err) {
    if (err instanceof AppError && err.code === 'SOLD_OUT') {
      eng.inc('reservations_rejected_total', 'inventory', { service: 'inventory', reason: 'sold_out' }, 1);
    }
    throw err;
  }
  if (!result.replayed) {
    eng.inc('reservations_created_total', 'inventory', { service: 'inventory' }, 1);
  }
  return {
    status: result.replayed ? 200 : 201,
    body: {
      reservation_id: result.reservation.id,
      reservation_status: result.reservation.status,
      store_id: result.reservation.store_id,
      product_id: result.reservation.product_id,
      qty: result.reservation.qty,
      expires_at: result.reservation.expires_at,
      stock: result.stock,
      requested_store_id: body.store_id,
      fulfilled_by_store_id: result.reservation.store_id,
      fulfilled_from_other_store: result.reservation.store_id !== body.store_id,
    },
  };
}

export function handleReservationGet(eng: Engine, id: string): { status: number; body: unknown } {
  const reservation = getReservationView(eng, id);
  if (!reservation) throw new AppError(404, 'RESERVATION_NOT_FOUND', 'Reservation not found');
  return { status: 200, body: reservation };
}

export async function handleReservationClaim(
  eng: Engine,
  id: string,
  request: Request,
  correlationId: string,
): Promise<{ status: number; body: unknown }> {
  const body = ClaimBody.parse(await parseJson(request));
  const result = eng.tx(() =>
    claimReservation(eng, { reservationId: id, orderId: body.order_id, userId: body.user_id }, correlationId),
  );
  return { status: 200, body: result };
}

export async function handleReservationConfirm(
  eng: Engine,
  id: string,
  request: Request,
  correlationId: string,
): Promise<{ status: number; body: unknown }> {
  const body = ConfirmBody.parse(await parseJson(request));
  const result = eng.tx(() => confirmReservation(eng, { reservationId: id, orderId: body.order_id }, correlationId));
  if (result.outcome === 'confirmed' || result.outcome === 'already_confirmed') {
    eng.inc('reservation_transitions_total', 'inventory', { service: 'inventory', status: 'CONFIRMED', reason: 'CHECKOUT' }, 1);
  } else if (result.outcome === 'expired') {
    eng.inc('reservation_transitions_total', 'inventory', { service: 'inventory', status: 'EXPIRED', reason: 'EXPIRED' }, 1);
  }
  return { status: 200, body: result };
}

export async function handleReservationRelease(
  eng: Engine,
  id: string,
  request: Request,
  correlationId: string,
): Promise<{ status: number; body: unknown }> {
  const body = ReleaseBody.parse(await parseJson(request, true));
  const result = eng.tx(() =>
    releaseReservation(eng, { reservationId: id, orderId: body.order_id, reason: body.reason }, correlationId),
  );
  if (result.outcome === 'released') {
    eng.inc(
      'reservation_transitions_total',
      'inventory',
      { service: 'inventory', status: result.reservation?.status ?? 'RELEASED', reason: body.reason },
      1,
    );
  }
  return { status: 200, body: result };
}

export async function parseJson(request: Request, allowEmpty = false): Promise<unknown> {
  const text = await request.text();
  if (!text.trim()) {
    if (allowEmpty) return {};
    throw new AppError(400, 'VALIDATION_ERROR', 'Malformed request body');
  }
  try {
    return JSON.parse(text);
  } catch {
    throw new AppError(400, 'VALIDATION_ERROR', 'Malformed request body');
  }
}
