import { createHash } from 'node:crypto';
import {
  AppError,
  DependencyError,
  EVENT_TYPES,
  TOPICS,
  domain,
  enqueueOutbox,
  getCorrelationId,
  makeEvent,
  withSessionAdvisoryLock,
  type OrderEventData,
} from '@blinkut/shared';
import type { Pool, PoolClient } from 'pg';
import type { SagaDeps } from './clients';

export type OrderStatus =
  | 'CREATED'
  | 'PAYMENT_PENDING'
  | 'CONFIRMED'
  | 'PAYMENT_FAILED'
  | 'CANCELLED'
  | 'REFUND_PENDING'
  | 'REFUNDED';

export type PaymentStatus = 'NONE' | 'PENDING' | 'SUCCEEDED' | 'FAILED';

export interface OrderRow {
  id: string;
  user_id: string;
  reservation_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  amount_cents: number;
  currency: string;
  status: OrderStatus;
  failure_code: string | null;
  payment_id: string | null;
  payment_status: PaymentStatus;
  refund_id: string | null;
  refund_reason: string | null;
  cancel_reason: string | null;
  idempotency_key: string;
  request_hash: string;
  version: string | number;
  payment_deadline: Date;
  created_at: Date;
  updated_at: Date;
  confirmed_at: Date | null;
}

const SERVICE = 'checkout';
const SAGA_LOCK_NAMESPACE = 'order-saga';

function correlation(): string {
  return getCorrelationId() ?? 'internal';
}

export function requestHashFor(reservationId: string): string {
  return createHash('sha256').update(`checkout:${reservationId}`).digest('hex');
}

export function orderView(row: OrderRow): Record<string, unknown> {
  return {
    id: row.id,
    status: row.status,
    user_id: row.user_id,
    reservation_id: row.reservation_id,
    store_id: row.store_id,
    product_id: row.product_id,
    qty: row.qty,
    amount_cents: row.amount_cents,
    currency: row.currency,
    failure_code: row.failure_code,
    refund_id: row.refund_id,
    refund_reason: row.refund_reason,
    cancel_reason: row.cancel_reason,
    payment: {
      payment_id: row.payment_id,
      status: row.payment_status,
    },
    payment_deadline: row.payment_deadline.toISOString(),
    created_at: row.created_at.toISOString(),
    updated_at: row.updated_at.toISOString(),
    confirmed_at: row.confirmed_at ? row.confirmed_at.toISOString() : null,
    version: Number(row.version),
  };
}

async function loadOrder(client: PoolClient | Pool, orderId: string): Promise<OrderRow | null> {
  const res = await client.query<OrderRow>('SELECT * FROM orders WHERE id = $1', [orderId]);
  return res.rows[0] ?? null;
}

export async function getOrderTrace(pool: Pool, orderId: string): Promise<Record<string, unknown>> {
  const order = await loadOrder(pool, orderId);
  if (!order) throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  const events = await pool.query<{
    event_type: string;
    created_at: Date;
    payload: { id?: string; data?: Record<string, unknown> };
  }>(
    `SELECT payload->>'type' AS event_type, created_at, payload
     FROM outbox WHERE payload->'data'->>'order_id' = $1 ORDER BY id ASC`,
    [orderId],
  );
  const webhooks = await pool.query<{ event_id: string; type: string; processing_result: string | null; received_at: Date }>(
    `SELECT event_id, type, processing_result, received_at
     FROM payment_webhook_events WHERE order_id = $1 ORDER BY received_at ASC`,
    [orderId],
  );
  return {
    ...orderView(order),
    timeline: events.rows.map((e) => ({
      type: e.event_type,
      event_id: e.payload.id ?? null,
      at: e.created_at.toISOString(),
      order_status: e.payload.data?.order_status ?? null,
      reason: e.payload.data?.reason ?? null,
    })),
    webhooks: webhooks.rows.map((w) => ({
      event_id: w.event_id,
      type: w.type,
      processing_result: w.processing_result,
      received_at: w.received_at.toISOString(),
    })),
  };
}

export async function getOrderForUser(pool: Pool, orderId: string, userId: string): Promise<Record<string, unknown>> {
  const order = await loadOrder(pool, orderId);
  if (!order) throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  if (order.user_id !== userId) throw new AppError(403, 'FORBIDDEN', 'You do not have access to this order');
  return getOrderTrace(pool, orderId);
}

async function emitOrderEvent(
  client: PoolClient,
  order: OrderRow,
  type: string,
  orderStatus: OrderEventData['order_status'],
  extra: { reason?: string; refundId?: string | null } = {},
): Promise<void> {
  const data: OrderEventData = {
    order_id: order.id,
    user_id: order.user_id,
    store_id: order.store_id,
    product_id: order.product_id,
    qty: order.qty,
    amount_cents: order.amount_cents,
    currency: order.currency,
    reservation_id: order.reservation_id,
    payment_id: order.payment_id,
    order_version: Number(order.version),
    order_status: orderStatus,
    ...(extra.reason ? { reason: extra.reason } : {}),
    ...(extra.refundId !== undefined ? { refund_id: extra.refundId } : {}),
  };
  const event = makeEvent<OrderEventData>(type, data, {
    producer: 'checkout-service',
    correlationId: correlation(),
    causationId: correlation(),
  });
  await enqueueOutbox(client, TOPICS.ORDERS, `${order.store_id}:${order.product_id}`, event);
}

// ---------------------------------------------------------------------------
// State transitions (always called while holding the per-order advisory lock)
// ---------------------------------------------------------------------------

async function markConfirmed(client: PoolClient, order: OrderRow, reason: string): Promise<OrderRow> {
  const upd = await client.query<OrderRow>(
    `UPDATE orders
     SET status = 'CONFIRMED', payment_status = 'SUCCEEDED', confirmed_at = now(), updated_at = now(), version = version + 1
     WHERE id = $1 AND status <> 'CONFIRMED'
     RETURNING *`,
    [order.id],
  );
  const next = upd.rows[0] ?? order;
  if (upd.rows[0]) {
    await emitOrderEvent(client, next, EVENT_TYPES.ORDER_CONFIRMED, 'CONFIRMED', { reason });
    domain.orderTransitions.inc({ service: SERVICE, status: 'CONFIRMED', reason });
  }
  return next;
}

async function markPaymentFailed(client: PoolClient, order: OrderRow, failureCode: string | null): Promise<OrderRow> {
  const upd = await client.query<OrderRow>(
    `UPDATE orders
     SET status = 'PAYMENT_FAILED', payment_status = 'FAILED',
         failure_code = COALESCE($2, failure_code, 'payment_failed'),
         updated_at = now(), version = version + 1
     WHERE id = $1 AND status = 'PAYMENT_PENDING'
     RETURNING *`,
    [order.id, failureCode],
  );
  const next = upd.rows[0] ?? order;
  if (upd.rows[0]) {
    await emitOrderEvent(client, next, EVENT_TYPES.ORDER_PAYMENT_FAILED, 'PAYMENT_FAILED', {
      reason: next.failure_code ?? 'PAYMENT_FAILED',
    });
    domain.orderTransitions.inc({ service: SERVICE, status: 'PAYMENT_FAILED', reason: next.failure_code ?? 'PAYMENT_FAILED' });
  }
  return next;
}

async function markCancelled(client: PoolClient, order: OrderRow, reason: string): Promise<OrderRow> {
  const upd = await client.query<OrderRow>(
    `UPDATE orders
     SET status = 'CANCELLED', cancel_reason = $2, updated_at = now(), version = version + 1
     WHERE id = $1 AND status IN ('CREATED', 'PAYMENT_PENDING')
     RETURNING *`,
    [order.id, reason],
  );
  const next = upd.rows[0] ?? order;
  if (upd.rows[0]) {
    await emitOrderEvent(client, next, EVENT_TYPES.ORDER_CANCELLED, 'CANCELLED', { reason });
    domain.orderTransitions.inc({ service: SERVICE, status: 'CANCELLED', reason });
  }
  return next;
}

async function ensureRefundPending(client: PoolClient, order: OrderRow, reason: string): Promise<OrderRow> {
  const upd = await client.query<OrderRow>(
    `UPDATE orders
     SET status = 'REFUND_PENDING', payment_status = 'SUCCEEDED', refund_reason = $2,
         updated_at = now(), version = version + 1
     WHERE id = $1 AND status NOT IN ('REFUND_PENDING', 'REFUNDED')
     RETURNING *`,
    [order.id, reason],
  );
  if (upd.rows[0]) {
    domain.orderTransitions.inc({ service: SERVICE, status: 'REFUND_PENDING', reason });
    return upd.rows[0];
  }
  return (await loadOrder(client, order.id)) ?? order;
}

async function markRefunded(client: PoolClient, order: OrderRow, refundId: string | null): Promise<OrderRow> {
  const upd = await client.query<OrderRow>(
    `UPDATE orders
     SET status = 'REFUNDED', refund_id = COALESCE($2, refund_id), updated_at = now(), version = version + 1
     WHERE id = $1 AND status = 'REFUND_PENDING'
     RETURNING *`,
    [order.id, refundId],
  );
  const next = upd.rows[0] ?? order;
  if (upd.rows[0]) {
    const reason = next.refund_reason ?? 'REFUNDED';
    await emitOrderEvent(client, next, EVENT_TYPES.ORDER_REFUNDED, 'REFUNDED', {
      reason,
      refundId: next.refund_id,
    });
    domain.orderTransitions.inc({ service: SERVICE, status: 'REFUNDED', reason });
  }
  return next;
}

async function revertUnrefundable(client: PoolClient, order: OrderRow): Promise<OrderRow> {
  const reason = order.refund_reason ?? '';
  const target: OrderStatus =
    reason === 'PAYMENT_AFTER_FAILURE' ? 'PAYMENT_FAILED' : reason.startsWith('LATE_PAYMENT_AFTER_CANCEL') ? 'CANCELLED' : 'PAYMENT_FAILED';
  const upd = await client.query<OrderRow>(
    `UPDATE orders
     SET status = $2, payment_status = 'FAILED', refund_reason = NULL, updated_at = now(), version = version + 1
     WHERE id = $1 AND status = 'REFUND_PENDING'
     RETURNING *`,
    [order.id, target],
  );
  return upd.rows[0] ?? order;
}

async function attemptRefund(client: PoolClient, deps: SagaDeps, order: OrderRow): Promise<AdvanceResult> {
  const reason = order.refund_reason ?? 'REFUND';
  if (!order.payment_id) {
    // Nothing was ever charged at the PSP (order timed out before payment intent creation).
    const next = await markRefunded(client, order, null);
    return { order: next, action: 'REFUNDED' };
  }
  try {
    const refund = await deps.pspRefund(order.payment_id, reason);
    const next = await markRefunded(client, order, refund.refund_id);
    return { order: next, action: 'REFUNDED' };
  } catch (err) {
    if (err instanceof DependencyError && !err.retryable) {
      // The PSP reports there are no captured funds to refund (e.g. an out-of-order success
      // notification for an intent that never captured). Revert to the pre-refund terminal state.
      const next = await revertUnrefundable(client, order);
      return { order: next, action: 'REFUND_NOT_REQUIRED' };
    }
    throw err;
  }
}

export interface AdvanceHint {
  paymentOutcome?: 'succeeded' | 'failed';
  failureCode?: string | null;
  paymentId?: string;
}

export interface AdvanceResult {
  order: OrderRow;
  action:
    | 'NOOP'
    | 'CONFIRMED'
    | 'PAYMENT_FAILED'
    | 'CANCELLED'
    | 'REFUND_PENDING'
    | 'REFUNDED'
    | 'REFUND_NOT_REQUIRED';
}

async function confirmOrRefund(
  client: PoolClient,
  deps: SagaDeps,
  order: OrderRow,
  confirmReason: string,
): Promise<AdvanceResult> {
  const confirm = await deps.inventoryConfirm(order.reservation_id, order.id);
  if (confirm.outcome === 'confirmed' || confirm.outcome === 'already_confirmed') {
    const next = await markConfirmed(client, order, confirmReason);
    return { order: next, action: 'CONFIRMED' };
  }
  const reason =
    confirm.outcome === 'expired'
      ? 'RESERVATION_EXPIRED'
      : confirm.outcome === 'released'
        ? 'RESERVATION_RELEASED'
        : confirm.outcome === 'not_found'
          ? 'RESERVATION_NOT_FOUND'
          : 'RESERVATION_CONFIRM_REJECTED';
  domain.sagaErrors.inc({ service: SERVICE, reason: `confirm_${confirm.outcome}` });
  const pending = await ensureRefundPending(client, order, reason);
  const result = await attemptRefund(client, deps, pending);
  return { ...result, action: result.action === 'REFUNDED' ? 'REFUNDED' : result.action };
}

/**
 * Drive an order toward its next stable state. Safe to call repeatedly and concurrently from
 * webhooks, the timeout sweeper and crash-recovery; a Postgres session advisory lock serializes
 * workers per order. External calls are idempotent and executed outside SQL transactions.
 */
export async function advanceOrder(
  pool: Pool,
  deps: SagaDeps,
  orderId: string,
  hint?: AdvanceHint,
): Promise<AdvanceResult> {
  return withSessionAdvisoryLock(pool, SAGA_LOCK_NAMESPACE, orderId, async (client) => {
    let order = await loadOrder(client, orderId);
    if (!order) throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');

    // 1. Persist the incoming payment signal (idempotent, monotonic where it matters).
    if (hint?.paymentOutcome === 'succeeded') {
      if (hint.paymentId && order.payment_id !== hint.paymentId) {
        throw new AppError(409, 'UNKNOWN_PAYMENT', 'Payment id does not match the order');
      }
      if (order.payment_status !== 'SUCCEEDED' && order.status !== 'REFUNDED') {
        const upd = await client.query<OrderRow>(
          `UPDATE orders SET payment_status = 'SUCCEEDED', failure_code = NULL, updated_at = now()
           WHERE id = $1 RETURNING *`,
          [orderId],
        );
        order = upd.rows[0]!;
      }
    } else if (hint?.paymentOutcome === 'failed') {
      if (order.payment_status !== 'SUCCEEDED' && order.status !== 'REFUNDED' && order.status !== 'REFUND_PENDING') {
        const upd = await client.query<OrderRow>(
          `UPDATE orders SET payment_status = 'FAILED', failure_code = COALESCE($2, failure_code, 'payment_failed'), updated_at = now()
           WHERE id = $1 RETURNING *`,
          [orderId, hint.failureCode ?? null],
        );
        order = upd.rows[0]!;
      }
    }

    const deadlinePassed = order.payment_deadline.getTime() <= Date.now();
    const paid = order.payment_status === 'SUCCEEDED';
    const failed = order.payment_status === 'FAILED';

    // 2. Terminal / refund states.
    if (order.status === 'REFUND_PENDING') {
      return attemptRefund(client, deps, order);
    }
    if (order.status === 'REFUNDED' || order.status === 'CONFIRMED') {
      return { order, action: 'NOOP' };
    }
    if (order.status === 'CANCELLED' || order.status === 'PAYMENT_FAILED') {
      if (paid) {
        const reason = order.status === 'CANCELLED' ? 'LATE_PAYMENT_AFTER_CANCEL' : 'PAYMENT_AFTER_FAILURE';
        const pending = await ensureRefundPending(client, order, reason);
        return attemptRefund(client, deps, pending);
      }
      return { order, action: 'NOOP' };
    }

    // 3. CREATED: checkout never finished creating the payment intent.
    if (order.status === 'CREATED') {
      if (!deadlinePassed) return { order, action: 'NOOP' };
      if (order.payment_id) {
        const cancel = await deps.pspCancel(order.payment_id);
        if (cancel.captured) {
          const upd = await client.query<OrderRow>(
            `UPDATE orders SET payment_status = 'SUCCEEDED', failure_code = NULL, updated_at = now() WHERE id = $1 RETURNING *`,
            [orderId],
          );
          order = upd.rows[0]!;
          return confirmOrRefund(client, deps, order, 'PAYMENT_SUCCEEDED_LATE');
        }
      }
      await deps.inventoryRelease(order.reservation_id, order.id, 'PAYMENT_TIMEOUT');
      const next = await markCancelled(client, order, 'CHECKOUT_TIMEOUT');
      return { order: next, action: 'CANCELLED' };
    }

    // 4. PAYMENT_PENDING.
    if (paid) {
      return confirmOrRefund(client, deps, order, 'PAYMENT_SUCCEEDED');
    }
    if (failed) {
      const release = await deps.inventoryRelease(order.reservation_id, order.id, 'PAYMENT_FAILED');
      if (release.outcome === 'confirmed') {
        domain.sagaErrors.inc({ service: SERVICE, reason: 'release_found_confirmed' });
      }
      const next = await markPaymentFailed(client, order, hint?.failureCode ?? order.failure_code);
      return { order: next, action: 'PAYMENT_FAILED' };
    }
    if (!deadlinePassed) return { order, action: 'NOOP' };

    // Timeout without a payment outcome: void/cancel at the PSP first so a capture cannot race us.
    if (order.payment_id) {
      const cancel = await deps.pspCancel(order.payment_id);
      if (cancel.captured) {
        const upd = await client.query<OrderRow>(
          `UPDATE orders SET payment_status = 'SUCCEEDED', failure_code = NULL, updated_at = now() WHERE id = $1 RETURNING *`,
          [orderId],
        );
        order = upd.rows[0]!;
        return confirmOrRefund(client, deps, order, 'PAYMENT_SUCCEEDED_LATE');
      }
    }
    await deps.inventoryRelease(order.reservation_id, order.id, 'PAYMENT_TIMEOUT');
    const next = await markCancelled(client, order, 'PAYMENT_TIMEOUT');
    return { order: next, action: 'CANCELLED' };
  });
}

// ---------------------------------------------------------------------------
// POST /api/checkout
// ---------------------------------------------------------------------------

export interface CheckoutInput {
  userId: string;
  idempotencyKey: string;
  reservationId: string;
  paymentTimeoutMs: number;
}

export interface CheckoutResult {
  order: OrderRow;
  created: boolean;
}

async function resumeOrCreate(
  pool: Pool,
  deps: SagaDeps,
  input: CheckoutInput,
): Promise<CheckoutResult> {
  const hash = requestHashFor(input.reservationId);
  let createdOrderId: string | null = null;

  for (let attempt = 0; attempt < 4 && !createdOrderId; attempt++) {
    const existing = await pool.query<OrderRow>(
      'SELECT * FROM orders WHERE user_id = $1 AND idempotency_key = $2',
      [input.userId, input.idempotencyKey],
    );
    const prior = existing.rows[0];
    if (prior) {
      if (prior.request_hash !== hash) {
        throw new AppError(409, 'IDEMPOTENCY_CONFLICT', 'Idempotency-Key was already used with a different request');
      }
      const processed = await processCreatedOrder(pool, deps, prior.id, false);
      return { order: processed, created: false };
    }

    const reservation = await deps.inventoryGetReservation(input.reservationId);
    if (reservation.user_id !== input.userId) {
      throw new AppError(403, 'FORBIDDEN', 'Reservation belongs to another user');
    }
    if (reservation.status !== 'RESERVED' || reservation.expired) {
      const code = reservation.status === 'EXPIRED' || reservation.expired ? 'RESERVATION_EXPIRED' : 'RESERVATION_NOT_ACTIVE';
      throw new AppError(409, code, 'Reservation is no longer active');
    }

    const orderId = `ord_${crypto.randomUUID()}`;
    const deadline = new Date(Date.now() + input.paymentTimeoutMs);
    const inserted = await pool.query<OrderRow>(
      `INSERT INTO orders (id, user_id, reservation_id, store_id, product_id, qty, amount_cents, currency, status,
                           idempotency_key, request_hash, payment_deadline)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'CREATED', $9, $10, $11)
       ON CONFLICT DO NOTHING
       RETURNING *`,
      [
        orderId,
        input.userId,
        input.reservationId,
        reservation.store_id,
        reservation.product_id,
        reservation.qty,
        reservation.price_cents * reservation.qty,
        reservation.currency,
        input.idempotencyKey,
        hash,
        deadline,
      ],
    );
    if (inserted.rows[0]) createdOrderId = orderId;
  }

  if (!createdOrderId) {
    const existing = await pool.query<OrderRow>(
      'SELECT * FROM orders WHERE user_id = $1 AND idempotency_key = $2',
      [input.userId, input.idempotencyKey],
    );
    if (existing.rows[0]) {
      if (existing.rows[0].request_hash !== hash) {
        throw new AppError(409, 'IDEMPOTENCY_CONFLICT', 'Idempotency-Key was already used with a different request');
      }
      const processed = await processCreatedOrder(pool, deps, existing.rows[0].id, false);
      return { order: processed, created: false };
    }
    throw new AppError(409, 'RESERVATION_ALREADY_USED', 'This reservation is already attached to another order');
  }

  const order = await processCreatedOrder(pool, deps, createdOrderId, true);
  return { order, created: true };
}

async function processCreatedOrder(
  pool: Pool,
  deps: SagaDeps,
  orderId: string,
  isNew: boolean,
): Promise<OrderRow> {
  const result = await withSessionAdvisoryLock(pool, SAGA_LOCK_NAMESPACE, orderId, async (client) => {
    let order = await loadOrder(client, orderId);
    if (!order) throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
    if (order.status !== 'CREATED') {
      return { order, reject: null as AppError | null };
    }

    // Bind the reservation to this order (idempotent for retries with the same key).
    const claim = await deps.inventoryClaim(order.reservation_id, order.id, order.user_id);
    if (claim.outcome === 'expired' || claim.outcome === 'released' || claim.outcome === 'not_found') {
      const reason =
        claim.outcome === 'expired' ? 'RESERVATION_EXPIRED' : claim.outcome === 'released' ? 'RESERVATION_RELEASED' : 'RESERVATION_NOT_FOUND';
      const cancelled = await markCancelled(client, order, reason);
      const code = claim.outcome === 'expired' ? 'RESERVATION_EXPIRED' : claim.outcome === 'released' ? 'RESERVATION_NOT_ACTIVE' : 'RESERVATION_NOT_FOUND';
      return {
        order: cancelled,
        reject: new AppError(409, code, 'Reservation is no longer active', {
          details: { order_id: cancelled.id, order_status: cancelled.status },
        }),
      };
    }
    if (claim.outcome === 'mismatch' || claim.outcome === 'already_claimed') {
      return {
        order,
        reject: new AppError(409, 'RESERVATION_ALREADY_USED', 'Reservation is already attached to another order'),
      };
    }

    // Create the payment intent at the PSP (idempotency key = order id, safe to retry after crashes).
    let intent;
    try {
      intent = await deps.pspCreateIntent({
        order_id: order.id,
        amount_cents: order.amount_cents,
        currency: order.currency,
        correlation_id: correlation(),
      });
    } catch (err) {
      if (err instanceof DependencyError) {
        domain.sagaErrors.inc({ service: SERVICE, reason: `psp_create_${err.code.toLowerCase()}` });
        throw new AppError(503, 'DEPENDENCY_UNAVAILABLE', 'Payment provider is temporarily unavailable; retry with the same Idempotency-Key', {
          retryAfterSeconds: 1,
        });
      }
      throw err;
    }

    const upd = await client.query<OrderRow>(
      `UPDATE orders
       SET status = 'PAYMENT_PENDING', payment_id = $2, payment_status = 'PENDING', updated_at = now(), version = version + 1
       WHERE id = $1 AND status = 'CREATED'
       RETURNING *`,
      [order.id, intent.payment_id],
    );
    order = upd.rows[0] ?? (await loadOrder(client, orderId))!;
    return { order, reject: null as AppError | null };
  });

  if (result.reject) throw result.reject;
  void isNew;
  return result.order;
}

export async function createCheckout(pool: Pool, deps: SagaDeps, input: CheckoutInput): Promise<CheckoutResult> {
  return resumeOrCreate(pool, deps, input);
}

export interface WebhookPayload {
  id: string;
  type: string;
  data: {
    payment_id: string;
    order_id: string;
    amount_cents: number;
    currency: string;
    failure_code?: string | null;
  };
}

export interface WebhookOutcome {
  duplicate: boolean;
  ignored: boolean;
  order_id?: string;
  order_status?: string;
  action?: string;
}

export async function handlePaymentWebhook(
  pool: Pool,
  deps: SagaDeps,
  payload: WebhookPayload,
): Promise<WebhookOutcome> {
  if (payload.type !== 'payment.succeeded' && payload.type !== 'payment.failed') {
    domain.webhookEvents.inc({ service: SERVICE, result: 'ignored_type' });
    return { duplicate: false, ignored: true };
  }

  const inserted = await pool.query(
    `INSERT INTO payment_webhook_events (event_id, type, payment_id, order_id, payload)
     VALUES ($1, $2, $3, $4, $5::jsonb)
     ON CONFLICT (event_id) DO NOTHING
     RETURNING event_id`,
    [payload.id, payload.type, payload.data.payment_id, payload.data.order_id, JSON.stringify(payload)],
  );
  const duplicate = (inserted.rowCount ?? 0) === 0;

  const order = await loadOrder(pool, payload.data.order_id);
  if (!order) {
    domain.webhookEvents.inc({ service: SERVICE, result: 'order_not_found' });
    throw new AppError(404, 'ORDER_NOT_FOUND', 'Order referenced by webhook was not found');
  }
  if (!order.payment_id || order.payment_id !== payload.data.payment_id) {
    domain.webhookEvents.inc({ service: SERVICE, result: 'unknown_payment' });
    throw new AppError(409, 'UNKNOWN_PAYMENT', 'Payment id does not match the order');
  }
  if (payload.data.amount_cents !== order.amount_cents || payload.data.currency !== order.currency) {
    domain.webhookEvents.inc({ service: SERVICE, result: 'amount_mismatch' });
    throw new AppError(400, 'PAYMENT_AMOUNT_MISMATCH', 'Webhook amount or currency does not match the order');
  }

  let result: AdvanceResult;
  try {
    result = await advanceOrder(pool, deps, order.id, {
      paymentOutcome: payload.type === 'payment.succeeded' ? 'succeeded' : 'failed',
      failureCode: payload.data.failure_code ?? null,
      paymentId: payload.data.payment_id,
    });
  } catch (err) {
    if (err instanceof DependencyError) {
      await pool
        .query(
          `UPDATE payment_webhook_events
           SET processing_result = $2, processed_at = now()
           WHERE event_id = $1`,
          [payload.id, `retry:${err.code}`],
        )
        .catch(() => undefined);
      domain.webhookEvents.inc({ service: SERVICE, result: 'error' });
      domain.sagaErrors.inc({ service: SERVICE, reason: `webhook_dependency_${err.dependency}_${err.code.toLowerCase()}` });
      throw new AppError(503, 'DEPENDENCY_UNAVAILABLE', 'Could not settle payment yet; retry the webhook', {
        retryAfterSeconds: 1,
      });
    }
    domain.webhookEvents.inc({ service: SERVICE, result: 'error' });
    throw err;
  }

  await pool.query(
    `UPDATE payment_webhook_events
     SET outcome_applied = true, processing_result = $2, processed_at = now()
     WHERE event_id = $1`,
    [payload.id, result.action],
  );
  domain.webhookEvents.inc({ service: SERVICE, result: duplicate ? 'duplicate' : 'processed' });
  return {
    duplicate,
    ignored: false,
    order_id: result.order.id,
    order_status: result.order.status,
    action: result.action,
  };
}
