import { createHash } from 'node:crypto';
import { z } from 'zod';
import type { Engine } from './engine';
import {
  EVENT_TYPES,
  TOPICS,
  makeEvent,
  type OrderRow,
  type OrderStatus,
} from './events';
import {
  AppError,
  DependencyError,
  envInt,
  envStr,
  newId,
  nowIso,
  parseIsoMs,
  verifyWebhookSignature,
} from './util';
import {
  claimReservation,
  confirmReservation,
  getReservationView,
  releaseReservation,
  type ClaimOutcome,
  type ConfirmOutcome,
  type ReleaseOutcome,
} from './inventory';
import { cancelPayment, createPaymentIntent, refundPayment } from './psp';
import { getOrderTraceFromDb, orderView } from './ops';

export const requestHashFor = (reservationId: string): string =>
  createHash('sha256').update(`checkout:${reservationId}`).digest('hex');

function loadOrder(eng: Engine, orderId: string): OrderRow | undefined {
  return eng.repo.get<OrderRow>('SELECT * FROM orders WHERE id = ?', orderId);
}

function reloadOrder(eng: Engine, orderId: string): OrderRow {
  const row = loadOrder(eng, orderId);
  if (!row) throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  return row;
}

function emitOrderEvent(
  eng: Engine,
  order: OrderRow,
  type: string,
  orderStatus: OrderStatus,
  correlationId: string,
  extra: { reason?: string; refundId?: string | null } = {},
): void {
  const data = {
    order_id: order.id,
    user_id: order.user_id,
    store_id: order.store_id,
    product_id: order.product_id,
    qty: Number(order.qty),
    amount_cents: Number(order.amount_cents),
    currency: order.currency,
    reservation_id: order.reservation_id,
    payment_id: order.payment_id,
    order_version: Number(order.version),
    order_status: orderStatus,
    ...(extra.reason ? { reason: extra.reason } : {}),
    ...(extra.refundId !== undefined ? { refund_id: extra.refundId } : {}),
  };
  const event = makeEvent(type, data, {
    producer: 'checkout-service',
    correlationId,
    causationId: correlationId,
  });
  eng.enqueueOutbox(TOPICS.ORDERS, `${order.store_id}:${order.product_id}`, event);
}

// ---------------------------------------------------------------------------
// Inventory dependency wrappers (preserve the metrics emitted by inventory routes)
// ---------------------------------------------------------------------------

function inventoryClaim(
  eng: Engine,
  reservationId: string,
  orderId: string,
  userId: string,
  correlationId: string,
) {
  return claimReservation(eng, { reservationId, orderId, userId }, correlationId);
}

function inventoryConfirm(
  eng: Engine,
  reservationId: string,
  orderId: string,
  correlationId: string,
): { outcome: ConfirmOutcome } {
  const result = confirmReservation(eng, { reservationId, orderId }, correlationId);
  if (result.outcome === 'confirmed' || result.outcome === 'already_confirmed') {
    eng.inc(
      'reservation_transitions_total',
      'inventory',
      { service: 'inventory', status: 'CONFIRMED', reason: 'CHECKOUT' },
      1,
    );
  } else if (result.outcome === 'expired') {
    eng.inc(
      'reservation_transitions_total',
      'inventory',
      { service: 'inventory', status: 'EXPIRED', reason: 'EXPIRED' },
      1,
    );
  }
  return result;
}

function inventoryRelease(
  eng: Engine,
  reservationId: string,
  orderId: string,
  reason: string,
  correlationId: string,
): { outcome: ReleaseOutcome } {
  const result = releaseReservation(eng, { reservationId, orderId, reason }, correlationId);
  if (result.outcome === 'released') {
    eng.inc(
      'reservation_transitions_total',
      'inventory',
      {
        service: 'inventory',
        status: result.reservation?.status ?? 'RELEASED',
        reason,
      },
      1,
    );
  }
  return result;
}

// ---------------------------------------------------------------------------
// Order state transitions
// ---------------------------------------------------------------------------

function markConfirmed(eng: Engine, order: OrderRow, reason: string, correlationId: string): OrderRow {
  if (order.status === 'CONFIRMED') return order;
  const now = nowIso();
  eng.repo.run(
    `UPDATE orders
     SET status = 'CONFIRMED', payment_status = 'SUCCEEDED', confirmed_at = ?, updated_at = ?, version = version + 1
     WHERE id = ? AND status <> 'CONFIRMED'`,
    now,
    now,
    order.id,
  );
  const next = reloadOrder(eng, order.id);
  emitOrderEvent(eng, next, EVENT_TYPES.ORDER_CONFIRMED, 'CONFIRMED', correlationId, { reason });
  eng.inc('order_transitions_total', 'checkout', { service: 'checkout', status: 'CONFIRMED', reason }, 1);
  return next;
}

function markPaymentFailed(
  eng: Engine,
  order: OrderRow,
  failureCode: string | null,
  correlationId: string,
): OrderRow {
  if (order.status !== 'PAYMENT_PENDING') return order;
  const nextFailure = failureCode ?? order.failure_code ?? 'payment_failed';
  eng.repo.run(
    `UPDATE orders
     SET status = 'PAYMENT_FAILED', payment_status = 'FAILED', failure_code = ?, updated_at = ?, version = version + 1
     WHERE id = ? AND status = 'PAYMENT_PENDING'`,
    nextFailure,
    nowIso(),
    order.id,
  );
  const next = reloadOrder(eng, order.id);
  emitOrderEvent(eng, next, EVENT_TYPES.ORDER_PAYMENT_FAILED, 'PAYMENT_FAILED', correlationId, {
    reason: next.failure_code ?? 'PAYMENT_FAILED',
  });
  eng.inc(
    'order_transitions_total',
    'checkout',
    { service: 'checkout', status: 'PAYMENT_FAILED', reason: next.failure_code ?? 'PAYMENT_FAILED' },
    1,
  );
  return next;
}

function markCancelled(eng: Engine, order: OrderRow, reason: string, correlationId: string): OrderRow {
  if (order.status !== 'CREATED' && order.status !== 'PAYMENT_PENDING') return order;
  eng.repo.run(
    `UPDATE orders
     SET status = 'CANCELLED', cancel_reason = ?, updated_at = ?, version = version + 1
     WHERE id = ? AND status IN ('CREATED', 'PAYMENT_PENDING')`,
    reason,
    nowIso(),
    order.id,
  );
  const next = reloadOrder(eng, order.id);
  emitOrderEvent(eng, next, EVENT_TYPES.ORDER_CANCELLED, 'CANCELLED', correlationId, { reason });
  eng.inc('order_transitions_total', 'checkout', { service: 'checkout', status: 'CANCELLED', reason }, 1);
  return next;
}

function ensureRefundPending(eng: Engine, order: OrderRow, reason: string): OrderRow {
  if (order.status === 'REFUND_PENDING' || order.status === 'REFUNDED') {
    return reloadOrder(eng, order.id);
  }
  eng.repo.run(
    `UPDATE orders
     SET status = 'REFUND_PENDING', payment_status = 'SUCCEEDED', refund_reason = ?, updated_at = ?, version = version + 1
     WHERE id = ? AND status NOT IN ('REFUND_PENDING', 'REFUNDED')`,
    reason,
    nowIso(),
    order.id,
  );
  const next = reloadOrder(eng, order.id);
  if (next.status === 'REFUND_PENDING') {
    eng.inc('order_transitions_total', 'checkout', { service: 'checkout', status: 'REFUND_PENDING', reason }, 1);
  }
  return next;
}

function markRefunded(eng: Engine, order: OrderRow, refundId: string | null, correlationId: string): OrderRow {
  if (order.status !== 'REFUND_PENDING') return order;
  eng.repo.run(
    `UPDATE orders
     SET status = 'REFUNDED', refund_id = COALESCE(?, refund_id), updated_at = ?, version = version + 1
     WHERE id = ? AND status = 'REFUND_PENDING'`,
    refundId,
    nowIso(),
    order.id,
  );
  const next = reloadOrder(eng, order.id);
  const reason = next.refund_reason ?? 'REFUNDED';
  emitOrderEvent(eng, next, EVENT_TYPES.ORDER_REFUNDED, 'REFUNDED', correlationId, {
    reason,
    refundId: next.refund_id,
  });
  eng.inc('order_transitions_total', 'checkout', { service: 'checkout', status: 'REFUNDED', reason }, 1);
  return next;
}

function revertUnrefundable(eng: Engine, order: OrderRow): OrderRow {
  if (order.status !== 'REFUND_PENDING') return order;
  const reason = order.refund_reason ?? '';
  const target: OrderStatus =
    reason === 'PAYMENT_AFTER_FAILURE'
      ? 'PAYMENT_FAILED'
      : reason.startsWith('LATE_PAYMENT_AFTER_CANCEL')
        ? 'CANCELLED'
        : 'PAYMENT_FAILED';
  eng.repo.run(
    `UPDATE orders
     SET status = ?, payment_status = 'FAILED', refund_reason = NULL, updated_at = ?, version = version + 1
     WHERE id = ? AND status = 'REFUND_PENDING'`,
    target,
    nowIso(),
    order.id,
  );
  return reloadOrder(eng, order.id);
}

export type AdvanceAction =
  | 'NOOP'
  | 'CONFIRMED'
  | 'PAYMENT_FAILED'
  | 'CANCELLED'
  | 'REFUND_PENDING'
  | 'REFUNDED'
  | 'REFUND_NOT_REQUIRED';

export interface AdvanceHint {
  paymentOutcome?: 'succeeded' | 'failed';
  failureCode?: string | null;
  paymentId?: string;
}

export interface AdvanceResult {
  order: OrderRow;
  action: AdvanceAction;
}

function attemptRefund(eng: Engine, order: OrderRow, correlationId: string): AdvanceResult {
  const reason = order.refund_reason ?? 'REFUND';
  if (!order.payment_id) {
    const next = markRefunded(eng, order, null, correlationId);
    return { order: next, action: 'REFUNDED' };
  }
  try {
    const refund = refundPayment(eng, order.payment_id, reason, correlationId);
    const refundId =
      typeof refund.body.refund_id === 'string' && refund.body.refund_id !== ''
        ? refund.body.refund_id
        : null;
    const next = markRefunded(eng, order, refundId, correlationId);
    return { order: next, action: 'REFUNDED' };
  } catch (err) {
    if (err instanceof AppError && err.code === 'NOT_REFUNDABLE') {
      const next = revertUnrefundable(eng, order);
      return { order: next, action: 'REFUND_NOT_REQUIRED' };
    }
    throw err;
  }
}

function confirmOrRefund(
  eng: Engine,
  order: OrderRow,
  confirmReason: string,
  correlationId: string,
): AdvanceResult {
  const confirm = inventoryConfirm(eng, order.reservation_id, order.id, correlationId);
  if (confirm.outcome === 'confirmed' || confirm.outcome === 'already_confirmed') {
    const next = markConfirmed(eng, order, confirmReason, correlationId);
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
  eng.inc(
    'saga_errors_total',
    'checkout',
    { service: 'checkout', reason: `confirm_${confirm.outcome}` },
    1,
  );
  const pending = ensureRefundPending(eng, order, reason);
  return attemptRefund(eng, pending, correlationId);
}

export function advanceOrder(
  eng: Engine,
  orderId: string,
  hint: AdvanceHint | undefined,
  correlationId: string,
): AdvanceResult {
  return eng.txRunner(() => {
    let order = loadOrder(eng, orderId);
    if (!order) throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');

    // 1. Persist the incoming payment signal (idempotent, monotonic where it matters).
    if (hint?.paymentOutcome === 'succeeded') {
      if (hint.paymentId && order.payment_id !== hint.paymentId) {
        throw new AppError(409, 'UNKNOWN_PAYMENT', 'Payment id does not match the order');
      }
      if (order.payment_status !== 'SUCCEEDED' && order.status !== 'REFUNDED') {
        eng.repo.run(
          `UPDATE orders SET payment_status = 'SUCCEEDED', failure_code = NULL, updated_at = ? WHERE id = ?`,
          nowIso(),
          orderId,
        );
        order = reloadOrder(eng, orderId);
      }
    } else if (hint?.paymentOutcome === 'failed') {
      if (
        order.payment_status !== 'SUCCEEDED' &&
        order.status !== 'REFUNDED' &&
        order.status !== 'REFUND_PENDING'
      ) {
        const failure = hint.failureCode ?? order.failure_code ?? 'payment_failed';
        eng.repo.run(
          `UPDATE orders SET payment_status = 'FAILED', failure_code = ?, updated_at = ? WHERE id = ?`,
          failure,
          nowIso(),
          orderId,
        );
        order = reloadOrder(eng, orderId);
      }
    }

    const deadlinePassed = parseIsoMs(order.payment_deadline) <= Date.now();
    const paid = order.payment_status === 'SUCCEEDED';
    const failed = order.payment_status === 'FAILED';

    // 2. Terminal / refund states.
    if (order.status === 'REFUND_PENDING') {
      return attemptRefund(eng, order, correlationId);
    }
    if (order.status === 'REFUNDED' || order.status === 'CONFIRMED') {
      return { order, action: 'NOOP' };
    }
    if (order.status === 'CANCELLED' || order.status === 'PAYMENT_FAILED') {
      if (paid) {
        const reason =
          order.status === 'CANCELLED' ? 'LATE_PAYMENT_AFTER_CANCEL' : 'PAYMENT_AFTER_FAILURE';
        const pending = ensureRefundPending(eng, order, reason);
        return attemptRefund(eng, pending, correlationId);
      }
      return { order, action: 'NOOP' };
    }

    // 3. CREATED: checkout never finished creating the payment intent.
    if (order.status === 'CREATED') {
      if (!deadlinePassed) return { order, action: 'NOOP' };
      if (order.payment_id) {
        const cancel = cancelPayment(eng, order.payment_id, correlationId);
        if (cancel.captured) {
          eng.repo.run(
            `UPDATE orders SET payment_status = 'SUCCEEDED', failure_code = NULL, updated_at = ? WHERE id = ?`,
            nowIso(),
            orderId,
          );
          order = reloadOrder(eng, orderId);
          return confirmOrRefund(eng, order, 'PAYMENT_SUCCEEDED_LATE', correlationId);
        }
      }
      inventoryRelease(eng, order.reservation_id, order.id, 'PAYMENT_TIMEOUT', correlationId);
      const next = markCancelled(eng, order, 'CHECKOUT_TIMEOUT', correlationId);
      return { order: next, action: 'CANCELLED' };
    }

    // 4. PAYMENT_PENDING.
    if (paid) {
      return confirmOrRefund(eng, order, 'PAYMENT_SUCCEEDED', correlationId);
    }
    if (failed) {
      const release = inventoryRelease(eng, order.reservation_id, order.id, 'PAYMENT_FAILED', correlationId);
      if (release.outcome === 'confirmed') {
        eng.inc('saga_errors_total', 'checkout', { service: 'checkout', reason: 'release_found_confirmed' }, 1);
      }
      const next = markPaymentFailed(eng, order, hint?.failureCode ?? order.failure_code, correlationId);
      return { order: next, action: 'PAYMENT_FAILED' };
    }
    if (!deadlinePassed) return { order, action: 'NOOP' };

    // Timeout without a payment outcome: cancel at the PSP first so a capture cannot race us.
    if (order.payment_id) {
      const cancel = cancelPayment(eng, order.payment_id, correlationId);
      if (cancel.captured) {
        eng.repo.run(
          `UPDATE orders SET payment_status = 'SUCCEEDED', failure_code = NULL, updated_at = ? WHERE id = ?`,
          nowIso(),
          orderId,
        );
        order = reloadOrder(eng, orderId);
        return confirmOrRefund(eng, order, 'PAYMENT_SUCCEEDED_LATE', correlationId);
      }
    }
    inventoryRelease(eng, order.reservation_id, order.id, 'PAYMENT_TIMEOUT', correlationId);
    const next = markCancelled(eng, order, 'PAYMENT_TIMEOUT', correlationId);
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

function processCreatedOrder(eng: Engine, orderId: string, correlationId: string): OrderRow {
  const res = eng.tx(() => {
    let order = loadOrder(eng, orderId);
    if (!order) throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
    if (order.status !== 'CREATED') {
      return { order, reject: null as AppError | null };
    }

    // Bind the reservation to this order (idempotent for retries with the same key).
    const claim = inventoryClaim(eng, order.reservation_id, order.id, order.user_id, correlationId);
    if (claim.outcome === 'expired' || claim.outcome === 'released' || claim.outcome === 'not_found') {
      const reason =
        claim.outcome === 'expired'
          ? 'RESERVATION_EXPIRED'
          : claim.outcome === 'released'
            ? 'RESERVATION_RELEASED'
            : 'RESERVATION_NOT_FOUND';
      const cancelled = markCancelled(eng, order, reason, correlationId);
      const code =
        claim.outcome === 'expired'
          ? 'RESERVATION_EXPIRED'
          : claim.outcome === 'released'
            ? 'RESERVATION_NOT_ACTIVE'
            : 'RESERVATION_NOT_FOUND';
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
      intent = createPaymentIntent(
        eng,
        {
          order_id: order.id,
          amount_cents: Number(order.amount_cents),
          currency: order.currency,
          correlation_id: correlationId,
        },
        order.id,
        correlationId,
      );
    } catch (err) {
      const code = err instanceof AppError ? err.code : 'UNAVAILABLE';
      eng.inc(
        'saga_errors_total',
        'checkout',
        { service: 'checkout', reason: `psp_create_${code.toLowerCase()}` },
        1,
      );
      if (err instanceof AppError && err.statusCode === 409) {
        return {
          order,
          reject: new AppError(
            409,
            'IDEMPOTENCY_CONFLICT',
            'PSP reported an idempotency conflict for this order',
          ),
        };
      }
      return {
        order,
        reject: new AppError(
          503,
          'DEPENDENCY_UNAVAILABLE',
          'Payment provider is temporarily unavailable; retry with the same Idempotency-Key',
          { retryAfterSeconds: 1 },
        ),
      };
    }

    eng.repo.run(
      `UPDATE orders
       SET status = 'PAYMENT_PENDING', payment_id = ?, payment_status = 'PENDING', updated_at = ?, version = version + 1
       WHERE id = ? AND status = 'CREATED'`,
      intent.row.id,
      nowIso(),
      order.id,
    );
    order = reloadOrder(eng, order.id);
    return { order, reject: null as AppError | null };
  });
  if (res.reject) throw res.reject;
  return res.order;
}

export function createCheckout(
  eng: Engine,
  input: CheckoutInput,
  correlationId: string,
): CheckoutResult {
  const hash = requestHashFor(input.reservationId);
  const prior = eng.repo.get<OrderRow>(
    'SELECT * FROM orders WHERE user_id = ? AND idempotency_key = ?',
    input.userId,
    input.idempotencyKey,
  );
  if (prior) {
    if (prior.request_hash !== hash) {
      throw new AppError(409, 'IDEMPOTENCY_CONFLICT', 'Idempotency-Key was already used with a different request');
    }
    const processed = processCreatedOrder(eng, prior.id, correlationId);
    return { order: processed, created: false };
  }

  const reservation = getReservationView(eng, input.reservationId);
  if (!reservation) throw new AppError(404, 'RESERVATION_NOT_FOUND', 'Reservation not found');
  if (reservation.user_id !== input.userId) {
    throw new AppError(403, 'FORBIDDEN', 'Reservation belongs to another user');
  }
  if (reservation.status !== 'RESERVED' || reservation.expired) {
    const code =
      reservation.status === 'EXPIRED' || reservation.expired
        ? 'RESERVATION_EXPIRED'
        : 'RESERVATION_NOT_ACTIVE';
    throw new AppError(409, code, 'Reservation is no longer active');
  }

  const orderId = newId('ord');
  const deadline = nowIso(Date.now() + input.paymentTimeoutMs);
  const createdAt = nowIso();
  const insertRes = eng.txRunner(() => {
    const priorNow = eng.repo.get<OrderRow>(
      'SELECT * FROM orders WHERE user_id = ? AND idempotency_key = ?',
      input.userId,
      input.idempotencyKey,
    );
    if (priorNow) return { kind: 'prior' as const, order: priorNow };
    const used = eng.repo.get<{ id: string }>(
      'SELECT id FROM orders WHERE reservation_id = ?',
      input.reservationId,
    );
    if (used) return { kind: 'used' as const };
    eng.repo.run(
      `INSERT INTO orders
         (id, user_id, reservation_id, store_id, product_id, qty, amount_cents, currency, status,
          idempotency_key, request_hash, payment_deadline, created_at, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'CREATED', ?, ?, ?, ?, ?)`,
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
      createdAt,
      createdAt,
    );
    return { kind: 'created' as const };
  });

  if (insertRes.kind === 'prior') {
    const existing = insertRes.order;
    if (existing.request_hash !== hash) {
      throw new AppError(409, 'IDEMPOTENCY_CONFLICT', 'Idempotency-Key was already used with a different request');
    }
    const processed = processCreatedOrder(eng, existing.id, correlationId);
    return { order: processed, created: false };
  }
  if (insertRes.kind === 'used') {
    throw new AppError(409, 'RESERVATION_ALREADY_USED', 'This reservation is already attached to another order');
  }

  const order = processCreatedOrder(eng, orderId, correlationId);
  return { order, created: true };
}

// ---------------------------------------------------------------------------
// POST /api/payments/webhook
// ---------------------------------------------------------------------------

export interface WebhookPayload {
  id: string;
  type: string;
  created_at?: string;
  data: {
    payment_id: string;
    order_id: string;
    amount_cents: number;
    currency: string;
    failure_code?: string | null;
  };
}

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

export interface WebhookOutcome {
  duplicate: boolean;
  ignored: boolean;
  order_id?: string;
  order_status?: string;
  action?: string;
}

function handlePaymentWebhook(
  eng: Engine,
  payload: WebhookPayload,
  correlationId: string,
): WebhookOutcome {
  if (payload.type !== 'payment.succeeded' && payload.type !== 'payment.failed') {
    eng.inc('webhook_events_total', 'checkout', { service: 'checkout', result: 'ignored_type' }, 1);
    return { duplicate: false, ignored: true };
  }

  const inserted = eng.txRunner(() => {
    const existing = eng.repo.get<{ event_id: string }>(
      'SELECT event_id FROM payment_webhook_events WHERE event_id = ?',
      payload.id,
    );
    if (existing) return false;
    eng.repo.run(
      `INSERT INTO payment_webhook_events
         (event_id, type, payment_id, order_id, payload, outcome_applied, processing_result, received_at, processed_at)
       VALUES (?, ?, ?, ?, ?, 0, NULL, ?, NULL)`,
      payload.id,
      payload.type,
      payload.data.payment_id,
      payload.data.order_id,
      JSON.stringify(payload),
      nowIso(),
    );
    return true;
  });
  const duplicate = !inserted;

  const order = loadOrder(eng, payload.data.order_id);
  if (!order) {
    eng.inc('webhook_events_total', 'checkout', { service: 'checkout', result: 'order_not_found' }, 1);
    throw new AppError(404, 'ORDER_NOT_FOUND', 'Order referenced by webhook was not found');
  }
  if (!order.payment_id || order.payment_id !== payload.data.payment_id) {
    eng.inc('webhook_events_total', 'checkout', { service: 'checkout', result: 'unknown_payment' }, 1);
    throw new AppError(409, 'UNKNOWN_PAYMENT', 'Payment id does not match the order');
  }
  if (
    Number(payload.data.amount_cents) !== Number(order.amount_cents) ||
    payload.data.currency !== order.currency
  ) {
    eng.inc('webhook_events_total', 'checkout', { service: 'checkout', result: 'amount_mismatch' }, 1);
    throw new AppError(400, 'PAYMENT_AMOUNT_MISMATCH', 'Webhook amount or currency does not match the order');
  }

  let result: AdvanceResult;
  try {
    result = advanceOrder(
      eng,
      order.id,
      {
        paymentOutcome: payload.type === 'payment.succeeded' ? 'succeeded' : 'failed',
        failureCode: payload.data.failure_code ?? null,
        paymentId: payload.data.payment_id,
      },
      correlationId,
    );
  } catch (err) {
    if (err instanceof DependencyError) {
      eng.txRunner(() => {
        eng.repo.run(
          'UPDATE payment_webhook_events SET processing_result = ?, processed_at = ? WHERE event_id = ?',
          `retry:${err.code}`,
          nowIso(),
          payload.id,
        );
      });
      eng.inc('webhook_events_total', 'checkout', { service: 'checkout', result: 'error' }, 1);
      eng.inc(
        'saga_errors_total',
        'checkout',
        {
          service: 'checkout',
          reason: `webhook_dependency_${err.dependency}_${err.code.toLowerCase()}`,
        },
        1,
      );
      throw new AppError(503, 'DEPENDENCY_UNAVAILABLE', 'Could not settle payment yet; retry the webhook', {
        retryAfterSeconds: 1,
      });
    }
    eng.inc('webhook_events_total', 'checkout', { service: 'checkout', result: 'error' }, 1);
    throw err;
  }

  eng.txRunner(() => {
    eng.repo.run(
      `UPDATE payment_webhook_events
       SET outcome_applied = 1, processing_result = ?, processed_at = ?
       WHERE event_id = ?`,
      result.action,
      nowIso(),
      payload.id,
    );
  });
  eng.inc(
    'webhook_events_total',
    'checkout',
    { service: 'checkout', result: duplicate ? 'duplicate' : 'processed' },
    1,
  );
  eng.processOutbox();
  return {
    duplicate,
    ignored: false,
    order_id: result.order.id,
    order_status: result.order.status,
    action: result.action,
  };
}

export interface ProcessWebhookOptions {
  rawBody: string;
  signature?: string | null;
  correlationId: string;
  route?: string;
}

export function processPaymentWebhook(
  eng: Engine,
  opts: ProcessWebhookOptions,
): { status: number; body: Record<string, unknown> } {
  const secret = envStr(eng.env, 'PAYMENT_WEBHOOK_SECRET', 'whsec_aiopen_r2_test');
  const toleranceSeconds = envInt(eng.env, 'WEBHOOK_TOLERANCE_SECONDS', 300);
  const verification = verifyWebhookSignature(opts.signature ?? undefined, opts.rawBody, secret, {
    toleranceSeconds,
  });
  if (!verification.valid) {
    eng.inc('webhook_events_total', 'checkout', { service: 'checkout', result: 'invalid_signature' }, 1);
    eng.log('checkout', 'warn', 'payment webhook rejected: invalid signature', {
      correlation_id: opts.correlationId,
      route: opts.route ?? '/api/payments/webhook',
      fields: {
        reason: verification.reason,
        has_signature: Boolean(opts.signature),
      },
    });
    throw new AppError(401, 'UNAUTHORIZED', 'Invalid webhook signature');
  }

  let json: unknown;
  try {
    json = JSON.parse(opts.rawBody);
  } catch {
    throw new AppError(400, 'VALIDATION_ERROR', 'Malformed JSON body');
  }
  const payload = WebhookPayloadSchema.parse(json) as unknown as WebhookPayload;
  const outcome = handlePaymentWebhook(eng, payload, opts.correlationId);
  eng.log('checkout', 'info', 'payment webhook handled', {
    correlation_id: opts.correlationId,
    order_id: payload.data.order_id,
    event_id: payload.id,
    route: opts.route ?? '/api/payments/webhook',
    fields: {
      event_id: payload.id,
      event_type: payload.type,
      order_id: payload.data.order_id,
      payment_id: payload.data.payment_id,
      duplicate: outcome.duplicate,
      ignored: outcome.ignored,
      order_status: outcome.order_status,
      action: outcome.action,
    },
  });
  return { status: 200, body: { received: true, ...outcome } };
}

// ---------------------------------------------------------------------------
// Reads and sweeper
// ---------------------------------------------------------------------------

export function getOrderForUser(eng: Engine, orderId: string, userId: string): Record<string, unknown> {
  const order = loadOrder(eng, orderId);
  if (!order) throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  if (order.user_id !== userId) {
    throw new AppError(403, 'FORBIDDEN', 'You do not have access to this order');
  }
  return getOrderTraceFromDb(eng.repo, orderId);
}

export function sweepDueOrders(eng: Engine, correlationId: string): void {
  const due = eng.repo.all<{ id: string }>(
    `SELECT id FROM orders
     WHERE (status IN ('CREATED', 'PAYMENT_PENDING') AND (payment_deadline <= ? OR payment_status IN ('SUCCEEDED', 'FAILED')))
        OR status = 'REFUND_PENDING'
     ORDER BY updated_at ASC
     LIMIT 100`,
    nowIso(),
  );
  for (const row of due) {
    try {
      const result = advanceOrder(eng, row.id, undefined, correlationId);
      if (result.action !== 'NOOP') {
        eng.log('checkout', 'info', 'order advanced by sweeper', {
          correlation_id: correlationId,
          order_id: row.id,
          fields: {
            order_id: row.id,
            order_status: result.order.status,
            action: result.action,
            via: 'sweeper',
          },
        });
      }
    } catch (err) {
      eng.inc(
        'saga_errors_total',
        'checkout',
        { service: 'checkout', reason: 'sweeper_advance_failed' },
        1,
      );
      eng.log('checkout', 'error', 'order advance failed in sweeper', {
        correlation_id: correlationId,
        order_id: row.id,
        fields: {
          order_id: row.id,
          via: 'sweeper',
          err: err instanceof Error ? err.message : String(err),
        },
      });
    }
  }
}

export function orderViewFor(row: OrderRow): Record<string, unknown> {
  return orderView(row);
}
