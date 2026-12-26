import {
  AppError,
  CircuitBreaker,
  DependencyError,
  serviceRequest,
  type CircuitState,
} from '@blinkut/shared';

export interface ReservationInfo {
  id: string;
  user_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  status: 'RESERVED' | 'CONFIRMED' | 'RELEASED' | 'EXPIRED';
  order_id: string | null;
  expires_at: string;
  price_cents: number;
  currency: string;
  name: string;
  expired: boolean;
}

export interface InventoryOutcome {
  outcome: string;
  reservation?: {
    id: string;
    status: string;
    order_id: string | null;
    expires_at: string;
    release_reason?: string | null;
  };
}

export interface PaymentIntent {
  payment_id: string;
  order_id: string;
  status: string;
  amount_cents: number;
  currency: string;
}

export interface RefundResult {
  payment_id: string;
  order_id: string;
  refund_id: string;
  status: string;
  amount_cents: number;
  currency: string;
}

export interface CancelResult {
  payment_id: string;
  status: string;
  captured: boolean;
}

export interface SagaDeps {
  inventoryGetReservation: (reservationId: string) => Promise<ReservationInfo>;
  inventoryClaim: (reservationId: string, orderId: string, userId: string) => Promise<InventoryOutcome>;
  inventoryConfirm: (reservationId: string, orderId: string) => Promise<InventoryOutcome>;
  inventoryRelease: (reservationId: string, orderId: string, reason: string) => Promise<InventoryOutcome>;
  pspCreateIntent: (input: { order_id: string; amount_cents: number; currency: string; correlation_id?: string }) => Promise<PaymentIntent>;
  pspRefund: (paymentId: string, reason: string) => Promise<RefundResult>;
  pspCancel: (paymentId: string) => Promise<CancelResult>;
}

export function makeSagaDeps(opts: {
  inventoryUrl: string;
  pspUrl: string;
  internalToken: string;
  inventoryTimeoutMs: number;
  pspTimeoutMs: number;
  circuitFailureThreshold?: number;
  circuitOpenMs?: number;
  onCircuitTransition?: (state: CircuitState, previous: CircuitState, name: string) => void;
}): SagaDeps {
  // Each downstream dependency gets its own breaker so one failing dependency never blocks calls to the other,
  // and repeated timeouts/5xx fail fast (CIRCUIT_OPEN -> 503) instead of stacking up in-flight waits.
  const breakerOpts = {
    failureThreshold: opts.circuitFailureThreshold,
    openMs: opts.circuitOpenMs,
    onTransition: opts.onCircuitTransition,
  };
  const inventoryCircuit = new CircuitBreaker('inventory', breakerOpts);
  const pspCircuit = new CircuitBreaker('mock-psp', breakerOpts);

  const inv = async <T>(path: string, body?: unknown): Promise<T> =>
    serviceRequest<T>({
      dependency: 'inventory',
      baseUrl: opts.inventoryUrl,
      path,
      method: body === undefined ? 'GET' : 'POST',
      body,
      internalToken: opts.internalToken,
      timeoutMs: opts.inventoryTimeoutMs,
      circuitBreaker: inventoryCircuit,
    });

  const psp = async <T>(path: string, body: unknown, idempotencyKey?: string): Promise<T> =>
    serviceRequest<T>({
      dependency: 'mock-psp',
      baseUrl: opts.pspUrl,
      path,
      method: 'POST',
      body,
      internalToken: opts.internalToken,
      headers: idempotencyKey ? { 'idempotency-key': idempotencyKey } : undefined,
      timeoutMs: opts.pspTimeoutMs,
      circuitBreaker: pspCircuit,
    });

  return {
    async inventoryGetReservation(reservationId) {
      try {
        return await inv<ReservationInfo>(`/internal/reservations/${encodeURIComponent(reservationId)}`);
      } catch (err) {
        if (err instanceof DependencyError && err.statusCode === 404) {
          throw new AppError(404, 'RESERVATION_NOT_FOUND', 'Reservation not found');
        }
        throw err;
      }
    },
    inventoryClaim(reservationId, orderId, userId) {
      return inv<InventoryOutcome>(`/internal/reservations/${encodeURIComponent(reservationId)}/claim`, {
        order_id: orderId,
        user_id: userId,
      });
    },
    inventoryConfirm(reservationId, orderId) {
      return inv<InventoryOutcome>(`/internal/reservations/${encodeURIComponent(reservationId)}/confirm`, {
        order_id: orderId,
      });
    },
    inventoryRelease(reservationId, orderId, reason) {
      return inv<InventoryOutcome>(`/internal/reservations/${encodeURIComponent(reservationId)}/release`, {
        order_id: orderId,
        reason,
      });
    },
    async pspCreateIntent(input) {
      try {
        return await psp<PaymentIntent>(
          '/internal/payment_intents',
          {
            order_id: input.order_id,
            amount_cents: input.amount_cents,
            currency: input.currency,
            correlation_id: input.correlation_id,
          },
          input.order_id,
        );
      } catch (err) {
        if (err instanceof DependencyError && err.statusCode === 409) {
          throw new AppError(409, 'IDEMPOTENCY_CONFLICT', 'PSP reported an idempotency conflict for this order');
        }
        throw err;
      }
    },
    pspRefund(paymentId, reason) {
      return psp<RefundResult>(`/internal/payments/${encodeURIComponent(paymentId)}/refund`, { reason });
    },
    pspCancel(paymentId) {
      return psp<CancelResult>(`/internal/payments/${encodeURIComponent(paymentId)}/cancel`, {});
    },
  };
}
