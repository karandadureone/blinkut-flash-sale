import { newId, newCorrelationId, nowIso } from './util';

export const TOPICS = {
  INVENTORY: 'inventory.events',
  ORDERS: 'order.events',
  INVENTORY_DLQ: 'inventory.events.dlq',
  ORDERS_DLQ: 'order.events.dlq',
} as const;

export const EVENT_TYPES = {
  PRODUCT_SEEDED: 'inventory.product.seeded.v1',
  STOCK_RESERVED: 'inventory.stock.reserved.v1',
  STOCK_CONFIRMED: 'inventory.stock.confirmed.v1',
  STOCK_RELEASED: 'inventory.stock.released.v1',
  ORDER_CONFIRMED: 'order.confirmed.v1',
  ORDER_PAYMENT_FAILED: 'order.payment_failed.v1',
  ORDER_CANCELLED: 'order.cancelled.v1',
  ORDER_REFUNDED: 'order.refunded.v1',
} as const;

export interface EventEnvelope<T = unknown> {
  id: string;
  type: string;
  occurred_at: string;
  producer: string;
  correlation_id: string;
  causation_id: string;
  data: T;
}

export interface StockCounters {
  on_hand: number;
  reserved: number;
  sold: number;
  available: number;
  stock_version: number;
}

export interface ProductInfo {
  name: string;
  price_cents: number;
  currency: string;
}

export interface StockRow {
  store_id: string;
  product_id: string;
  name: string;
  price_cents: number;
  currency: string;
  on_hand: number;
  reserved: number;
  sold: number;
  version: number | string;
  epoch: number | string;
  updated_at: string;
}

export interface ReservationRow {
  id: string;
  user_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  status: 'RESERVED' | 'CONFIRMED' | 'RELEASED' | 'EXPIRED';
  order_id: string | null;
  expires_at: string;
  created_at: string;
  updated_at: string;
  release_reason?: string | null;
}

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
  version: number | string;
  payment_deadline: string;
  created_at: string;
  updated_at: string;
  confirmed_at: string | null;
}

export interface PspIntentRow {
  id: string;
  order_id: string;
  idempotency_key: string;
  amount_cents: number;
  currency: string;
  outcome: 'succeeded' | 'failed';
  status: 'processing' | 'succeeded' | 'failed' | 'canceled' | 'refunded';
  failure_code: string | null;
  refund_id: string | null;
  correlation_id: string;
  created_at: string;
  updated_at: string;
}

export interface WebhookDeliveryRow {
  id: number;
  event_id: string;
  payment_id: string;
  order_id: string;
  type: 'payment.succeeded' | 'payment.failed';
  data: string;
  attempts: number;
  next_attempt_at: string;
  delivered_at: string | null;
  canceled: number | boolean;
  last_error: string | null;
  created_at: string;
}

export function availableOf(onHand: number, reserved: number, sold: number): number {
  return onHand - reserved - sold;
}

export function countersOf(stock: StockRow): StockCounters {
  return {
    on_hand: Number(stock.on_hand),
    reserved: Number(stock.reserved),
    sold: Number(stock.sold),
    available: availableOf(Number(stock.on_hand), Number(stock.reserved), Number(stock.sold)),
    stock_version: Number(stock.version),
  };
}

export function makeEvent<T>(
  type: string,
  data: T,
  opts: { producer?: string; correlationId?: string; causationId?: string; id?: string } = {},
): EventEnvelope<T> {
  return {
    id: opts.id ?? newId('evt'),
    type,
    occurred_at: nowIso(),
    producer: opts.producer ?? 'worker',
    correlation_id: opts.correlationId ?? newCorrelationId(),
    causation_id: opts.causationId ?? opts.correlationId ?? 'direct',
    data,
  };
}

export function productOf(stock: StockRow): ProductInfo {
  return { name: stock.name, price_cents: Number(stock.price_cents), currency: stock.currency };
}

export function dlqTopicFor(topic: string): string {
  return topic === TOPICS.ORDERS ? TOPICS.ORDERS_DLQ : TOPICS.INVENTORY_DLQ;
}
