import { randomUUID } from 'node:crypto';
import { newCorrelationId } from './correlation';

export const TOPICS = {
  INVENTORY: 'inventory.events',
  ORDERS: 'order.events',
  INVENTORY_DLQ: 'inventory.events.dlq',
  ORDERS_DLQ: 'order.events.dlq',
} as const;

export type TopicName = (typeof TOPICS)[keyof typeof TOPICS];

export interface TopicConfig {
  topic: string;
  numPartitions: number;
  replicationFactor: number;
  configEntries: Array<{ name: string; value: string }>;
}

// 7-day retention keeps events available for projection rebuilds / replay; compacting is not used because
// consumers rely on version guards and inbox tables for idempotency.
const RETENTION_7D = [{ name: 'retention.ms', value: '604800000' }];

export const TOPIC_CONFIGS: TopicConfig[] = [
  { topic: TOPICS.INVENTORY, numPartitions: 12, replicationFactor: 1, configEntries: RETENTION_7D },
  { topic: TOPICS.ORDERS, numPartitions: 12, replicationFactor: 1, configEntries: RETENTION_7D },
  { topic: TOPICS.INVENTORY_DLQ, numPartitions: 3, replicationFactor: 1, configEntries: RETENTION_7D },
  { topic: TOPICS.ORDERS_DLQ, numPartitions: 3, replicationFactor: 1, configEntries: RETENTION_7D },
];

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

export type EventType = (typeof EVENT_TYPES)[keyof typeof EVENT_TYPES];

export interface EventEnvelope<T = unknown> {
  id: string;
  type: EventType | string;
  occurred_at: string;
  producer: string;
  correlation_id: string;
  causation_id: string;
  data: T;
}

export interface ProductInfo {
  name: string;
  price_cents: number;
  currency: string;
}

export interface StockCounters {
  on_hand: number;
  reserved: number;
  sold: number;
  available: number;
  stock_version: number;
}

export interface InventoryProductSeededData extends StockCounters {
  store_id: string;
  product_id: string;
  product: ProductInfo;
}

export interface InventoryStockEventData extends StockCounters {
  store_id: string;
  product_id: string;
  product: ProductInfo;
  reservation_id: string;
  user_id: string;
  qty: number;
  expires_at: string;
  order_id?: string | null;
  reason?: string;
  reservation_status?: 'CONFIRMED' | 'RELEASED' | 'EXPIRED';
}

export interface OrderEventData {
  order_id: string;
  user_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  amount_cents: number;
  currency: string;
  reservation_id: string;
  payment_id: string | null;
  order_version: number;
  order_status: 'CONFIRMED' | 'PAYMENT_FAILED' | 'CANCELLED' | 'REFUNDED';
  reason?: string;
  refund_id?: string | null;
}

export interface DlqRecord {
  original_topic: string;
  original_key: string | null;
  original_event: unknown;
  consumer: string;
  error: string;
  attempts: number;
  failed_at: string;
}

export function newId(prefix: string): string {
  return `${prefix}_${randomUUID()}`;
}

export function eventTopic(type: string): string {
  return type.startsWith('inventory.') ? TOPICS.INVENTORY : TOPICS.ORDERS;
}

export function dlqTopicFor(topic: string): string {
  return topic === TOPICS.ORDERS ? TOPICS.ORDERS_DLQ : TOPICS.INVENTORY_DLQ;
}

export function makeEvent<T>(
  type: EventType | string,
  data: T,
  opts: { producer?: string; correlationId?: string; causationId?: string; id?: string } = {},
): EventEnvelope<T> {
  return {
    id: opts.id ?? newId('evt'),
    type,
    occurred_at: new Date().toISOString(),
    producer: opts.producer ?? 'unknown',
    correlation_id: opts.correlationId ?? newCorrelationId(),
    causation_id: opts.causationId ?? 'direct',
    data,
  };
}

export function parseEvent(raw: string | Buffer): EventEnvelope {
  const text = Buffer.isBuffer(raw) ? raw.toString('utf8') : raw;
  const parsed = JSON.parse(text) as Partial<EventEnvelope>;
  if (!parsed || typeof parsed !== 'object') throw new Error('Event is not an object');
  if (typeof parsed.id !== 'string' || !parsed.id) throw new Error('Event id missing');
  if (typeof parsed.type !== 'string' || !parsed.type) throw new Error('Event type missing');
  if (!parsed.data || typeof parsed.data !== 'object') throw new Error('Event data missing');
  return parsed as EventEnvelope;
}

export function availableOf(onHand: number, reserved: number, sold: number): number {
  return onHand - reserved - sold;
}
