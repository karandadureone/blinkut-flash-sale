import { z } from 'zod';
import type { Engine } from './engine';
import { EVENT_TYPES, type EventEnvelope } from './events';
import { AppError, newId, nowIso } from './util';

const CONSUMER = 'notification-worker';

const OrderEventSchema = z.object({
  order_id: z.string().min(1),
  user_id: z.string().min(1),
  store_id: z.string().min(1),
  product_id: z.string().min(1),
  qty: z.number().int().positive(),
  amount_cents: z.number().int().min(0),
  currency: z.string().min(1),
  reservation_id: z.string().min(1),
  payment_id: z.string().nullable().optional(),
  order_version: z.number().int().min(1),
  order_status: z.string().min(1),
  reason: z.string().optional(),
  refund_id: z.string().nullable().optional(),
});

type NotificationType = 'ORDER_CONFIRMED' | 'PAYMENT_FAILED' | 'ORDER_CANCELLED' | 'ORDER_REFUNDED';

const EVENT_TO_NOTIFICATION: Record<
  string,
  { type: NotificationType; title: string; body: (d: z.infer<typeof OrderEventSchema>) => string }
> = {
  [EVENT_TYPES.ORDER_CONFIRMED]: {
    type: 'ORDER_CONFIRMED',
    title: 'Order confirmed',
    body: (d) =>
      `Your order ${d.order_id} for ${d.qty} item(s) is confirmed. Amount: ${(d.amount_cents / 100).toFixed(2)} ${d.currency}.`,
  },
  [EVENT_TYPES.ORDER_PAYMENT_FAILED]: {
    type: 'PAYMENT_FAILED',
    title: 'Payment failed',
    body: (d) =>
      `Payment for order ${d.order_id} failed (${d.reason ?? 'payment_failed'}). Your reserved stock was released.`,
  },
  [EVENT_TYPES.ORDER_CANCELLED]: {
    type: 'ORDER_CANCELLED',
    title: 'Order cancelled',
    body: (d) => `Order ${d.order_id} was cancelled (${d.reason ?? 'CANCELLED'}). No payment was captured.`,
  },
  [EVENT_TYPES.ORDER_REFUNDED]: {
    type: 'ORDER_REFUNDED',
    title: 'Order refunded',
    body: (d) =>
      `A refund of ${(d.amount_cents / 100).toFixed(2)} ${d.currency} was issued for order ${d.order_id} (refund ${d.refund_id ?? 'n/a'}).`,
  },
};

/** Apply an order event to the notification store. Caller owns the transaction. */
export function applyOrderNotification(eng: Engine, event: EventEnvelope): 'processed' | 'duplicate' {
  const mapping = EVENT_TO_NOTIFICATION[event.type];
  if (!mapping) throw new Error(`Unsupported order event type: ${event.type}`);
  const data = OrderEventSchema.parse(event.data);
  const already = eng.repo.get<{ event_id: string }>(
    'SELECT event_id FROM notification_processed_events WHERE consumer = ? AND event_id = ?',
    CONSUMER,
    event.id,
  );
  if (already) return 'duplicate';
  eng.repo.run(
    'INSERT INTO notification_processed_events (consumer, event_id, event_type) VALUES (?, ?, ?)',
    CONSUMER,
    event.id,
    event.type,
  );
  const notificationId = newId('ntf');
  const existing = eng.repo.get<{ id: string }>(
    'SELECT id FROM notifications WHERE order_id = ? AND type = ?',
    data.order_id,
    mapping.type,
  );
  let created = false;
  if (!existing) {
    eng.repo.run(
      `INSERT INTO notifications (id, order_id, user_id, type, channel, title, body, payload, created_at)
       VALUES (?, ?, ?, ?, 'log', ?, ?, ?, ?)`,
      notificationId,
      data.order_id,
      data.user_id,
      mapping.type,
      mapping.title,
      mapping.body(data),
      JSON.stringify({ event_id: event.id, event_type: event.type, data }),
      nowIso(),
    );
    created = true;
  }
  eng.log('notification', 'info', 'order notification processed', {
    correlation_id: event.correlation_id,
    order_id: data.order_id,
    event_id: event.id,
    fields: {
      event_id: event.id,
      event_type: event.type,
      order_id: data.order_id,
      user_id: data.user_id,
      notification_id: notificationId,
      notification_type: mapping.type,
      duplicate_notification: !created,
    },
  });
  if (created) {
    eng.inc('notifications_created_total', 'notification', { service: 'notification', type: mapping.type }, 1);
  }
  return 'processed';
}

export function handleListNotifications(
  eng: Engine,
  userId: string,
): { status: number; body: unknown } {
  const rows = eng.repo.all<{
    id: string;
    order_id: string;
    type: string;
    channel: string;
    title: string;
    body: string;
    created_at: string;
  }>(
    'SELECT id, order_id, type, channel, title, body, created_at FROM notifications WHERE user_id = ? ORDER BY created_at DESC LIMIT 100',
    userId,
  );
  return {
    status: 200,
    body: {
      notifications: rows.map((r) => ({
        id: r.id,
        order_id: r.order_id,
        type: r.type,
        channel: r.channel,
        title: r.title,
        body: r.body,
        created_at: r.created_at,
      })),
    },
  };
}

export function handleNotificationCount(eng: Engine, url: URL): { status: number; body: unknown } {
  const raw: Record<string, string | undefined> = {};
  for (const key of ['order_id', 'user_id', 'type']) {
    const v = url.searchParams.get(key);
    if (v !== null) raw[key] = v;
  }
  const query = z
    .object({
      order_id: z.string().min(1).optional(),
      user_id: z.string().min(1).optional(),
      type: z.string().min(1).optional(),
    })
    .parse(raw);
  const clauses: string[] = [];
  const params: unknown[] = [];
  if (query.order_id) {
    clauses.push('order_id = ?');
    params.push(query.order_id);
  }
  if (query.user_id) {
    clauses.push('user_id = ?');
    params.push(query.user_id);
  }
  if (query.type) {
    clauses.push('type = ?');
    params.push(query.type);
  }
  const where = clauses.length ? `WHERE ${clauses.join(' AND ')}` : '';
  const countRow = eng.repo.get<{ count: number }>(
    `SELECT count(*) AS count FROM notifications ${where}`,
    ...params,
  );
  const rows = eng.repo.all<{
    id: string;
    order_id: string;
    user_id: string;
    type: string;
    title: string;
    created_at: string;
  }>(
    `SELECT id, order_id, user_id, type, title, created_at FROM notifications ${where} ORDER BY created_at ASC LIMIT 200`,
    ...params,
  );
  return {
    status: 200,
    body: {
      count: Number(countRow?.count ?? 0),
      notifications: rows.map((r) => ({
        id: r.id,
        order_id: r.order_id,
        user_id: r.user_id,
        type: r.type,
        title: r.title,
        created_at: r.created_at,
      })),
    },
  };
}

export function handleNotificationsByOrder(eng: Engine, orderId: string): { status: number; body: unknown } {
  if (!orderId) throw new AppError(400, 'VALIDATION_ERROR', 'Request validation failed');
  const rows = eng.repo.all<{
    id: string;
    type: string;
    title: string;
    body: string;
    created_at: string;
  }>(
    'SELECT id, type, title, body, created_at FROM notifications WHERE order_id = ? ORDER BY created_at ASC',
    orderId,
  );
  if (rows.length === 0) throw new AppError(404, 'NOT_FOUND', 'No notifications for this order');
  return {
    status: 200,
    body: {
      order_id: orderId,
      count: rows.length,
      notifications: rows.map((r) => ({
        id: r.id,
        type: r.type,
        title: r.title,
        body: r.body,
        created_at: r.created_at,
      })),
    },
  };
}
