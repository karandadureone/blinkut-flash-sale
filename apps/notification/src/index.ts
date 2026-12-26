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
  domain,
  envInt,
  envStr,
  makeUserAuth,
  newId,
  requireInternal,
  requireUserId,
  runConsumer,
  runMigrations,
  startApp,
  withTransaction,
  type EventEnvelope,
} from '@blinkut/shared';
import { z } from 'zod';

const SERVICE = 'notification';
const CONSUMER = 'notification-worker';
const PORT = envInt('PORT', 3004);
const DATABASE_URL = envStr('DATABASE_URL', 'postgres://blinkut:blinkut@localhost:55432/notifications');
const KAFKA_BROKERS = envStr('KAFKA_BROKERS', 'localhost:59092');
const JWT_SECRET = envStr('JWT_SECRET', 'dev-jwt-secret-change-me');
const INTERNAL_TOKEN = envStr('INTERNAL_TOKEN', 'dev-internal-token-change-me');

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

const EVENT_TO_NOTIFICATION: Record<string, { type: NotificationType; title: string; body: (d: z.infer<typeof OrderEventSchema>) => string }> = {
  [EVENT_TYPES.ORDER_CONFIRMED]: {
    type: 'ORDER_CONFIRMED',
    title: 'Order confirmed',
    body: (d) => `Your order ${d.order_id} for ${d.qty} item(s) is confirmed. Amount: ${(d.amount_cents / 100).toFixed(2)} ${d.currency}.`,
  },
  [EVENT_TYPES.ORDER_PAYMENT_FAILED]: {
    type: 'PAYMENT_FAILED',
    title: 'Payment failed',
    body: (d) => `Payment for order ${d.order_id} failed (${d.reason ?? 'payment_failed'}). Your reserved stock was released.`,
  },
  [EVENT_TYPES.ORDER_CANCELLED]: {
    type: 'ORDER_CANCELLED',
    title: 'Order cancelled',
    body: (d) => `Order ${d.order_id} was cancelled (${d.reason ?? 'CANCELLED'}). No payment was captured.`,
  },
  [EVENT_TYPES.ORDER_REFUNDED]: {
    type: 'ORDER_REFUNDED',
    title: 'Order refunded',
    body: (d) => `A refund of ${(d.amount_cents / 100).toFixed(2)} ${d.currency} was issued for order ${d.order_id} (refund ${d.refund_id ?? 'n/a'}).`,
  },
};

async function main(): Promise<void> {
  const log = createLogger(SERVICE);
  const pool = createPool(SERVICE, DATABASE_URL, envInt('DB_POOL_MAX', 10));
  const applied = await runMigrations(pool, fileURLToPath(new URL('../migrations', import.meta.url)));
  log.info({ migrations: applied }, 'migrations applied');

  const kafka = createKafka('notification-service', KAFKA_BROKERS);
  const producer = await createProducer(kafka);

  const consumer = await runConsumer({
    kafka,
    groupId: CONSUMER,
    topic: TOPICS.ORDERS,
    service: SERVICE,
    logger: log,
    producer,
    maxAttempts: envInt('CONSUMER_MAX_ATTEMPTS', 3),
    retryBackoffMs: envInt('CONSUMER_RETRY_BACKOFF_MS', 150),
    handler: async (event: EventEnvelope) => {
      const mapping = EVENT_TO_NOTIFICATION[event.type];
      if (!mapping) throw new Error(`Unsupported order event type: ${event.type}`);
      const data = OrderEventSchema.parse(event.data);
      const notificationId = newId('ntf');

      const result = await withTransaction(pool, async (client) => {
        const inbox = await client.query(
          `INSERT INTO processed_events (consumer, event_id, event_type)
           VALUES ($1, $2, $3)
           ON CONFLICT (consumer, event_id) DO NOTHING
           RETURNING event_id`,
          [CONSUMER, event.id, event.type],
        );
        if ((inbox.rowCount ?? 0) === 0) return 'duplicate' as const;

        const ins = await client.query<{ id: string }>(
          `INSERT INTO notifications (id, order_id, user_id, type, channel, title, body, payload)
           VALUES ($1, $2, $3, $4, 'log', $5, $6, $7::jsonb)
           ON CONFLICT (order_id, type) DO NOTHING
           RETURNING id`,
          [
            notificationId,
            data.order_id,
            data.user_id,
            mapping.type,
            mapping.title,
            mapping.body(data),
            JSON.stringify({ event_id: event.id, event_type: event.type, data }),
          ],
        );
        return ins.rows[0] ? ('created' as const) : ('exists' as const);
      });

      if (result === 'duplicate') return 'duplicate';
      log.info(
        {
          event_id: event.id,
          event_type: event.type,
          order_id: data.order_id,
          user_id: data.user_id,
          notification_id: notificationId,
          notification_type: mapping.type,
          duplicate_notification: result === 'exists',
        },
        'order notification processed',
      );
      if (result === 'created') domain.notifications.inc({ service: SERVICE, type: mapping.type });
      return 'processed';
    },
  });

  const app = createApp({
    service: SERVICE,
    readyCheck: async () => {
      await pool.query('SELECT 1');
      return true;
    },
  });
  const authenticate = makeUserAuth(JWT_SECRET);

  app.get('/api/notifications', { preHandler: authenticate }, async (request) => {
    const userId = requireUserId(request);
    const res = await pool.query(
      `SELECT id, order_id, type, channel, title, body, created_at
       FROM notifications WHERE user_id = $1 ORDER BY created_at DESC LIMIT 100`,
      [userId],
    );
    return {
      notifications: res.rows.map((r) => ({
        id: r.id,
        order_id: r.order_id,
        type: r.type,
        channel: r.channel,
        title: r.title,
        body: r.body,
        created_at: (r.created_at as Date).toISOString(),
      })),
    };
  });

  app.get('/internal/notifications/count', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    const query = z
      .object({ order_id: z.string().min(1).optional(), user_id: z.string().min(1).optional(), type: z.string().min(1).optional() })
      .parse(request.query);
    const clauses: string[] = [];
    const params: unknown[] = [];
    if (query.order_id) {
      params.push(query.order_id);
      clauses.push(`order_id = $${params.length}`);
    }
    if (query.user_id) {
      params.push(query.user_id);
      clauses.push(`user_id = $${params.length}`);
    }
    if (query.type) {
      params.push(query.type);
      clauses.push(`type = $${params.length}`);
    }
    const where = clauses.length ? `WHERE ${clauses.join(' AND ')}` : '';
    const count = await pool.query<{ count: number }>(`SELECT count(*)::int AS count FROM notifications ${where}`, params);
    const rows = await pool.query(
      `SELECT id, order_id, user_id, type, title, created_at FROM notifications ${where} ORDER BY created_at ASC LIMIT 200`,
      params,
    );
    return {
      count: count.rows[0]?.count ?? 0,
      notifications: rows.rows.map((r) => ({
        id: r.id,
        order_id: r.order_id,
        user_id: r.user_id,
        type: r.type,
        title: r.title,
        created_at: (r.created_at as Date).toISOString(),
      })),
    };
  });

  app.get('/internal/notifications/:orderId', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    const { orderId } = z.object({ orderId: z.string().min(1) }).parse(request.params);
    const res = await pool.query(
      `SELECT id, order_id, user_id, type, title, body, created_at FROM notifications WHERE order_id = $1 ORDER BY created_at ASC`,
      [orderId],
    );
    if ((res.rowCount ?? 0) === 0) throw new AppError(404, 'NOT_FOUND', 'No notifications for this order');
    return {
      order_id: orderId,
      count: res.rowCount,
      notifications: res.rows.map((r) => ({
        id: r.id,
        type: r.type,
        title: r.title,
        body: r.body,
        created_at: (r.created_at as Date).toISOString(),
      })),
    };
  });

  await startApp(app, PORT);
  app.log.info({ port: PORT }, 'notification service started');

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    app.log.info({ signal }, 'shutting down notification service');
    await consumer.disconnect().catch(() => undefined);
    await producer.disconnect().catch(() => undefined);
    await app.close().catch(() => undefined);
    await pool.end().catch(() => undefined);
    process.exit(0);
  };
  process.once('SIGTERM', () => void shutdown('SIGTERM'));
  process.once('SIGINT', () => void shutdown('SIGINT'));
}

main().catch((err) => {
  const log = createLogger(SERVICE);
  log.error({ err }, 'notification service failed to start');
  process.exit(1);
});
