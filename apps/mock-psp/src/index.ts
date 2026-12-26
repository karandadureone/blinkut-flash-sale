import { fileURLToPath } from 'node:url';
import {
  AppError,
  createApp,
  createLogger,
  createPool,
  domain,
  envBool,
  envFloat,
  envInt,
  envStr,
  fnv1a,
  getCorrelationId,
  headerString,
  requireInternal,
  runMigrations,
  runWithCorrelation,
  signWebhook,
  sleep,
  startApp,
  withTransaction,
  type EventEnvelope,
} from '@blinkut/shared';
import type { Pool } from 'pg';
import { z } from 'zod';

const SERVICE = 'mock-psp';
const PORT = envInt('PORT', 3006);
const DATABASE_URL = envStr('DATABASE_URL', 'postgres://blinkut:blinkut@localhost:55432/psp');
const INTERNAL_TOKEN = envStr('INTERNAL_TOKEN', 'dev-internal-token-change-me');
const WEBHOOK_SECRET = envStr('PAYMENT_WEBHOOK_SECRET', 'whsec_aiopen_r2_test');
const CHECKOUT_WEBHOOK_URL = envStr('CHECKOUT_WEBHOOK_URL', 'http://checkout:3003/api/payments/webhook');
const FAILURE_RATE = envFloat('MOCK_PSP_FAILURE_RATE', 0.15);
const FORCE_OUTCOME = envStr('MOCK_PSP_FORCE_OUTCOME', 'random'); // random | success | failure
const MIN_DELAY_MS = envInt('MOCK_PSP_MIN_DELAY_MS', 500);
const MAX_DELAY_MS = envInt('MOCK_PSP_MAX_DELAY_MS', 3000);
const POLL_MS = envInt('MOCK_PSP_POLL_MS', 100);
const WEBHOOK_TIMEOUT_MS = envInt('MOCK_PSP_WEBHOOK_TIMEOUT_MS', 3000);
const MAX_DELIVERY_ATTEMPTS = envInt('MOCK_PSP_MAX_DELIVERY_ATTEMPTS', 12);
const EVAL_MODE = envBool('EVAL_MODE', false);

// Mutable simulator knobs; tests can adjust them live through the internal (non-public) test hook.
const pspConfig = {
  failureRate: FAILURE_RATE,
  forceOutcome: FORCE_OUTCOME,
  minDelayMs: MIN_DELAY_MS,
  maxDelayMs: MAX_DELAY_MS,
};

function pspConfigView() {
  return {
    failure_rate: pspConfig.failureRate,
    force_outcome: pspConfig.forceOutcome,
    min_delay_ms: pspConfig.minDelayMs,
    max_delay_ms: pspConfig.maxDelayMs,
  };
}

interface IntentRow {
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
  created_at: Date;
  updated_at: Date;
}

interface DeliveryRow {
  id: string;
  event_id: string;
  payment_id: string;
  order_id: string;
  type: 'payment.succeeded' | 'payment.failed';
  data: Record<string, unknown>;
  attempts: number;
  next_attempt_at: Date;
  delivered_at: Date | null;
  canceled: boolean;
  last_error: string | null;
  created_at: Date;
}

const IntentBody = z.object({
  order_id: z.string().min(1).max(128),
  amount_cents: z.number().int().min(0),
  currency: z.string().min(3).max(3),
  correlation_id: z.string().max(128).optional(),
});

function intentView(row: IntentRow) {
  return {
    payment_id: row.id,
    order_id: row.order_id,
    status: row.status,
    amount_cents: row.amount_cents,
    currency: row.currency,
  };
}

async function main(): Promise<void> {
  const log = createLogger(SERVICE);
  const pool = createPool(SERVICE, DATABASE_URL, envInt('DB_POOL_MAX', 10));
  const applied = await runMigrations(pool, fileURLToPath(new URL('../migrations', import.meta.url)));
  log.info({ migrations: applied }, 'migrations applied');

  function chooseOutcome(orderId: string): { outcome: 'succeeded' | 'failed'; failureCode: string | null } {
    if (pspConfig.forceOutcome === 'success') return { outcome: 'succeeded', failureCode: null };
    if (pspConfig.forceOutcome === 'failure') return { outcome: 'failed', failureCode: 'card_declined' };
    const bucket = fnv1a(orderId) % 10_000;
    if (bucket < Math.round(pspConfig.failureRate * 10_000)) {
      const codes = ['card_declined', 'insufficient_funds', 'issuer_unavailable'];
      return { outcome: 'failed', failureCode: codes[bucket % codes.length]! };
    }
    return { outcome: 'succeeded', failureCode: null };
  }

  const app = createApp({
    service: SERVICE,
    readyCheck: async () => {
      await pool.query('SELECT 1');
      return true;
    },
  });

  // Gated test hook: deterministic outcomes/delays for e2e tests (internal network only, token-protected).
  app.get('/internal/test/config', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    if (!EVAL_MODE) throw new AppError(404, 'NOT_FOUND', 'Not found');
    return pspConfigView();
  });

  app.post('/internal/test/config', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    if (!EVAL_MODE) throw new AppError(404, 'NOT_FOUND', 'Not found');
    const body = z
      .object({
        force_outcome: z.enum(['random', 'success', 'failure']).optional(),
        failure_rate: z.number().min(0).max(1).optional(),
        min_delay_ms: z.number().int().min(0).max(600_000).optional(),
        max_delay_ms: z.number().int().min(0).max(600_000).optional(),
      })
      .parse(request.body ?? {});
    if (body.force_outcome !== undefined) pspConfig.forceOutcome = body.force_outcome;
    if (body.failure_rate !== undefined) pspConfig.failureRate = body.failure_rate;
    if (body.min_delay_ms !== undefined) pspConfig.minDelayMs = body.min_delay_ms;
    if (body.max_delay_ms !== undefined) pspConfig.maxDelayMs = body.max_delay_ms;
    request.log.info(pspConfigView(), 'mock PSP test config updated');
    return pspConfigView();
  });

  app.post('/internal/payment_intents', async (request, reply) => {
    requireInternal(request, INTERNAL_TOKEN);
    const body = IntentBody.parse(request.body);
    const idempotencyKey = headerString(request, 'idempotency-key') ?? body.order_id;
    const correlationId = body.correlation_id ?? getCorrelationId() ?? String(request.id);

    const result = await withTransaction(pool, async (client) => {
      await client.query("SELECT pg_advisory_xact_lock(hashtext('psp-intent'), hashtext($1))", [body.order_id]);
      const existing = await client.query<IntentRow>('SELECT * FROM payment_intents WHERE order_id = $1', [body.order_id]);
      if (existing.rows[0]) {
        await client.query('UPDATE payment_intents SET correlation_id = $2 WHERE id = $1 AND correlation_id = $3', [
          existing.rows[0].id,
          correlationId,
          'internal',
        ]);
        return { row: existing.rows[0], created: false };
      }
      const keyUsed = await client.query<IntentRow>('SELECT * FROM payment_intents WHERE idempotency_key = $1', [
        idempotencyKey,
      ]);
      if (keyUsed.rows[0]) {
        if (keyUsed.rows[0].order_id !== body.order_id) {
          throw new AppError(409, 'IDEMPOTENCY_CONFLICT', 'Idempotency-Key already used for another order');
        }
        return { row: keyUsed.rows[0], created: false };
      }

      const paymentId = `pay_${crypto.randomUUID()}`;
      const { outcome, failureCode } = chooseOutcome(body.order_id);
      const inserted = await client.query<IntentRow>(
        `INSERT INTO payment_intents (id, order_id, idempotency_key, amount_cents, currency, outcome, status, failure_code, correlation_id)
         VALUES ($1, $2, $3, $4, $5, $6, 'processing', $7, $8)
         RETURNING *`,
        [paymentId, body.order_id, idempotencyKey, body.amount_cents, body.currency, outcome, failureCode, correlationId],
      );
      const row = inserted.rows[0]!;
      const delay =
        pspConfig.minDelayMs +
        Math.floor(Math.random() * Math.max(1, Math.max(pspConfig.maxDelayMs, pspConfig.minDelayMs) - pspConfig.minDelayMs + 1));
      const dueAt = new Date(Date.now() + delay);
      const eventType = outcome === 'succeeded' ? 'payment.succeeded' : 'payment.failed';
      const eventData: Record<string, unknown> = {
        payment_id: paymentId,
        order_id: body.order_id,
        amount_cents: body.amount_cents,
        currency: body.currency,
        ...(failureCode ? { failure_code: failureCode } : {}),
      };
      await client.query(
        `INSERT INTO webhook_deliveries (event_id, payment_id, order_id, type, data, next_attempt_at)
         VALUES ($1, $2, $3, $4, $5::jsonb, $6)`,
        [`evt_psp_${crypto.randomUUID()}`, paymentId, body.order_id, eventType, JSON.stringify(eventData), dueAt],
      );
      domain.pspIntents.inc({ service: SERVICE, outcome });
      return { row, created: true };
    });

    if (result.created) {
      request.log.info(
        { payment_id: result.row.id, order_id: result.row.order_id, outcome: result.row.outcome },
        'payment intent created (simulated outcome)',
      );
    }
    return reply.code(result.created ? 201 : 200).send(intentView(result.row));
  });

  app.post('/internal/payments/:id/cancel', async (request) => {
    requireInternal(request, INTERNAL_TOKEN);
    const { id } = z.object({ id: z.string().min(1) }).parse(request.params);
    return withTransaction(pool, async (client) => {
      const sel = await client.query<IntentRow>('SELECT * FROM payment_intents WHERE id = $1 FOR UPDATE', [id]);
      const intent = sel.rows[0];
      if (!intent) throw new AppError(404, 'UNKNOWN_PAYMENT', 'Payment intent not found');
      if (intent.status === 'processing') {
        const upd = await client.query<IntentRow>(
          "UPDATE payment_intents SET status = 'canceled', updated_at = now() WHERE id = $1 RETURNING *",
          [id],
        );
        await client.query(
          'UPDATE webhook_deliveries SET canceled = true WHERE payment_id = $1 AND delivered_at IS NULL',
          [id],
        );
        request.log.info({ payment_id: id, order_id: intent.order_id }, 'payment intent canceled before capture');
        return { payment_id: id, status: 'canceled', captured: false };
      }
      if (intent.status === 'succeeded') return { payment_id: id, status: 'succeeded', captured: true };
      if (intent.status === 'failed') return { payment_id: id, status: 'failed', captured: false };
      if (intent.status === 'refunded') return { payment_id: id, status: 'refunded', captured: false };
      return { payment_id: id, status: 'canceled', captured: false };
    });
  });

  app.post('/internal/payments/:id/refund', async (request, reply) => {
    requireInternal(request, INTERNAL_TOKEN);
    const { id } = z.object({ id: z.string().min(1) }).parse(request.params);
    z.object({ reason: z.string().max(255).optional() }).parse(request.body ?? {});
    const result = await withTransaction(pool, async (client) => {
      const sel = await client.query<IntentRow>('SELECT * FROM payment_intents WHERE id = $1 FOR UPDATE', [id]);
      const intent = sel.rows[0];
      if (!intent) throw new AppError(404, 'UNKNOWN_PAYMENT', 'Payment intent not found');
      if (intent.status === 'refunded') return { row: intent, replayed: true };
      // A payment can be refunded when it captured (succeeded) or when checkout canceled the
      // intent before capture but the simulated outcome was a success (late-success webhook path).
      const refundable = intent.status === 'succeeded' || (intent.status === 'canceled' && intent.outcome === 'succeeded');
      if (!refundable) {
        throw new AppError(409, 'NOT_REFUNDABLE', `Payment in status ${intent.status} cannot be refunded`, {
          details: { status: intent.status },
        });
      }
      const refundId = `re_${crypto.randomUUID()}`;
      const upd = await client.query<IntentRow>(
        "UPDATE payment_intents SET status = 'refunded', refund_id = $2, updated_at = now() WHERE id = $1 RETURNING *",
        [id, refundId],
      );
      return { row: upd.rows[0]!, replayed: false };
    });
    request.log.info({ payment_id: id, order_id: result.row.order_id, refund_id: result.row.refund_id }, 'payment refunded');
    return reply.code(result.replayed ? 200 : 201).send({
      payment_id: id,
      order_id: result.row.order_id,
      refund_id: result.row.refund_id,
      status: 'refunded',
      amount_cents: result.row.amount_cents,
      currency: result.row.currency,
    });
  });

  // ---- Webhook delivery worker ----
  let stopped = false;
  let running = false;
  let inFlight: Promise<void> | null = null;

  async function deliverDue(): Promise<void> {
    const due = await pool.query<DeliveryRow>(
      `SELECT id::text AS id, event_id, payment_id, order_id, type, data, attempts, next_attempt_at,
              delivered_at, canceled, last_error, created_at
       FROM webhook_deliveries
       WHERE delivered_at IS NULL AND canceled = false AND next_attempt_at <= now()
       ORDER BY id ASC
       LIMIT 20`,
    );
    for (const delivery of due.rows) {
      const intentRes = await pool.query<IntentRow>('SELECT * FROM payment_intents WHERE id = $1', [delivery.payment_id]);
      const intent = intentRes.rows[0];
      if (!intent) continue;
      await runWithCorrelation(intent.correlation_id, async () => {
        try {
          if (intent.status === 'canceled' || intent.status === 'refunded') {
            await pool.query('UPDATE webhook_deliveries SET canceled = true WHERE id = $1', [delivery.id]);
            return;
          }
          // Capture / fail the intent atomically before the webhook leaves. A concurrent cancel either
          // wins first (delivery is canceled) or sees a captured payment and lets checkout confirm/refund it.
          if (intent.status === 'processing') {
            const nextStatus = intent.outcome === 'succeeded' ? 'succeeded' : 'failed';
            await pool.query(
              "UPDATE payment_intents SET status = $2, updated_at = now() WHERE id = $1 AND status = 'processing'",
              [intent.id, nextStatus],
            );
          }
          const freshRes = await pool.query<IntentRow>('SELECT * FROM payment_intents WHERE id = $1', [intent.id]);
          const fresh = freshRes.rows[0]!;
          if (fresh.status === 'canceled' || fresh.status === 'refunded') {
            await pool.query('UPDATE webhook_deliveries SET canceled = true WHERE id = $1', [delivery.id]);
            return;
          }
          const envelope: EventEnvelope<Record<string, unknown>> = {
            id: delivery.event_id,
            type: delivery.type,
            occurred_at: delivery.created_at.toISOString(),
            producer: 'mock-psp',
            correlation_id: fresh.correlation_id,
            causation_id: fresh.order_id,
            data: delivery.data,
          };
          const rawBody = JSON.stringify(envelope);
          const signature = signWebhook(WEBHOOK_SECRET, rawBody);
          let ok = false;
          let errorMessage: string | undefined;
          try {
            const resp = await fetch(CHECKOUT_WEBHOOK_URL, {
              method: 'POST',
              headers: {
                'content-type': 'application/json',
                'x-signature': signature,
                'x-correlation-id': fresh.correlation_id,
              },
              body: rawBody,
              signal: AbortSignal.timeout(WEBHOOK_TIMEOUT_MS),
            });
            ok = resp.ok;
            if (!ok) errorMessage = `checkout webhook HTTP ${resp.status}`;
          } catch (err) {
            errorMessage = err instanceof Error ? err.message : String(err);
          }
          if (ok) {
            await pool.query(
              'UPDATE webhook_deliveries SET delivered_at = now(), attempts = attempts + 1, last_error = NULL WHERE id = $1',
              [delivery.id],
            );
            domain.pspWebhookDeliveries.inc({ service: SERVICE, result: 'delivered' });
            log.info(
              { payment_id: fresh.id, order_id: fresh.order_id, event_id: delivery.event_id, event_type: delivery.type },
              'webhook delivered',
            );
          } else {
            const attempts = delivery.attempts + 1;
            const backoffMs = Math.min(30_000, 500 * 2 ** Math.min(attempts, 6));
            await pool.query(
              `UPDATE webhook_deliveries
               SET attempts = $2, last_error = $3, next_attempt_at = now() + ($4 || ' milliseconds')::interval
               WHERE id = $1`,
              [delivery.id, attempts, errorMessage ?? 'delivery failed', String(backoffMs)],
            );
            domain.pspWebhookDeliveries.inc({ service: SERVICE, result: 'retry' });
            log.warn(
              { payment_id: fresh.id, order_id: fresh.order_id, event_id: delivery.event_id, attempts, error: errorMessage, backoff_ms: backoffMs },
              'webhook delivery failed; will retry',
            );
          }
        } catch (err) {
          domain.pspWebhookDeliveries.inc({ service: SERVICE, result: 'error' });
          log.error({ err, delivery_id: delivery.id, payment_id: delivery.payment_id }, 'webhook delivery worker error');
        }
      });
    }
  }

  async function loop(): Promise<void> {
    if (stopped || running) return;
    running = true;
    try {
      inFlight = deliverDue();
      await inFlight;
    } catch (err) {
      log.error({ err }, 'mock-psp delivery loop failed');
    } finally {
      running = false;
      inFlight = null;
      if (!stopped) setTimeout(() => void loop(), POLL_MS);
    }
  }

  log.info(
    {
      ...pspConfigView(),
      webhook_url: CHECKOUT_WEBHOOK_URL,
      eval_mode: EVAL_MODE,
    },
    'mock PSP configured',
  );
  void loop();
  await startApp(app, PORT);

  const shutdown = async (signal: string) => {
    if (stopped) return;
    stopped = true;
    app.log.info({ signal }, 'shutting down mock-psp');
    if (inFlight) await inFlight.catch(() => undefined);
    await sleep(20);
    await app.close().catch(() => undefined);
    await pool.end().catch(() => undefined);
    process.exit(0);
  };
  process.once('SIGTERM', () => void shutdown('SIGTERM'));
  process.once('SIGINT', () => void shutdown('SIGINT'));
}

main().catch((err) => {
  const log = createLogger(SERVICE);
  log.error({ err }, 'mock-psp failed to start');
  process.exit(1);
});
