import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import type { Engine } from './engine';
import type { PspIntentRow, WebhookDeliveryRow } from './events';
import {
  AppError,
  envBool,
  envFloat,
  envInt,
  envStr,
  errorToResponse,
  fnv1a,
  headerString,
  newId,
  nowIso,
  signWebhook,
} from './util';
import { parseJson } from './inventory';
import { processPaymentWebhook } from './checkout';

export interface PspConfig {
  failureRate: number;
  forceOutcome: 'random' | 'success' | 'failure';
  minDelayMs: number;
  maxDelayMs: number;
}

export function pspConfigView(config: PspConfig): Record<string, unknown> {
  return {
    failure_rate: config.failureRate,
    force_outcome: config.forceOutcome,
    min_delay_ms: config.minDelayMs,
    max_delay_ms: config.maxDelayMs,
  };
}

function defaultsFor(env: Engine['env']): PspConfig {
  const rawForce = envStr(env, 'MOCK_PSP_FORCE_OUTCOME', 'random');
  const forceOutcome: PspConfig['forceOutcome'] =
    rawForce === 'success' || rawForce === 'failure' ? rawForce : 'random';
  return {
    failureRate: envFloat(env, 'MOCK_PSP_FAILURE_RATE', 0.15),
    forceOutcome,
    minDelayMs: envInt(env, 'MOCK_PSP_MIN_DELAY_MS', 500),
    maxDelayMs: envInt(env, 'MOCK_PSP_MAX_DELAY_MS', 3000),
  };
}

export function loadPspConfig(eng: Engine): PspConfig {
  const defaults = defaultsFor(eng.env);
  const rows = eng.repo.all<{ key: string; value: string }>('SELECT key, value FROM psp_config');
  const map = new Map(rows.map((r) => [r.key, r.value]));
  const seed: Record<string, string> = {
    force_outcome: defaults.forceOutcome,
    failure_rate: String(defaults.failureRate),
    min_delay_ms: String(defaults.minDelayMs),
    max_delay_ms: String(defaults.maxDelayMs),
  };
  for (const [key, value] of Object.entries(seed)) {
    if (!map.has(key)) {
      eng.repo.run(
        'INSERT INTO psp_config (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value',
        key,
        value,
      );
      map.set(key, value);
    }
  }
  const rawForce = map.get('force_outcome') ?? defaults.forceOutcome;
  const forceOutcome: PspConfig['forceOutcome'] =
    rawForce === 'success' || rawForce === 'failure' ? rawForce : 'random';
  const failureRate = Number(map.get('failure_rate'));
  const minDelayMs = Number(map.get('min_delay_ms'));
  const maxDelayMs = Number(map.get('max_delay_ms'));
  return {
    forceOutcome,
    failureRate: Number.isFinite(failureRate) ? failureRate : defaults.failureRate,
    minDelayMs: Number.isFinite(minDelayMs) ? minDelayMs : defaults.minDelayMs,
    maxDelayMs: Number.isFinite(maxDelayMs) ? maxDelayMs : defaults.maxDelayMs,
  };
}

export function savePspConfig(
  eng: Engine,
  patch: Partial<{ force_outcome: PspConfig['forceOutcome']; failure_rate: number; min_delay_ms: number; max_delay_ms: number }>,
): PspConfig {
  const current = loadPspConfig(eng);
  const next: PspConfig = {
    forceOutcome: patch.force_outcome ?? current.forceOutcome,
    failureRate: patch.failure_rate ?? current.failureRate,
    minDelayMs: patch.min_delay_ms ?? current.minDelayMs,
    maxDelayMs: patch.max_delay_ms ?? current.maxDelayMs,
  };
  const entries: Array<[string, string]> = [
    ['force_outcome', next.forceOutcome],
    ['failure_rate', String(next.failureRate)],
    ['min_delay_ms', String(next.minDelayMs)],
    ['max_delay_ms', String(next.maxDelayMs)],
  ];
  eng.txRunner(() => {
    for (const [key, value] of entries) {
      eng.repo.run(
        'INSERT INTO psp_config (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value',
        key,
        value,
      );
    }
  });
  return next;
}

function chooseOutcome(config: PspConfig, orderId: string): { outcome: 'succeeded' | 'failed'; failureCode: string | null } {
  if (config.forceOutcome === 'success') return { outcome: 'succeeded', failureCode: null };
  if (config.forceOutcome === 'failure') return { outcome: 'failed', failureCode: 'card_declined' };
  const bucket = fnv1a(orderId) % 10_000;
  if (bucket < Math.round(config.failureRate * 10_000)) {
    const codes = ['card_declined', 'insufficient_funds', 'issuer_unavailable'];
    return { outcome: 'failed', failureCode: codes[bucket % codes.length]! };
  }
  return { outcome: 'succeeded', failureCode: null };
}

export function intentView(row: PspIntentRow): Record<string, unknown> {
  return {
    payment_id: row.id,
    order_id: row.order_id,
    status: row.status,
    amount_cents: Number(row.amount_cents),
    currency: row.currency,
  };
}

export const IntentBody = z.object({
  order_id: z.string().min(1).max(128),
  amount_cents: z.number().int().min(0),
  currency: z.string().min(3).max(3),
  correlation_id: z.string().max(128).optional(),
});

export interface CreateIntentResult {
  row: PspIntentRow;
  created: boolean;
}

export function createPaymentIntent(
  eng: Engine,
  body: { order_id: string; amount_cents: number; currency: string; correlation_id?: string },
  idempotencyKey?: string,
  fallbackCorrelationId?: string,
): CreateIntentResult {
  const key = idempotencyKey ?? body.order_id;
  const correlationId = body.correlation_id ?? fallbackCorrelationId ?? 'internal';
  const result = eng.txRunner(() => {
    const existing = eng.repo.get<PspIntentRow>(
      'SELECT * FROM psp_intents WHERE order_id = ?',
      body.order_id,
    );
    if (existing) {
      if (existing.correlation_id === 'internal') {
        eng.repo.run(
          'UPDATE psp_intents SET correlation_id = ? WHERE id = ? AND correlation_id = ?',
          correlationId,
          existing.id,
          'internal',
        );
      }
      const fresh = eng.repo.get<PspIntentRow>('SELECT * FROM psp_intents WHERE id = ?', existing.id)!;
      return { row: fresh, created: false };
    }
    const keyUsed = eng.repo.get<PspIntentRow>(
      'SELECT * FROM psp_intents WHERE idempotency_key = ?',
      key,
    );
    if (keyUsed) {
      if (keyUsed.order_id !== body.order_id) {
        throw new AppError(409, 'IDEMPOTENCY_CONFLICT', 'Idempotency-Key already used for another order');
      }
      return { row: keyUsed, created: false };
    }
    const config = loadPspConfig(eng);
    const { outcome, failureCode } = chooseOutcome(config, body.order_id);
    const paymentId = newId('pay');
    const createdAt = nowIso();
    eng.repo.run(
      `INSERT INTO psp_intents
         (id, order_id, idempotency_key, amount_cents, currency, outcome, status, failure_code,
          refund_id, correlation_id, created_at, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, 'processing', ?, NULL, ?, ?, ?)`,
      paymentId,
      body.order_id,
      key,
      body.amount_cents,
      body.currency,
      outcome,
      failureCode,
      correlationId,
      createdAt,
      createdAt,
    );
    const delay =
      config.minDelayMs +
      Math.floor(
        Math.random() *
          Math.max(1, Math.max(config.maxDelayMs, config.minDelayMs) - config.minDelayMs + 1),
      );
    const dueAt = nowIso(Date.now() + delay);
    const eventType = outcome === 'succeeded' ? 'payment.succeeded' : 'payment.failed';
    const eventData: Record<string, unknown> = {
      payment_id: paymentId,
      order_id: body.order_id,
      amount_cents: body.amount_cents,
      currency: body.currency,
      ...(failureCode ? { failure_code: failureCode } : {}),
    };
    eng.repo.run(
      `INSERT INTO webhook_deliveries
         (event_id, payment_id, order_id, type, data, attempts, next_attempt_at, delivered_at, canceled, last_error, created_at)
       VALUES (?, ?, ?, ?, ?, 0, ?, NULL, 0, NULL, ?)`,
      `evt_psp_${randomUUID()}`,
      paymentId,
      body.order_id,
      eventType,
      JSON.stringify(eventData),
      dueAt,
      createdAt,
    );
    eng.inc('psp_payment_intents_total', 'mock-psp', { service: 'mock-psp', outcome }, 1);
    const row = eng.repo.get<PspIntentRow>('SELECT * FROM psp_intents WHERE id = ?', paymentId)!;
    return { row, created: true };
  });
  if (result.created) {
    eng.log('mock-psp', 'info', 'payment intent created (simulated outcome)', {
      correlation_id: correlationId,
      order_id: result.row.order_id,
      fields: {
        payment_id: result.row.id,
        order_id: result.row.order_id,
        outcome: result.row.outcome,
        correlation_id: correlationId,
      },
    });
  }
  return result;
}

export async function handlePaymentIntentsRoute(
  eng: Engine,
  request: Request,
  correlationId: string,
): Promise<{ status: number; body: unknown }> {
  const body = IntentBody.parse(await parseJson(request));
  const key = headerString(request.headers, 'idempotency-key') ?? body.order_id;
  const result = createPaymentIntent(eng, body, key, typeof body.correlation_id === 'string' ? body.correlation_id : correlationId);
  return { status: result.created ? 201 : 200, body: intentView(result.row) };
}

export interface CancelResult {
  payment_id: string;
  status: string;
  captured: boolean;
}

export function cancelPayment(eng: Engine, paymentId: string, correlationId?: string): CancelResult {
  return eng.txRunner(() => {
    const intent = eng.repo.get<PspIntentRow>('SELECT * FROM psp_intents WHERE id = ?', paymentId);
    if (!intent) throw new AppError(404, 'UNKNOWN_PAYMENT', 'Payment intent not found');
    if (intent.status === 'processing') {
      eng.repo.run(
        "UPDATE psp_intents SET status = 'canceled', updated_at = ? WHERE id = ?",
        nowIso(),
        paymentId,
      );
      eng.repo.run(
        'UPDATE webhook_deliveries SET canceled = 1 WHERE payment_id = ? AND delivered_at IS NULL',
        paymentId,
      );
      eng.log('mock-psp', 'info', 'payment intent canceled before capture', {
        correlation_id: correlationId ?? intent.correlation_id,
        order_id: intent.order_id,
        fields: { payment_id: paymentId, order_id: intent.order_id },
      });
      return { payment_id: paymentId, status: 'canceled', captured: false };
    }
    if (intent.status === 'succeeded') return { payment_id: paymentId, status: 'succeeded', captured: true };
    if (intent.status === 'failed') return { payment_id: paymentId, status: 'failed', captured: false };
    if (intent.status === 'refunded') return { payment_id: paymentId, status: 'refunded', captured: false };
    return { payment_id: paymentId, status: 'canceled', captured: false };
  });
}

export async function handleCancelPaymentRoute(
  eng: Engine,
  paymentId: string,
  correlationId: string,
): Promise<{ status: number; body: unknown }> {
  z.object({ id: z.string().min(1) }).parse({ id: paymentId });
  return { status: 200, body: cancelPayment(eng, paymentId, correlationId) };
}

export interface RefundRouteResult {
  status: number;
  body: Record<string, unknown>;
}

export function refundPayment(
  eng: Engine,
  paymentId: string,
  reason: string | undefined,
  correlationId?: string,
): RefundRouteResult {
  return eng.txRunner(() => {
    const intent = eng.repo.get<PspIntentRow>('SELECT * FROM psp_intents WHERE id = ?', paymentId);
    if (!intent) throw new AppError(404, 'UNKNOWN_PAYMENT', 'Payment intent not found');
    if (intent.status === 'refunded') {
      return {
        status: 200,
        body: {
          payment_id: paymentId,
          order_id: intent.order_id,
          refund_id: intent.refund_id,
          status: 'refunded',
          amount_cents: Number(intent.amount_cents),
          currency: intent.currency,
        },
      };
    }
    const refundable =
      intent.status === 'succeeded' || (intent.status === 'canceled' && intent.outcome === 'succeeded');
    if (!refundable) {
      throw new AppError(409, 'NOT_REFUNDABLE', `Payment in status ${intent.status} cannot be refunded`, {
        details: { status: intent.status },
      });
    }
    const refundId = newId('re');
    eng.repo.run(
      "UPDATE psp_intents SET status = 'refunded', refund_id = ?, updated_at = ? WHERE id = ?",
      refundId,
      nowIso(),
      paymentId,
    );
    eng.log('mock-psp', 'info', 'payment refunded', {
      correlation_id: correlationId ?? intent.correlation_id,
      order_id: intent.order_id,
      fields: {
        payment_id: paymentId,
        order_id: intent.order_id,
        refund_id: refundId,
        ...(reason ? { reason } : {}),
      },
    });
    return {
      status: 201,
      body: {
        payment_id: paymentId,
        order_id: intent.order_id,
        refund_id: refundId,
        status: 'refunded',
        amount_cents: Number(intent.amount_cents),
        currency: intent.currency,
      },
    };
  });
}

export async function handleRefundPaymentRoute(
  eng: Engine,
  paymentId: string,
  request: Request,
  correlationId: string,
): Promise<{ status: number; body: unknown }> {
  z.object({ id: z.string().min(1) }).parse({ id: paymentId });
  const body = z
    .object({ reason: z.string().max(255).optional() })
    .parse((await parseJson(request, true)) ?? {});
  return refundPayment(eng, paymentId, body.reason, correlationId);
}

const TestConfigBody = z.object({
  force_outcome: z.enum(['random', 'success', 'failure']).optional(),
  failure_rate: z.number().min(0).max(1).optional(),
  min_delay_ms: z.number().int().min(0).max(600_000).optional(),
  max_delay_ms: z.number().int().min(0).max(600_000).optional(),
});

export function handlePspTestConfigGet(eng: Engine): { status: number; body: unknown } {
  if (!envBool(eng.env, 'EVAL_MODE', false)) throw new AppError(404, 'NOT_FOUND', 'Not found');
  return { status: 200, body: pspConfigView(loadPspConfig(eng)) };
}

export async function handlePspTestConfigPost(
  eng: Engine,
  request: Request,
  correlationId: string,
): Promise<{ status: number; body: unknown }> {
  if (!envBool(eng.env, 'EVAL_MODE', false)) throw new AppError(404, 'NOT_FOUND', 'Not found');
  const body = TestConfigBody.parse((await parseJson(request, true)) ?? {});
  const config = savePspConfig(eng, body);
  const view = pspConfigView(config);
  eng.log('mock-psp', 'info', 'mock PSP test config updated', {
    correlation_id: correlationId,
    fields: view,
  });
  return { status: 200, body: view };
}

// ---------------------------------------------------------------------------
// Webhook delivery worker (driven by Durable Object alarms)
// ---------------------------------------------------------------------------

export function deliverDueWebhooks(eng: Engine, correlationId: string): void {
  let due: WebhookDeliveryRow[] = [];
  try {
    due = eng.repo.all<WebhookDeliveryRow>(
      `SELECT * FROM webhook_deliveries
       WHERE delivered_at IS NULL AND canceled = 0 AND next_attempt_at <= ?
       ORDER BY id ASC LIMIT 20`,
      nowIso(),
    );
  } catch {
    return;
  }
  for (const delivery of due) {
    try {
      const prepared = eng.txRunner(() => {
        const intent = eng.repo.get<PspIntentRow>('SELECT * FROM psp_intents WHERE id = ?', delivery.payment_id);
        if (!intent) {
          eng.repo.run(
            'UPDATE webhook_deliveries SET canceled = 1, last_error = ? WHERE id = ?',
            'payment intent missing',
            delivery.id,
          );
          return null;
        }
        if (intent.status === 'canceled' || intent.status === 'refunded') {
          eng.repo.run('UPDATE webhook_deliveries SET canceled = 1 WHERE id = ?', delivery.id);
          return null;
        }
        if (intent.status === 'processing') {
          const nextStatus = intent.outcome === 'succeeded' ? 'succeeded' : 'failed';
          eng.repo.run(
            "UPDATE psp_intents SET status = ?, updated_at = ? WHERE id = ? AND status = 'processing'",
            nextStatus,
            nowIso(),
            intent.id,
          );
        }
        const fresh = eng.repo.get<PspIntentRow>('SELECT * FROM psp_intents WHERE id = ?', intent.id)!;
        if (fresh.status === 'canceled' || fresh.status === 'refunded') {
          eng.repo.run('UPDATE webhook_deliveries SET canceled = 1 WHERE id = ?', delivery.id);
          return null;
        }
        return fresh;
      });
      if (!prepared) continue;

      const envelope = {
        id: delivery.event_id,
        type: delivery.type,
        occurred_at: delivery.created_at,
        producer: 'mock-psp',
        correlation_id: prepared.correlation_id,
        causation_id: prepared.order_id,
        data: JSON.parse(delivery.data) as Record<string, unknown>,
      };
      const rawBody = JSON.stringify(envelope);
      const secret = envStr(
        eng.env,
        'MOCK_PSP_WEBHOOK_SECRET',
        envStr(eng.env, 'PAYMENT_WEBHOOK_SECRET', 'whsec_aiopen_r2_test'),
      );
      const signature = signWebhook(secret, rawBody);
      let ok = false;
      let errorMessage: string | undefined;
      try {
        const response = processPaymentWebhook(eng, {
          rawBody,
          signature,
          correlationId: prepared.correlation_id || correlationId,
          route: '/api/payments/webhook',
        });
        ok = response.status >= 200 && response.status < 300;
        if (!ok) errorMessage = `checkout webhook HTTP ${response.status}`;
      } catch (err) {
        if (err instanceof AppError) {
          errorMessage = `checkout webhook HTTP ${err.statusCode}`;
        } else {
          errorMessage = err instanceof Error ? err.message : String(err);
        }
      }

      eng.txRunner(() => {
        if (ok) {
          eng.repo.run(
            'UPDATE webhook_deliveries SET delivered_at = ?, attempts = attempts + 1, last_error = NULL WHERE id = ?',
            nowIso(),
            delivery.id,
          );
          eng.inc('psp_webhook_deliveries_total', 'mock-psp', { service: 'mock-psp', result: 'delivered' }, 1);
          eng.log('mock-psp', 'info', 'webhook delivered', {
            correlation_id: prepared.correlation_id,
            order_id: prepared.order_id,
            event_id: delivery.event_id,
            fields: {
              payment_id: prepared.id,
              order_id: prepared.order_id,
              event_id: delivery.event_id,
              event_type: delivery.type,
            },
          });
        } else {
          const attempts = Number(delivery.attempts) + 1;
          const backoffMs = Math.min(30_000, 500 * 2 ** Math.min(attempts, 6));
          eng.repo.run(
            'UPDATE webhook_deliveries SET attempts = ?, last_error = ?, next_attempt_at = ? WHERE id = ?',
            attempts,
            errorMessage ?? 'delivery failed',
            nowIso(Date.now() + backoffMs),
            delivery.id,
          );
          eng.inc('psp_webhook_deliveries_total', 'mock-psp', { service: 'mock-psp', result: 'retry' }, 1);
          eng.log('mock-psp', 'warn', 'webhook delivery failed; will retry', {
            correlation_id: prepared.correlation_id,
            order_id: prepared.order_id,
            event_id: delivery.event_id,
            fields: {
              payment_id: prepared.id,
              order_id: prepared.order_id,
              event_id: delivery.event_id,
              attempts,
              error: errorMessage,
              backoff_ms: backoffMs,
              event_type: delivery.type,
            },
          });
        }
      });
    } catch (err) {
      try {
        eng.inc('psp_webhook_deliveries_total', 'mock-psp', { service: 'mock-psp', result: 'error' }, 1);
        eng.log('mock-psp', 'error', 'webhook delivery worker error', {
          correlation_id: correlationId,
          order_id: delivery.order_id,
          event_id: delivery.event_id,
          fields: {
            delivery_id: delivery.id,
            payment_id: delivery.payment_id,
            err: err instanceof Error ? err.message : String(err),
          },
        });
      } catch {
        // never break the alarm loop
      }
    }
  }
}

export function pspErrorResponseBody(err: unknown): Response {
  return errorToResponse(err, 'internal');
}
