import { describe, expect, it } from 'vitest';
import {
  AppError,
  Bulkhead,
  BulkheadRejectedError,
  CircuitBreaker,
  DependencyError,
  availableOf,
  getCorrelationId,
  makeEvent,
  newCorrelationId,
  normalizeCorrelationId,
  parseEvent,
  runWithCorrelation,
  serviceRequest,
  signAdmissionToken,
  signUserToken,
  signWebhook,
  verifyAdmissionToken,
  verifyUserToken,
  verifyWebhookSignature,
  webhookSignature,
} from '@blinkut/shared';
import { parseAt, parseDurationSeconds, zonedToUtc } from '../apps/ops-mcp/src/time';
import { resolveTimeRange } from '../apps/ops-mcp/src/tools';

const SECRET = 'whsec_aiopen_r2_test';

describe('webhook signatures', () => {
  const body = JSON.stringify({
    id: 'evt_1',
    type: 'payment.succeeded',
    created_at: '2026-12-27T20:03:00.000Z',
    data: { payment_id: 'pay_1', order_id: 'ord_1', amount_cents: 49900, currency: 'INR' },
  });
  const now = 1_800_000_000;

  it('accepts a valid signature', () => {
    const header = signWebhook(SECRET, body, now);
    const result = verifyWebhookSignature(header, body, SECRET, { nowSeconds: now });
    expect(result.valid).toBe(true);
    expect(result.timestamp).toBe(now);
  });

  it('rejects a tampered raw body', () => {
    const header = signWebhook(SECRET, body, now);
    const tampered = body.replace('49900', '1');
    const result = verifyWebhookSignature(header, tampered, SECRET, { nowSeconds: now });
    expect(result.valid).toBe(false);
    expect(result.reason).toBe('signature_mismatch');
  });

  it('rejects a signature made with a different secret', () => {
    const header = signWebhook('whsec_other', body, now);
    const result = verifyWebhookSignature(header, body, SECRET, { nowSeconds: now });
    expect(result.valid).toBe(false);
    expect(result.reason).toBe('signature_mismatch');
  });

  it('rejects timestamps outside the 300s tolerance (old and future)', () => {
    const old = signWebhook(SECRET, body, now - 301);
    expect(verifyWebhookSignature(old, body, SECRET, { nowSeconds: now })).toMatchObject({
      valid: false,
      reason: 'timestamp_out_of_tolerance',
    });
    const future = signWebhook(SECRET, body, now + 301);
    expect(verifyWebhookSignature(future, body, SECRET, { nowSeconds: now })).toMatchObject({
      valid: false,
      reason: 'timestamp_out_of_tolerance',
    });
    const edge = signWebhook(SECRET, body, now - 300);
    expect(verifyWebhookSignature(edge, body, SECRET, { nowSeconds: now }).valid).toBe(true);
  });

  it('tolerates multiple v1 signatures (secret rotation)', () => {
    const ts = now;
    const oldSig = webhookSignature('whsec_old', ts, body);
    const newSig = webhookSignature(SECRET, ts, body);
    const header = `t=${ts},v1=${oldSig},v1=${newSig}`;
    expect(verifyWebhookSignature(header, body, SECRET, { nowSeconds: now }).valid).toBe(true);
    expect(verifyWebhookSignature(header, body, 'whsec_old', { nowSeconds: now }).valid).toBe(true);
    expect(verifyWebhookSignature(header, body, 'whsec_unknown', { nowSeconds: now }).valid).toBe(false);
  });

  it('verifies against exact raw bytes (whitespace matters)', () => {
    const raw = `{ "b": 2, "a": 1 }\n`;
    const header = signWebhook(SECRET, raw, now);
    expect(verifyWebhookSignature(header, raw, SECRET, { nowSeconds: now }).valid).toBe(true);
    expect(
      verifyWebhookSignature(header, JSON.stringify(JSON.parse(raw)), SECRET, { nowSeconds: now }).valid,
    ).toBe(false);
  });

  it('handles missing and malformed headers defensively', () => {
    expect(verifyWebhookSignature(undefined, body, SECRET)).toMatchObject({ valid: false, reason: 'missing_header' });
    expect(verifyWebhookSignature('', body, SECRET)).toMatchObject({ valid: false, reason: 'missing_header' });
    expect(verifyWebhookSignature('garbage', body, SECRET)).toMatchObject({ valid: false, reason: 'malformed_header' });
    expect(verifyWebhookSignature(`t=${now}`, body, SECRET, { nowSeconds: now })).toMatchObject({
      valid: false,
      reason: 'malformed_header',
    });
    // Non-hex signature value is ignored
    const header = `t=${now},v1=not-hex`;
    expect(verifyWebhookSignature(header, body, SECRET, { nowSeconds: now }).valid).toBe(false);
  });

  it('accepts uppercase hex digests and timestamp as a number', () => {
    const sig = webhookSignature(SECRET, now, body).toUpperCase();
    expect(verifyWebhookSignature(`t=${now},v1=${sig}`, body, SECRET, { nowSeconds: now }).valid).toBe(true);
  });
});

describe('auth tokens', () => {
  const secret = 'unit-test-secret';

  it('signs and verifies user JWTs with sub/typ claims', () => {
    const token = signUserToken('usr_123', secret, 60);
    const payload = verifyUserToken(token, secret);
    expect(payload).toEqual({ sub: 'usr_123', typ: 'user' });
  });

  it('rejects a user JWT signed with the wrong secret', () => {
    const token = signUserToken('usr_123', 'other-secret', 60);
    expect(() => verifyUserToken(token, secret)).toThrowError(AppError);
    try {
      verifyUserToken(token, secret);
    } catch (err) {
      expect((err as AppError).statusCode).toBe(401);
      expect((err as AppError).code).toBe('UNAUTHORIZED');
    }
  });

  it('rejects expired user JWTs', () => {
    const token = signUserToken('usr_123', secret, -10);
    expect(() => verifyUserToken(token, secret)).toThrowError(/Missing or invalid bearer token/);
  });

  it('does not accept an admission token as a user token (and vice versa)', () => {
    const admission = signAdmissionToken({ sub: 'usr_1', store_id: 's', product_id: 'p' }, secret, 60);
    expect(() => verifyUserToken(admission, secret)).toThrowError(AppError);
    const user = signUserToken('usr_1', secret, 60);
    expect(() => verifyAdmissionToken(user, secret)).toThrowError(AppError);
  });

  it('carries store/product claims in admission tokens', () => {
    const token = signAdmissionToken({ sub: 'usr_9', store_id: 'demo', product_id: 'flash-1' }, secret, 30);
    const payload = verifyAdmissionToken(token, secret);
    expect(payload).toMatchObject({ sub: 'usr_9', typ: 'admission', store_id: 'demo', product_id: 'flash-1' });
  });
});

describe('correlation IDs', () => {
  it('propagates through async context and isolates concurrent contexts', async () => {
    expect(getCorrelationId()).toBeUndefined();
    await Promise.all(
      ['corr_a', 'corr_b', 'corr_c'].map((id) =>
        runWithCorrelation(id, async () => {
          await new Promise((r) => setTimeout(r, 5));
          expect(getCorrelationId()).toBe(id);
        }),
      ),
    );
  });

  it('generates unique correlation IDs when none is provided', () => {
    const seen = new Set<string>();
    for (let i = 0; i < 20; i++) seen.add(runWithCorrelation(undefined, () => getCorrelationId()!));
    expect(seen.size).toBe(20);
    expect([...seen].every((id) => id.startsWith('corr_'))).toBe(true);
    expect(newCorrelationId()).not.toBe(newCorrelationId());
  });

  it('sanitizes untrusted header values', () => {
    expect(normalizeCorrelationId('  abc-123_x.y:z  ')).toBe('abc-123_x.y:z');
    expect(normalizeCorrelationId('bad\nvalue<script>')).toBe('badvaluescript');
    expect(normalizeCorrelationId('')).toBeUndefined();
    expect(normalizeCorrelationId('x'.repeat(129))).toBeUndefined();
    expect(normalizeCorrelationId(['first', 'second'])).toBe('first');
    expect(normalizeCorrelationId(42)).toBeUndefined();
  });
});

describe('bulkhead', () => {
  it('limits concurrency and drains queued tasks in order', async () => {
    const bulkhead = new Bulkhead({ maxConcurrent: 2, maxQueue: 10, waitTimeoutMs: 500 });
    let active = 0;
    let maxActive = 0;
    const order: number[] = [];
    const results = await Promise.all(
      Array.from({ length: 6 }, (_, i) =>
        bulkhead.run(async () => {
          active++;
          maxActive = Math.max(maxActive, active);
          await new Promise((r) => setTimeout(r, 10 + (5 - i) * 2));
          order.push(i);
          active--;
          return i;
        }),
      ),
    );
    expect(results).toEqual([0, 1, 2, 3, 4, 5]);
    expect(maxActive).toBe(2);
    expect(order).toHaveLength(6);
    expect(bulkhead.stats).toEqual({ active: 0, queued: 0 });
  });

  it('rejects overflow immediately with BulkheadRejectedError', async () => {
    const bulkhead = new Bulkhead({ maxConcurrent: 1, maxQueue: 1, waitTimeoutMs: 500, retryAfterSeconds: 2 });
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const first = bulkhead.run(async () => {
      await gate;
      return 'first';
    });
    const second = bulkhead.run(async () => 'second');
    await expect(bulkhead.run(async () => 'third')).rejects.toBeInstanceOf(BulkheadRejectedError);
    try {
      await bulkhead.run(async () => 'fourth');
    } catch (err) {
      expect((err as BulkheadRejectedError).retryAfterSeconds).toBe(2);
    }
    release();
    expect(await first).toBe('first');
    expect(await second).toBe('second');
    expect(bulkhead.stats).toEqual({ active: 0, queued: 0 });
  });

  it('times out queued tasks that wait too long and keeps accounting intact', async () => {
    const bulkhead = new Bulkhead({ maxConcurrent: 1, maxQueue: 5, waitTimeoutMs: 30 });
    let release!: () => void;
    const first = bulkhead.run(
      () =>
        new Promise<void>((r) => {
          release = r;
        }),
    );
    const queued = bulkhead.run(async () => 'late');
    await expect(queued).rejects.toBeInstanceOf(BulkheadRejectedError);
    // The timed-out entry must be skipped when the slot frees up.
    release();
    await first;
    expect(bulkhead.stats).toEqual({ active: 0, queued: 0 });
    expect(await bulkhead.run(async () => 'fresh')).toBe('fresh');
  });

  it('releases the slot when a task throws', async () => {
    const bulkhead = new Bulkhead({ maxConcurrent: 1, maxQueue: 0, waitTimeoutMs: 100 });
    await expect(
      bulkhead.run(async () => {
        throw new Error('boom');
      }),
    ).rejects.toThrow('boom');
    expect(await bulkhead.run(async () => 'ok')).toBe('ok');
  });
});

describe('events', () => {
  it('builds envelopes with defaults and parses them back', () => {
    const event = makeEvent('inventory.product.seeded.v1', { store_id: 's', product_id: 'p' }, { producer: 'inventory-service' });
    expect(event.id).toMatch(/^evt_/);
    expect(event.correlation_id).toMatch(/^corr_/);
    expect(event.producer).toBe('inventory-service');
    expect(Date.parse(event.occurred_at)).not.toBeNaN();
    const parsed = parseEvent(JSON.stringify(event));
    expect(parsed).toEqual(event);
  });

  it('rejects malformed events', () => {
    expect(() => parseEvent('not json')).toThrow();
    expect(() => parseEvent(JSON.stringify({ type: 'x', data: {} }))).toThrow(/id missing/);
    expect(() => parseEvent(JSON.stringify({ id: 'evt_1', data: {} }))).toThrow(/type missing/);
    expect(() => parseEvent(JSON.stringify({ id: 'evt_1', type: 'x' }))).toThrow(/data missing/);
  });

  it('computes available stock', () => {
    expect(availableOf(10, 3, 2)).toBe(5);
    expect(availableOf(0, 0, 0)).toBe(0);
  });
});

describe('ops-mcp time parsing', () => {
  const tz = 'Asia/Kolkata';
  const now = new Date('2026-12-27T15:00:00.000Z'); // 20:30 IST

  it('parses HH:MM in the display timezone (IST = UTC+5:30)', () => {
    expect(parseAt('20:03', tz, now).toISOString()).toBe('2026-12-27T14:33:00.000Z');
    expect(parseAt('00:00', tz, now).toISOString()).toBe('2026-12-26T18:30:00.000Z');
    expect(parseAt('20:03:15', tz, now).toISOString()).toBe('2026-12-27T14:33:15.000Z');
  });

  it('parses ISO timestamps with and without zone', () => {
    expect(parseAt('2026-12-27T20:03:00Z', tz, now).toISOString()).toBe('2026-12-27T20:03:00.000Z');
    expect(parseAt('2026-12-27T20:03:00+05:30', tz, now).toISOString()).toBe('2026-12-27T14:33:00.000Z');
    expect(parseAt('2026-12-27 20:03', tz, now).toISOString()).toBe('2026-12-27T14:33:00.000Z');
    expect(parseAt('2026-12-27T20:03:00', tz, now).toISOString()).toBe('2026-12-27T14:33:00.000Z');
  });

  it('parses epoch seconds/milliseconds and defaults empty input to now', () => {
    expect(parseAt('1800000000', tz, now).toISOString()).toBe('2027-01-15T08:00:00.000Z');
    expect(parseAt('1800000000000', tz, now).toISOString()).toBe('2027-01-15T08:00:00.000Z');
    expect(parseAt(undefined, tz, now).toISOString()).toBe(now.toISOString());
    expect(parseAt('', tz, now).toISOString()).toBe(now.toISOString());
  });

  it('round-trips zoned wall-clock times across DST-observing zones', () => {
    expect(zonedToUtc(2026, 7, 1, 12, 0, 0, 'America/New_York').toISOString()).toBe('2026-07-01T16:00:00.000Z');
    expect(zonedToUtc(2026, 1, 15, 12, 0, 0, 'America/New_York').toISOString()).toBe('2026-01-15T17:00:00.000Z');
  });

  it('rejects garbage timestamps with a helpful error', () => {
    expect(() => parseAt('yesterday-ish', tz, now)).toThrow(/Unrecognized timestamp/);
  });

  it('parses durations', () => {
    expect(parseDurationSeconds('30s', 0)).toBe(30);
    expect(parseDurationSeconds('5m', 0)).toBe(300);
    expect(parseDurationSeconds('2h', 0)).toBe(7200);
    expect(parseDurationSeconds(45, 0)).toBe(45);
    expect(parseDurationSeconds(undefined, 900)).toBe(900);
    expect(() => parseDurationSeconds('soon', 0)).toThrow();
  });

  it('resolves relative and absolute log search ranges', () => {
    const range = resolveTimeRange('-15m', undefined, 900, tz);
    expect(range.endMs - range.startMs).toBe(15 * 60 * 1000);
    const swapped = resolveTimeRange('2026-12-27T20:10:00Z', '2026-12-27T20:00:00Z', 900, tz);
    expect(swapped.endMs - swapped.startMs).toBe(10 * 60 * 1000);
    const defaulted = resolveTimeRange(undefined, undefined, 900, tz);
    expect(defaulted.endMs - defaulted.startMs).toBe(900 * 1000);
  });
});

describe('circuit breaker', () => {
  it('opens after consecutive failures, fails fast while open, and closes on a successful half-open probe', () => {
    const transitions: string[] = [];
    const breaker = new CircuitBreaker('inventory', {
      failureThreshold: 3,
      openMs: 1000,
      onTransition: (state, prev) => transitions.push(`${prev}->${state}`),
    });
    let now = 10_000;
    expect(breaker.getState(now)).toBe('CLOSED');
    breaker.onFailure(now);
    breaker.onFailure(now);
    expect(breaker.getState(now)).toBe('CLOSED');
    breaker.onFailure(now);
    expect(breaker.getState(now)).toBe('OPEN');
    expect(breaker.tryAcquire(now + 999)).toBe(false);
    // Cool-down elapsed: exactly one probe is admitted.
    expect(breaker.tryAcquire(now + 1000)).toBe(true);
    expect(breaker.tryAcquire(now + 1000)).toBe(false);
    expect(breaker.getState(now + 1000)).toBe('HALF_OPEN');
    breaker.onSuccess();
    expect(breaker.getState(now + 1000)).toBe('CLOSED');
    expect(breaker.tryAcquire(now + 1000)).toBe(true);
    expect(transitions).toEqual(['CLOSED->OPEN', 'OPEN->HALF_OPEN', 'HALF_OPEN->CLOSED']);
  });

  it('re-opens immediately when the half-open probe fails', () => {
    const breaker = new CircuitBreaker('mock-psp', { failureThreshold: 1, openMs: 500 });
    let now = 1_000;
    breaker.onFailure(now);
    expect(breaker.getState(now + 500)).toBe('HALF_OPEN');
    expect(breaker.tryAcquire(now + 500)).toBe(true);
    breaker.onFailure(now + 500);
    expect(breaker.getState(now + 500)).toBe('OPEN');
    expect(breaker.tryAcquire(now + 999)).toBe(false);
    expect(breaker.tryAcquire(now + 1000)).toBe(true);
  });

  it('resets the failure count on success before reaching the threshold', () => {
    const breaker = new CircuitBreaker('mock-psp', { failureThreshold: 2, openMs: 500 });
    breaker.onFailure(0);
    breaker.onSuccess();
    breaker.onFailure(0);
    expect(breaker.getState(0)).toBe('CLOSED');
  });

  it('fails fast with CIRCUIT_OPEN from serviceRequest once the dependency breaker opens', async () => {
    const breaker = new CircuitBreaker('downstream', { failureThreshold: 2, openMs: 5000 });
    const call = () =>
      serviceRequest({
        dependency: 'downstream',
        baseUrl: 'http://127.0.0.1:1',
        path: '/unreachable',
        timeoutMs: 250,
        circuitBreaker: breaker,
      });
    await expect(call()).rejects.toBeInstanceOf(DependencyError);
    await expect(call()).rejects.toMatchObject({ dependency: 'downstream', code: 'UNAVAILABLE' });
    expect(breaker.getState()).toBe('OPEN');
    const started = Date.now();
    await expect(call()).rejects.toMatchObject({ code: 'CIRCUIT_OPEN' });
    expect(Date.now() - started).toBeLessThan(100);
  });
});
