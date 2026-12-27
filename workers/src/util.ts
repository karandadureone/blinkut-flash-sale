import { Buffer } from 'node:buffer';
import { createHash, createHmac, randomUUID, timingSafeEqual } from 'node:crypto';
import { ZodError } from 'zod';

export interface Env {
  STORE: DurableObjectNamespace;
  EVAL_MODE?: string;
  JWT_SECRET?: string;
  ADMISSION_SECRET?: string;
  INTERNAL_TOKEN?: string;
  PAYMENT_WEBHOOK_SECRET?: string;
  MOCK_PSP_WEBHOOK_SECRET?: string;
  WEBHOOK_TOLERANCE_SECONDS?: string;
  RESERVATION_TTL_SECONDS?: string;
  PAYMENT_TIMEOUT_MS?: string;
  JWT_TTL_SECONDS?: string;
  ADMISSION_TOKEN_TTL_SECONDS?: string;
  WAITING_ROOM_PRODUCTS?: string;
  WAITING_ROOM_BATCH_SIZE?: string;
  WAITING_ROOM_LEASE_MS?: string;
  WAITING_ROOM_MAX_QUEUE?: string;
  RESERVE_USER_CAPACITY?: string;
  RESERVE_USER_REFILL_PER_SEC?: string;
  RESERVE_GLOBAL_CAPACITY?: string;
  RESERVE_GLOBAL_REFILL_PER_SEC?: string;
  CHECKOUT_USER_CAPACITY?: string;
  CHECKOUT_USER_REFILL_PER_SEC?: string;
  CHECKOUT_GLOBAL_CAPACITY?: string;
  CHECKOUT_GLOBAL_REFILL_PER_SEC?: string;
  MOCK_PSP_FAILURE_RATE?: string;
  MOCK_PSP_FORCE_OUTCOME?: string;
  MOCK_PSP_MIN_DELAY_MS?: string;
  MOCK_PSP_MAX_DELAY_MS?: string;
  CATALOG_CACHE_TTL_SECONDS?: string;
  CATALOG_CACHE_ENABLED?: string;
  DISPLAY_TIMEZONE?: string;
  ALERT_EMAIL_TO?: string;
  ALERT_EMAIL_FROM?: string;
  GRAFANA_TELEMETRY_ENABLED?: string;
  GRAFANA_INGEST_TOKEN?: string;
  GRAFANA_OTLP_URL?: string;
  GRAFANA_OTLP_USER?: string;
  GRAFANA_LOKI_URL?: string;
  GRAFANA_LOKI_USER?: string;
  GRAFANA_TELEMETRY_INTERVAL_SECONDS?: string;
  GRAFANA_TELEMETRY_ENV?: string;
  [key: string]: unknown;
}

export function envStr(env: Env, name: string, fallback: string): string {
  const v = env[name];
  return typeof v === 'string' && v !== '' ? v : fallback;
}

export function envInt(env: Env, name: string, fallback: number): number {
  const raw = env[name];
  if (typeof raw !== 'string' || raw === '') return fallback;
  const n = Number.parseInt(raw, 10);
  if (!Number.isFinite(n)) throw new Error(`Env ${name} must be an integer, got ${JSON.stringify(raw)}`);
  return n;
}

export function envFloat(env: Env, name: string, fallback: number): number {
  const raw = env[name];
  if (typeof raw !== 'string' || raw === '') return fallback;
  const n = Number.parseFloat(raw);
  if (!Number.isFinite(n)) throw new Error(`Env ${name} must be a number, got ${JSON.stringify(raw)}`);
  return n;
}

export function envBool(env: Env, name: string, fallback: boolean): boolean {
  const raw = env[name];
  if (typeof raw !== 'string' || raw === '') return fallback;
  return ['1', 'true', 'yes', 'on'].includes(raw.toLowerCase());
}

export function parseList(raw: string): string[] {
  return raw
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);
}

export class AppError extends Error {
  readonly statusCode: number;
  readonly code: string;
  readonly retryAfterSeconds?: number;
  readonly details?: unknown;

  constructor(
    statusCode: number,
    code: string,
    message: string,
    opts: { retryAfterSeconds?: number; details?: unknown } = {},
  ) {
    super(message);
    this.name = 'AppError';
    this.statusCode = statusCode;
    this.code = code;
    this.retryAfterSeconds = opts.retryAfterSeconds;
    this.details = opts.details;
  }
}

export class DependencyError extends Error {
  readonly statusCode?: number;
  readonly code: string;
  readonly retryable: boolean;
  readonly dependency: string;

  constructor(
    dependency: string,
    code: string,
    message: string,
    opts: { statusCode?: number; retryable?: boolean } = {},
  ) {
    super(message);
    this.name = 'DependencyError';
    this.dependency = dependency;
    this.code = code;
    this.statusCode = opts.statusCode;
    this.retryable = opts.retryable ?? true;
  }
}

export function isAppError(err: unknown): err is AppError {
  return err instanceof AppError;
}

export function errorBody(code: string, message: string, correlationId: string, details?: unknown) {
  return {
    error: {
      code,
      message,
      correlation_id: correlationId,
      ...(details !== undefined ? { details } : {}),
    },
  };
}

export function normalizeCorrelationId(raw: unknown): string | undefined {
  const value = Array.isArray(raw) ? raw[0] : raw;
  if (typeof value !== 'string') return undefined;
  const trimmed = value.trim();
  if (!trimmed || trimmed.length > 128) return undefined;
  const cleaned = trimmed.replace(/[^a-zA-Z0-9._:-]/g, '');
  return cleaned || undefined;
}

export function newCorrelationId(): string {
  return `corr_${randomUUID()}`;
}

export function base64url(input: string | Buffer): string {
  return Buffer.from(input).toString('base64url');
}

export function signJwt(payload: Record<string, unknown>, secret: string): string {
  const header = base64url(JSON.stringify({ alg: 'HS256', typ: 'JWT' }));
  const body = base64url(JSON.stringify(payload));
  const signature = createHmac('sha256', secret).update(`${header}.${body}`).digest('base64url');
  return `${header}.${body}.${signature}`;
}

function verifyJwt(token: string, secret: string): Record<string, any> {
  const parts = token.split('.');
  if (parts.length !== 3) throw new Error('Malformed JWT');
  const [headerB64, bodyB64, sigB64] = parts as [string, string, string];
  let header: Record<string, unknown>;
  let payload: Record<string, any>;
  try {
    header = JSON.parse(Buffer.from(headerB64, 'base64url').toString('utf8'));
    payload = JSON.parse(Buffer.from(bodyB64, 'base64url').toString('utf8'));
  } catch {
    throw new Error('Malformed JWT');
  }
  if (header.alg !== 'HS256') throw new Error('Unsupported JWT algorithm');
  const expected = createHmac('sha256', secret).update(`${headerB64}.${bodyB64}`).digest();
  let candidate: Buffer;
  try {
    candidate = Buffer.from(sigB64, 'base64url');
  } catch {
    throw new Error('Malformed JWT signature');
  }
  if (candidate.length !== expected.length || !timingSafeEqual(candidate, expected)) {
    throw new Error('Invalid JWT signature');
  }
  const nowSec = Math.floor(Date.now() / 1000);
  if (typeof payload.exp === 'number' && payload.exp <= nowSec) throw new Error('JWT expired');
  if (typeof payload.nbf === 'number' && payload.nbf > nowSec + 5) throw new Error('JWT not active');
  return payload;
}

export interface UserTokenPayload {
  sub: string;
  typ: 'user';
}

export interface AdmissionTokenPayload {
  sub: string;
  typ: 'admission';
  store_id: string;
  product_id: string;
}

export function signUserToken(userId: string, secret: string, ttlSeconds = 86_400): string {
  const now = Math.floor(Date.now() / 1000);
  return signJwt(
    { sub: userId, typ: 'user', aud: 'blinkut-user', iat: now, exp: now + ttlSeconds },
    secret,
  );
}

export function verifyUserToken(token: string, secret: string): UserTokenPayload {
  try {
    const payload = verifyJwt(token, secret);
    if (payload.aud !== 'blinkut-user' || payload.typ !== 'user' || typeof payload.sub !== 'string') {
      throw new Error('Malformed user token');
    }
    return { sub: payload.sub, typ: 'user' };
  } catch {
    throw new AppError(401, 'UNAUTHORIZED', 'Missing or invalid bearer token');
  }
}

export function signAdmissionToken(
  payload: { sub: string; store_id: string; product_id: string },
  secret: string,
  ttlSeconds: number,
): string {
  const now = Math.floor(Date.now() / 1000);
  return signJwt(
    { ...payload, typ: 'admission', aud: 'blinkut-admission', iat: now, exp: now + ttlSeconds },
    secret,
  );
}

export function verifyAdmissionToken(token: string, secret: string): AdmissionTokenPayload {
  try {
    const payload = verifyJwt(token, secret);
    if (
      payload.aud !== 'blinkut-admission' ||
      payload.typ !== 'admission' ||
      typeof payload.sub !== 'string'
    ) {
      throw new Error('Malformed admission token');
    }
    return {
      sub: payload.sub,
      typ: 'admission',
      store_id: String(payload.store_id),
      product_id: String(payload.product_id),
    };
  } catch {
    throw new AppError(401, 'WAITING_ROOM_INVALID_TOKEN', 'Missing or invalid waiting-room admission token');
  }
}

export function constantTimeEquals(a: string, b: string): boolean {
  const ba = Buffer.from(a);
  const bb = Buffer.from(b);
  if (ba.length !== bb.length) return false;
  return timingSafeEqual(ba, bb);
}

export interface WebhookVerification {
  valid: boolean;
  reason?: 'missing_header' | 'malformed_header' | 'timestamp_out_of_tolerance' | 'signature_mismatch';
  timestamp?: number;
}

export function webhookSignature(secret: string, timestamp: number | string, rawBody: string | Uint8Array): string {
  const hmac = createHmac('sha256', secret).update(`${timestamp}.`);
  hmac.update(rawBody);
  return hmac.digest('hex');
}

export function signWebhook(secret: string, rawBody: string | Uint8Array, timestamp = Math.floor(Date.now() / 1000)): string {
  return `t=${timestamp},v1=${webhookSignature(secret, timestamp, rawBody)}`;
}

export function parseSignatureHeader(header: string): { timestamp?: number; signatures: string[] } {
  let timestamp: number | undefined;
  const signatures: string[] = [];
  for (const part of header.split(',')) {
    const idx = part.indexOf('=');
    if (idx === -1) continue;
    const key = part.slice(0, idx).trim();
    const value = part.slice(idx + 1).trim();
    if (key === 't' && /^\d+$/.test(value)) timestamp = Number.parseInt(value, 10);
    if (key === 'v1' && /^[0-9a-fA-F]+$/.test(value)) signatures.push(value.toLowerCase());
  }
  return { timestamp, signatures };
}

export function verifyWebhookSignature(
  header: string | undefined | null,
  rawBody: string | Uint8Array,
  secret: string,
  opts: { toleranceSeconds?: number; nowSeconds?: number } = {},
): WebhookVerification {
  if (!header) return { valid: false, reason: 'missing_header' };
  const { timestamp, signatures } = parseSignatureHeader(header);
  if (timestamp === undefined || signatures.length === 0) return { valid: false, reason: 'malformed_header' };
  const tolerance = opts.toleranceSeconds ?? 300;
  const now = opts.nowSeconds ?? Math.floor(Date.now() / 1000);
  if (Math.abs(now - timestamp) > tolerance) {
    return { valid: false, reason: 'timestamp_out_of_tolerance', timestamp };
  }
  const expected = Buffer.from(webhookSignature(secret, timestamp, rawBody), 'hex');
  for (const sig of signatures) {
    const candidate = Buffer.from(sig, 'hex');
    if (candidate.length === expected.length && timingSafeEqual(candidate, expected)) {
      return { valid: true, timestamp };
    }
  }
  return { valid: false, reason: 'signature_mismatch', timestamp };
}

export function sha256Hex(input: string): string {
  return createHash('sha256').update(input).digest('hex');
}

export function fnv1a(input: string): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < input.length; i++) {
    hash ^= input.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash >>> 0;
}

export function newId(prefix: string): string {
  return `${prefix}_${randomUUID()}`;
}

export function retryAfterSecondsFromMs(ms: number): number {
  return Math.max(1, Math.ceil(ms / 1000));
}

export function headerString(headers: Headers, name: string): string | undefined {
  return headers.get(name) ?? undefined;
}

export function errorToResponse(err: unknown, correlationId: string): Response {
  if (isAppError(err)) {
    const headers: Record<string, string> = {
      'content-type': 'application/json; charset=utf-8',
      'x-correlation-id': correlationId,
    };
    if (err.retryAfterSeconds !== undefined) {
      headers['retry-after'] = String(Math.max(1, Math.ceil(err.retryAfterSeconds)));
    }
    return new Response(JSON.stringify(errorBody(err.code, err.message, correlationId, err.details)), {
      status: err.statusCode,
      headers,
    });
  }
  if (err instanceof ZodError) {
    return new Response(
      JSON.stringify(
        errorBody(
          'VALIDATION_ERROR',
          'Request validation failed',
          correlationId,
          err.issues.map((i) => ({ path: i.path.join('.'), message: i.message })),
        ),
      ),
      { status: 400, headers: { 'content-type': 'application/json; charset=utf-8', 'x-correlation-id': correlationId } },
    );
  }
  return new Response(JSON.stringify(errorBody('INTERNAL_ERROR', 'Unexpected internal error', correlationId)), {
    status: 500,
    headers: { 'content-type': 'application/json; charset=utf-8', 'x-correlation-id': correlationId },
  });
}

// ---- Time helpers copied/adapted from apps/ops-mcp/src/time.ts ----

export function tzParts(
  date: Date,
  timeZone: string,
): { year: number; month: number; day: number; hour: number; minute: number; second: number } {
  const fmt = new Intl.DateTimeFormat('en-CA', {
    timeZone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  });
  const parts = fmt.formatToParts(date);
  const get = (type: string): number => Number(parts.find((p) => p.type === type)?.value ?? '0');
  return {
    year: get('year'),
    month: get('month'),
    day: get('day'),
    hour: get('hour'),
    minute: get('minute'),
    second: get('second'),
  };
}

function tzOffsetMs(date: Date, timeZone: string): number {
  const p = tzParts(date, timeZone);
  const asUtc = Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, p.second);
  return asUtc - Math.floor(date.getTime() / 1000) * 1000;
}

export function zonedToUtc(
  year: number,
  month: number,
  day: number,
  hour: number,
  minute: number,
  second: number,
  timeZone: string,
): Date {
  const target = Date.UTC(year, month - 1, day, hour, minute, second);
  let guess = target - tzOffsetMs(new Date(target), timeZone);
  guess = target - tzOffsetMs(new Date(guess), timeZone);
  return new Date(guess);
}

export function parseAt(input: string | number | undefined | null, timeZone: string, now = new Date()): Date {
  if (input === undefined || input === null || input === '') return now;
  if (typeof input === 'number') return new Date(input > 1e12 ? input : input * 1000);
  const raw = String(input).trim();
  if (/^\d{10}$/.test(raw)) return new Date(Number(raw) * 1000);
  if (/^\d{13}$/.test(raw)) return new Date(Number(raw));

  const timeOnly = /^(\d{1,2}):(\d{2})(?::(\d{2}))?$/.exec(raw);
  if (timeOnly) {
    const today = tzParts(now, timeZone);
    return zonedToUtc(
      today.year,
      today.month,
      today.day,
      Number(timeOnly[1]),
      Number(timeOnly[2]),
      Number(timeOnly[3] ?? 0),
      timeZone,
    );
  }

  const local = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?(?:\.\d+)?$/.exec(raw);
  if (local) {
    return zonedToUtc(
      Number(local[1]),
      Number(local[2]),
      Number(local[3]),
      Number(local[4]),
      Number(local[5]),
      Number(local[6] ?? 0),
      timeZone,
    );
  }

  const hasZone = /(?:Z|[+-]\d{2}:?\d{2})$/i.test(raw);
  const parsed = Date.parse(raw.replace(' ', 'T'));
  if (!Number.isNaN(parsed)) {
    if (hasZone) return new Date(parsed);
    const m = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?/.exec(raw);
    if (m) {
      return zonedToUtc(
        Number(m[1]),
        Number(m[2]),
        Number(m[3]),
        Number(m[4]),
        Number(m[5]),
        Number(m[6] ?? 0),
        timeZone,
      );
    }
    return new Date(parsed);
  }
  throw new Error(`Unrecognized timestamp ${JSON.stringify(input)}. Use "HH:MM" (in ${timeZone}), ISO-8601, or epoch seconds.`);
}

export function parseDurationSeconds(raw: string | number | undefined, fallback: number): number {
  if (raw === undefined || raw === null || raw === '') return fallback;
  if (typeof raw === 'number') return raw;
  const m = /^(\d+(?:\.\d+)?)\s*(s|m|h|d)?$/i.exec(String(raw).trim());
  if (!m) throw new Error(`Invalid duration ${JSON.stringify(raw)}`);
  const value = Number(m[1]);
  const unit = (m[2] ?? 's').toLowerCase();
  const mult = unit === 's' ? 1 : unit === 'm' ? 60 : unit === 'h' ? 3600 : 86400;
  return value * mult;
}

export function formatInTz(date: Date, timeZone: string): string {
  const fmt = new Intl.DateTimeFormat('en-CA', {
    timeZone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  });
  return `${fmt.format(date).replace(',', '')} ${timeZone}`;
}

export function nowIso(ms = Date.now()): string {
  return new Date(ms).toISOString();
}

export function parseIsoMs(value: unknown): number {
  if (typeof value !== 'string') return 0;
  const t = Date.parse(value);
  return Number.isFinite(t) ? t : 0;
}
