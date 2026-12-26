import type { CircuitBreaker } from './circuit-breaker';
import { getCorrelationId, newCorrelationId } from './correlation';

export class DependencyError extends Error {
  readonly statusCode?: number;
  readonly code: string;
  readonly retryable: boolean;
  readonly dependency: string;

  constructor(dependency: string, code: string, message: string, opts: { statusCode?: number; retryable?: boolean } = {}) {
    super(message);
    this.name = 'DependencyError';
    this.dependency = dependency;
    this.code = code;
    this.statusCode = opts.statusCode;
    this.retryable = opts.retryable ?? true;
  }
}

export interface ServiceRequestOptions {
  dependency: string;
  baseUrl: string;
  path: string;
  method?: 'GET' | 'POST' | 'PUT' | 'DELETE' | 'PATCH';
  body?: unknown;
  internalToken?: string;
  headers?: Record<string, string>;
  timeoutMs?: number;
  retryableStatuses?: number[];
  correlationId?: string;
  /** Optional circuit breaker: fails fast with DependencyError code CIRCUIT_OPEN while the dependency is down. */
  circuitBreaker?: CircuitBreaker;
}

export async function serviceRequest<T>(opts: ServiceRequestOptions): Promise<T> {
  const url = `${opts.baseUrl.replace(/\/$/, '')}${opts.path}`;
  const timeoutMs = opts.timeoutMs ?? 2500;
  const breaker = opts.circuitBreaker;
  if (breaker && !breaker.tryAcquire()) {
    throw new DependencyError(
      opts.dependency,
      'CIRCUIT_OPEN',
      `${opts.dependency} circuit is open after repeated failures; failing fast`,
      { retryable: true },
    );
  }
  const headers: Record<string, string> = {
    accept: 'application/json',
    'x-correlation-id': opts.correlationId ?? getCorrelationId() ?? newCorrelationId(),
    ...(opts.internalToken ? { 'x-internal-token': opts.internalToken } : {}),
    ...(opts.headers ?? {}),
  };
  let body: string | undefined;
  if (opts.body !== undefined) {
    headers['content-type'] = 'application/json';
    body = JSON.stringify(opts.body);
  }

  let response: Response;
  try {
    response = await fetch(url, {
      method: opts.method ?? 'GET',
      headers,
      body,
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (err) {
    const isTimeout = err instanceof Error && (err.name === 'TimeoutError' || err.name === 'AbortError');
    breaker?.onFailure();
    throw new DependencyError(
      opts.dependency,
      isTimeout ? 'TIMEOUT' : 'UNAVAILABLE',
      `${opts.dependency} ${opts.method ?? 'GET'} ${opts.path} failed: ${err instanceof Error ? err.message : String(err)}`,
      { retryable: true },
    );
  }

  const text = await response.text();
  let parsed: unknown = undefined;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = undefined;
    }
  }

  if (!response.ok) {
    const errBody = (parsed as { error?: { code?: string; message?: string } } | undefined)?.error;
    const retryable = (opts.retryableStatuses ?? [408, 425, 429, 500, 502, 503, 504]).includes(response.status);
    // Retryable failures (5xx/timeouts/429) trip the breaker; other 4xx responses prove the dependency is healthy.
    if (retryable) breaker?.onFailure();
    else breaker?.onSuccess();
    throw new DependencyError(
      opts.dependency,
      errBody?.code ?? `HTTP_${response.status}`,
      errBody?.message ?? `${opts.dependency} returned HTTP ${response.status}`,
      { statusCode: response.status, retryable },
    );
  }
  breaker?.onSuccess();
  return parsed as T;
}
