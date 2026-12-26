import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';

export interface CorrelationContext {
  correlationId: string;
}

export const correlationStore = new AsyncLocalStorage<CorrelationContext>();

export function normalizeCorrelationId(raw: unknown): string | undefined {
  const value = Array.isArray(raw) ? raw[0] : raw;
  if (typeof value !== 'string') return undefined;
  const trimmed = value.trim();
  if (!trimmed || trimmed.length > 128) return undefined;
  return trimmed.replace(/[^a-zA-Z0-9._:-]/g, '');
}

export function newCorrelationId(): string {
  return `corr_${randomUUID()}`;
}

export function runWithCorrelation<T>(correlationId: string | undefined, fn: () => T): T {
  return correlationStore.run({ correlationId: correlationId || newCorrelationId() }, fn);
}

export function setCorrelation(correlationId: string): void {
  correlationStore.enterWith({ correlationId });
}

export function getCorrelationId(): string | undefined {
  return correlationStore.getStore()?.correlationId;
}
