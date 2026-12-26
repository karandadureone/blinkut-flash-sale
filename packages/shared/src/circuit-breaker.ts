export type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';

export interface CircuitBreakerOptions {
  /** Consecutive dependency failures tolerated before the circuit opens (default 5). */
  failureThreshold?: number;
  /** How long the circuit stays open before allowing a single probe request (default 5000ms). */
  openMs?: number;
  /** Called whenever the breaker transitions CLOSED -> OPEN -> HALF_OPEN -> CLOSED (or back to OPEN). */
  onTransition?: (state: CircuitState, previous: CircuitState, name: string) => void;
}

/**
 * Minimal in-process circuit breaker for synchronous service-to-service calls.
 *
 * CLOSED    -- failures < threshold: calls pass through.
 * OPEN      -- fail fast without touching the dependency until `openMs` elapses.
 * HALF_OPEN -- exactly one probe call is allowed; success closes the circuit, failure re-opens it.
 *
 * Only transport errors and retryable/5xx responses count as failures; 4xx responses prove the dependency
 * is healthy and reset the failure counter.
 */
export class CircuitBreaker {
  private state: CircuitState = 'CLOSED';
  private consecutiveFailures = 0;
  private openedAt = 0;
  private probeInFlight = false;
  private readonly failureThreshold: number;
  private readonly openMs: number;
  private readonly onTransition?: CircuitBreakerOptions['onTransition'];

  constructor(
    readonly name: string,
    opts: CircuitBreakerOptions = {},
  ) {
    this.failureThreshold = Math.max(1, opts.failureThreshold ?? 5);
    this.openMs = Math.max(50, opts.openMs ?? 5000);
    this.onTransition = opts.onTransition;
  }

  /** Current state, reflecting a due OPEN -> HALF_OPEN transition without consuming the probe slot. */
  getState(now = Date.now()): CircuitState {
    if (this.state === 'OPEN' && now - this.openedAt >= this.openMs) return 'HALF_OPEN';
    return this.state;
  }

  /** Returns true if a request may proceed right now. Reserves the single probe slot in HALF_OPEN. */
  tryAcquire(now = Date.now()): boolean {
    if (this.state === 'CLOSED') return true;
    if (this.state === 'OPEN') {
      if (now - this.openedAt < this.openMs) return false;
      this.transition('HALF_OPEN');
      this.probeInFlight = true;
      return true;
    }
    // HALF_OPEN: only one probe at a time; everyone else fails fast until the probe resolves.
    if (this.probeInFlight) return false;
    this.probeInFlight = true;
    return true;
  }

  onSuccess(): void {
    this.consecutiveFailures = 0;
    this.probeInFlight = false;
    if (this.state !== 'CLOSED') this.transition('CLOSED');
  }

  onFailure(now = Date.now()): void {
    this.consecutiveFailures++;
    if (this.state === 'HALF_OPEN') {
      this.openedAt = now;
      this.probeInFlight = false;
      this.transition('OPEN');
      return;
    }
    if (this.state === 'CLOSED' && this.consecutiveFailures >= this.failureThreshold) {
      this.openedAt = now;
      this.transition('OPEN');
    }
  }

  snapshot(now = Date.now()): { name: string; state: CircuitState; consecutive_failures: number; open_remaining_ms: number } {
    const state = this.getState(now);
    return {
      name: this.name,
      state,
      consecutive_failures: this.consecutiveFailures,
      open_remaining_ms: state === 'OPEN' ? Math.max(0, this.openMs - (now - this.openedAt)) : 0,
    };
  }

  /** Test helper: return to the initial closed state. */
  reset(): void {
    this.state = 'CLOSED';
    this.consecutiveFailures = 0;
    this.openedAt = 0;
    this.probeInFlight = false;
  }

  private transition(next: CircuitState): void {
    const previous = this.state;
    if (previous === next) return;
    this.state = next;
    if (next === 'CLOSED') this.probeInFlight = false;
    try {
      this.onTransition?.(next, previous, this.name);
    } catch {
      // Observability callbacks must never break request handling.
    }
  }
}
