export class BulkheadRejectedError extends Error {
  readonly retryAfterSeconds: number;
  constructor(retryAfterSeconds = 1) {
    super('Service is busy; retry shortly');
    this.name = 'BulkheadRejectedError';
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

interface QueueEntry {
  task: () => Promise<unknown>;
  resolve: (value: unknown) => void;
  reject: (reason: unknown) => void;
  timer: NodeJS.Timeout;
  timedOut: boolean;
}

/**
 * Bounded-concurrency + bounded-queue bulkhead in front of database write transactions.
 * Excess requests fail fast with a Retry-After hint instead of exhausting the connection pool.
 */
export class Bulkhead {
  private active = 0;
  private readonly queue: QueueEntry[] = [];
  private readonly maxConcurrent: number;
  private readonly maxQueue: number;
  private readonly waitTimeoutMs: number;
  private readonly retryAfterSeconds: number;

  constructor(opts: { maxConcurrent: number; maxQueue: number; waitTimeoutMs: number; retryAfterSeconds?: number }) {
    this.maxConcurrent = opts.maxConcurrent;
    this.maxQueue = opts.maxQueue;
    this.waitTimeoutMs = opts.waitTimeoutMs;
    this.retryAfterSeconds = opts.retryAfterSeconds ?? 1;
  }

  get stats(): { active: number; queued: number } {
    return { active: this.active, queued: this.queue.length };
  }

  async run<T>(task: () => Promise<T>): Promise<T> {
    if (this.active < this.maxConcurrent) {
      this.active++;
      return (await this.execute(task)) as T;
    }
    if (this.queue.length >= this.maxQueue) {
      throw new BulkheadRejectedError(this.retryAfterSeconds);
    }
    return new Promise<T>((resolve, reject) => {
      const entry: QueueEntry = {
        task: task as () => Promise<unknown>,
        resolve: resolve as (value: unknown) => void,
        reject,
        timer: setTimeout(() => {
          entry.timedOut = true;
          const idx = this.queue.indexOf(entry);
          if (idx >= 0) this.queue.splice(idx, 1);
          reject(new BulkheadRejectedError(this.retryAfterSeconds));
        }, this.waitTimeoutMs),
        timedOut: false,
      };
      this.queue.push(entry);
    });
  }

  private async execute(task: () => Promise<unknown>): Promise<unknown> {
    try {
      return await task();
    } finally {
      this.active--;
      this.drain();
    }
  }

  private drain(): void {
    while (this.active < this.maxConcurrent && this.queue.length > 0) {
      const entry = this.queue.shift()!;
      if (entry.timedOut) continue;
      clearTimeout(entry.timer);
      this.active++;
      void this.execute(entry.task).then(entry.resolve, entry.reject);
    }
  }
}
