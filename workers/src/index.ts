import { Engine } from './engine';
import { Repo } from './repo';
import type { Env } from './util';

/**
 * Cloudflare Worker entry point. Every request is forwarded to the single global
 * Durable Object (`STORE`) which hosts the SQLite-backed inventory, checkout,
 * payment simulator, notification, catalog projection and observability state.
 */
export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const id = env.STORE.idFromName('global');
    const stub = env.STORE.get(id);
    return stub.fetch(request);
  },

  async scheduled(_event: ScheduledController, env: Env, ctx: ExecutionContext): Promise<void> {
    const id = env.STORE.idFromName('global');
    const stub = env.STORE.get(id);
    ctx.waitUntil(stub.fetch('https://internal/__internal_alarm', { method: 'POST' }));
  },
} satisfies ExportedHandler<Env>;

/**
 * Single SQLite-backed Durable Object holding the entire Blinkut state machine.
 * Requests are serialized by Durable Object single-threading and SQLite transactions,
 * which gives zero-oversell guarantees without distributed locks.
 */
export class BlinkutStore {
  private readonly ctx: DurableObjectState;
  private readonly env: Env;
  private engine: Engine | null = null;
  private alarmScheduling: Promise<void> | null = null;
  private alarmSchedulingAgain = false;

  constructor(ctx: DurableObjectState, env: Env) {
    this.ctx = ctx;
    this.env = env;
    // Finish schema initialization before any request or alarm is delivered.
    this.ctx.blockConcurrencyWhile(async () => {
      this.getEngine();
    });
  }

  private getEngine(): Engine {
    if (!this.engine) {
      const repo = new Repo(this.ctx.storage.sql);
      const engine = new Engine(repo, this.env, {
        transactionSync: (fn) => this.ctx.storage.transactionSync(fn),
      });
      engine.initSchema();
      this.engine = engine;
    }
    return this.engine;
  }

  private scheduleAlarmSoon(eng: Engine): Promise<void> {
    if (this.alarmScheduling) {
      this.alarmSchedulingAgain = true;
      return this.alarmScheduling;
    }
    const run = async (): Promise<void> => {
      try {
        do {
          this.alarmSchedulingAgain = false;
          if (!eng.hasScheduledWork()) return;
          const target = Date.now() + eng.nextAlarmDelayMs();
          const existing = await this.ctx.storage.getAlarm();
          if (existing === null || existing > target + 25) {
            await this.ctx.storage.setAlarm(target);
          }
        } while (this.alarmSchedulingAgain);
      } catch {
        // Alarm scheduling failures must never fail the user request.
      }
    };
    const pending = run().finally(() => {
      this.alarmScheduling = null;
    });
    this.alarmScheduling = pending;
    return pending;
  }

  async fetch(request: Request): Promise<Response> {
    const eng = this.getEngine();
    if (request.method === 'POST' && new URL(request.url).pathname === '/__internal_alarm') {
      await eng.runAlarm();
      await this.scheduleAlarmSoon(eng);
      return new Response(null, { status: 204 });
    }
    try {
      return await eng.handle(request);
    } finally {
      await this.scheduleAlarmSoon(eng);
    }
  }

  async alarm(): Promise<void> {
    const eng = this.getEngine();
    try {
      await eng.runAlarm();
    } finally {
      await this.scheduleAlarmSoon(eng);
    }
  }
}
