import { TOPICS, createKafka, parseEvent, type EventEnvelope } from '@blinkut/shared';
import { catalogSnapshot, cfg, parseArgs, request, sleep } from './lib';

async function internalPost(path: string, body?: unknown): Promise<any> {
  const res = await request(cfg.catalogUrl, 'POST', path, {
    internal: true,
    body: body ?? {},
    timeoutMs: 15000,
  });
  if (!res.ok) throw new Error(`catalog ${path} failed: HTTP ${res.status} ${res.text.slice(0, 300)}`);
  return res.body;
}

class ReplayHttpError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = 'ReplayHttpError';
  }
}

/** A 4xx other than timeout/rate-limit means the event itself is invalid (e.g. a poison event) - retrying cannot help. */
function isSchemaRejection(err: unknown): err is ReplayHttpError {
  return err instanceof ReplayHttpError && err.status >= 400 && err.status < 500 && err.status !== 408 && err.status !== 429;
}

async function applyWithRetry(event: EventEnvelope): Promise<string> {
  let lastError: unknown;
  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      const res = await request(cfg.catalogUrl, 'POST', '/internal/replay/apply', {
        internal: true,
        body: event,
        timeoutMs: 10000,
      });
      if (!res.ok) {
        const httpErr = new ReplayHttpError(res.status, `HTTP ${res.status} ${res.text.slice(0, 200)}`);
        if (isSchemaRejection(httpErr)) throw httpErr;
        lastError = httpErr;
      } else {
        return String(res.body?.result ?? 'processed');
      }
    } catch (err) {
      if (isSchemaRejection(err)) throw err;
      lastError = err;
    }
    if (attempt < 3) await sleep(200 * attempt);
  }
  throw lastError instanceof Error ? lastError : new Error(String(lastError));
}

function normalizeSnapshot(snap: any): string {
  const products = [...(snap.products ?? [])]
    .map((p: any) => ({
      store_id: p.store_id,
      product_id: p.product_id,
      name: p.name,
      price_cents: p.price_cents,
      currency: p.currency,
      stock: p.stock,
      stock_version: p.stock_version,
    }))
    .sort((a, b) => `${a.store_id}/${a.product_id}`.localeCompare(`${b.store_id}/${b.product_id}`));
  const storeVersions = Object.fromEntries(Object.entries(snap.store_versions ?? {}).sort(([a], [b]) => a.localeCompare(b)));
  return JSON.stringify({ products, store_versions: storeVersions, sales_ledger: snap.sales_ledger });
}

async function main(): Promise<void> {
  const args = parseArgs();
  const maxWaitMs = typeof args['max-wait'] === 'string' ? Number(args['max-wait']) : 60_000;
  const idleMs = typeof args.idle === 'string' ? Number(args.idle) : 2500;

  const before = await catalogSnapshot();
  const beforeNorm = normalizeSnapshot(before);
  console.log(
    `Catalog before replay: products=${before.products.length} stores=${Object.keys(before.store_versions).length} processed_events=${before.processed_events} sales=${JSON.stringify(before.sales_ledger)}`,
  );
  if (args.dry) {
    console.log('Dry run only; pass --reset (default) to rebuild.');
    return;
  }
  if (args.reset === 'false') {
    console.log('Refusing to replay without reset; projections use strict version guards and would ignore replays.');
    process.exit(1);
  }

  await internalPost('/internal/replay/reset');
  console.log('Catalog projection reset. Replaying inventory.events from earliest offset...');

  const kafka = createKafka('blinkut-catalog-replay', cfg.kafkaBrokers);
  const consumer = kafka.consumer({ groupId: `catalog-replay-${Date.now()}`, sessionTimeout: 10_000 });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPICS.INVENTORY, fromBeginning: true });

  let lastMessageAt = Date.now();
  let received = 0;
  let applied = 0;
  let duplicates = 0;
  let rejectedInvalid = 0;
  const errors: string[] = [];

  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ message }) => {
      lastMessageAt = Date.now();
      if (!message.value) return;
      received++;
      try {
        const event = parseEvent(message.value);
        const result = await applyWithRetry(event);
        if (result === 'processed') applied++;
        else duplicates++;
      } catch (err) {
        if (isSchemaRejection(err)) {
          // Poison events that exhausted consumer retries live in the DLQ and never affected the projection.
          rejectedInvalid++;
        } else {
          errors.push(err instanceof Error ? err.message : String(err));
        }
      }
    },
  });

  const startedAt = Date.now();
  while (Date.now() - startedAt < maxWaitMs) {
    await sleep(100);
    const idleFor = Date.now() - lastMessageAt;
    if (received > 0 && idleFor >= idleMs) break;
    if (received === 0 && Date.now() - startedAt >= 3500) break;
  }
  await consumer.disconnect().catch(() => undefined);

  const after = await catalogSnapshot();
  const afterNorm = normalizeSnapshot(after);
  const identical = beforeNorm === afterNorm;
  console.log(
    `Replayed ${received} event(s): applied=${applied} skipped_stale_or_duplicate=${duplicates} rejected_invalid_poison=${rejectedInvalid} errors=${errors.length}`,
  );
  console.log(
    `Catalog after replay:  products=${after.products.length} stores=${Object.keys(after.store_versions).length} processed_events=${after.processed_events} sales=${JSON.stringify(after.sales_ledger)}`,
  );
  console.log(`Projection identical to pre-replay snapshot: ${identical ? 'YES' : 'NO'}`);

  if (args.json) {
    console.log(JSON.stringify({ received, applied, duplicates, rejected_invalid: rejectedInvalid, errors, identical, before: JSON.parse(beforeNorm), after: JSON.parse(afterNorm) }, null, 2));
  }

  if (errors.length > 0) {
    console.error('Errors during replay:', errors.slice(0, 10));
    process.exit(1);
  }
  if (!identical) {
    let i = 0;
    while (i < beforeNorm.length && i < afterNorm.length && beforeNorm[i] === afterNorm[i]) i++;
    console.error(`First difference at char ${i}:`);
    console.error(`  before: ...${beforeNorm.slice(Math.max(0, i - 120), i + 240)}...`);
    console.error(`  after:  ...${afterNorm.slice(Math.max(0, i - 120), i + 240)}...`);
    process.exit(1);
  }
  console.log('REPLAY VERIFIED: catalog projection rebuilt from the event log and matches the pre-replay state.');
}

main().catch((err) => {
  console.error(`replay-catalog failed: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
});
