import { execFile } from 'node:child_process';
import path from 'node:path';
import { promisify } from 'node:util';
import { fileURLToPath } from 'node:url';
import {
  EVENT_TYPES,
  TOPICS,
  createKafka,
  createProducer,
  makeEvent,
  type DlqRecord,
} from '@blinkut/shared';
import { CheckRunner, catalogSnapshot, cfg, sleep, waitFor } from './lib';

const execFileAsync = promisify(execFile);
const HERE = path.dirname(fileURLToPath(import.meta.url));
const TSX_BIN = path.join(HERE, '..', '..', 'node_modules', '.bin', 'tsx');
const DLQ_CLI = path.join(HERE, 'dlq.ts');

/** Run the real DLQ tool (the same CLI operators use) and return its JSON view. */
async function scanDlq(): Promise<{ count: number; messages: Array<{ index: number; dlq_topic: string; record: DlqRecord | null }> }> {
  const { stdout } = await execFileAsync(TSX_BIN, [DLQ_CLI, '--json'], {
    cwd: path.join(HERE, '..'),
    timeout: 30_000,
    maxBuffer: 8 * 1024 * 1024,
    env: process.env,
  });
  return JSON.parse(stdout);
}

async function replayIndex(index: number): Promise<string> {
  const { stdout } = await execFileAsync(TSX_BIN, [DLQ_CLI, '--replay', String(index)], {
    cwd: path.join(HERE, '..'),
    timeout: 30_000,
    maxBuffer: 4 * 1024 * 1024,
    env: process.env,
  });
  return stdout.trim();
}

/**
 * DLQ + replay demo:
 *  1. Publishes a poison event (schema-invalid payload) to inventory.events. The catalog consumer retries it,
 *     routes it to inventory.events.dlq, and keeps consuming later events.
 *  2. Simulates a valid projection event that previously exhausted retries (its DLQ record is written to
 *     inventory.events.dlq). `pnpm dlq` lists both; replaying only the valid record republishes it to
 *     inventory.events and the catalog projection catches up.
 *  3. Confirms the poison record is still retained in the DLQ for audit.
 */
async function main(): Promise<void> {
  const suite = new CheckRunner('Blinkut DLQ demo');
  const runId = Date.now().toString(36);
  const poisonStore = `dlq-poison-${runId}`;
  const poisonProduct = `phone-poison-${runId}`;
  const goodStore = `dlq-good-${runId}`;
  const goodProduct = `phone-good-${runId}`;

  const kafka = createKafka('blinkut-dlq-demo', cfg.kafkaBrokers);
  const producer = await createProducer(kafka);

  // 1) Poison: valid envelope, invalid data (stock_version must be >= 1 per the event schema).
  const poisonEvent = makeEvent(
    EVENT_TYPES.STOCK_RESERVED,
    {
      store_id: poisonStore,
      product_id: poisonProduct,
      product: { name: 'Poison Phone', price_cents: 49900, currency: 'INR' },
      on_hand: 3,
      reserved: 1,
      sold: 0,
      available: 2,
      stock_version: 0,
      reservation_id: `res_poison_${runId}`,
      user_id: `user_poison_${runId}`,
      qty: 1,
      expires_at: new Date(Date.now() + 30_000).toISOString(),
      order_id: null,
    },
    { producer: 'dlq-demo', correlationId: `corr_poison_${runId}`, causationId: `corr_poison_${runId}` },
  );

  // 2) Valid event whose original delivery failed (simulated transient outage). It is placed on the DLQ as a
  //    DlqRecord, exactly as the consumer writes records after exhausting retries.
  const goodEvent = makeEvent(
    EVENT_TYPES.PRODUCT_SEEDED,
    {
      store_id: goodStore,
      product_id: goodProduct,
      product: { name: 'Replayed Phone', price_cents: 32900, currency: 'INR' },
      on_hand: 7,
      reserved: 0,
      sold: 0,
      available: 7,
      stock_version: 1,
    },
    { producer: 'dlq-demo', correlationId: `corr_good_${runId}`, causationId: `corr_good_${runId}` },
  );
  const goodDlqRecord: DlqRecord = {
    original_topic: TOPICS.INVENTORY,
    original_key: `${goodStore}:${goodProduct}`,
    original_event: goodEvent,
    consumer: 'catalog-projection',
    error: 'simulated: catalog database temporarily unavailable during original delivery',
    attempts: 3,
    failed_at: new Date().toISOString(),
  };

  console.log(`Producing poison event ${poisonEvent.id} -> ${TOPICS.INVENTORY}`);
  await producer.send({
    topic: TOPICS.INVENTORY,
    acks: -1,
    messages: [{ key: `${poisonStore}:${poisonProduct}`, value: JSON.stringify(poisonEvent) }],
  });
  console.log(`Producing valid DLQ record for event ${goodEvent.id} -> ${TOPICS.INVENTORY_DLQ}`);
  await producer.send({
    topic: TOPICS.INVENTORY_DLQ,
    acks: -1,
    messages: [
      {
        key: `${goodStore}:${goodProduct}`,
        value: JSON.stringify(goodDlqRecord),
        headers: { 'x-original-topic': TOPICS.INVENTORY, 'x-consumer': 'catalog-projection' },
      },
    ],
  });

  let poisonIndex = -1;
  let goodIndex = -1;
  const scan = await waitFor(
    async () => {
      const result = await scanDlq();
      const p = result.messages.find((m) => (m.record?.original_event as any)?.id === poisonEvent.id);
      const g = result.messages.find((m) => (m.record?.original_event as any)?.id === goodEvent.id);
      if (p) poisonIndex = p.index;
      if (g) goodIndex = g.index;
      return p && g ? result : null;
    },
    { timeoutMs: 30_000, intervalMs: 1500, label: 'poison + valid records to appear in DLQ' },
  );

  const poisonRow = scan.messages.find((m) => m.index === poisonIndex)!;
  const goodRow = scan.messages.find((m) => m.index === goodIndex)!;
  console.log(`\nDLQ contents (${scan.count} record(s) total):`);
  for (const m of scan.messages) {
    const r = m.record;
    const orig = r?.original_event as any;
    console.log(
      `  [${m.index}] ${m.dlq_topic} consumer=${r?.consumer ?? '?'} attempts=${r?.attempts ?? '?'} original_topic=${r?.original_topic ?? '?'} event=${orig?.id ?? '?'} (${orig?.type ?? '?'}) error=${r?.error ?? 'unparseable'}`,
    );
  }

  suite.check(
    'poison event routed to inventory.events.dlq after consumer retries',
    poisonRow.dlq_topic === TOPICS.INVENTORY_DLQ && poisonRow.record?.consumer === 'catalog-projection' && poisonRow.record?.attempts === 3,
    `dlq_topic=${poisonRow.dlq_topic} attempts=${poisonRow.record?.attempts} error=${String(poisonRow.record?.error).slice(0, 80)}`,
  );
  const catalogBefore = await catalogSnapshot();
  const goodBefore = (catalogBefore.products as any[]).find((p) => p.store_id === goodStore && p.product_id === goodProduct);
  suite.check('valid event is not yet projected (sitting in DLQ)', goodBefore === undefined);

  // 3) Replay ONLY the valid record through the operator CLI.
  console.log(`\n$ pnpm dlq -- --replay ${goodIndex}`);
  const replayOut = await replayIndex(goodIndex);
  console.log(replayOut.split('\n').map((l) => `  ${l}`).join('\n'));
  suite.check('replay CLI republished the valid record to inventory.events', replayOut.includes(goodEvent.id) && replayOut.includes('Replayed 1 DLQ message'));

  const projected = await waitFor(
    async () => {
      const snap = await catalogSnapshot();
      const p = (snap.products as any[]).find((x) => x.store_id === goodStore && x.product_id === goodProduct);
      return p && p.stock === 7 && p.stock_version === 1 ? p : null;
    },
    { timeoutMs: 15_000, intervalMs: 250, label: 'catalog projection of replayed event' },
  );
  suite.check('catalog projection applied the replayed event (stock=7, version=1)', projected.stock === 7 && projected.stock_version === 1, `stock=${projected.stock} stock_version=${projected.stock_version} name=${projected.name}`);

  // 4) DLQ records are retained for audit; the poison record was not replayed and stays put.
  const after = await scanDlq();
  const poisonStill = after.messages.find((m) => (m.record?.original_event as any)?.id === poisonEvent.id);
  const goodStill = after.messages.find((m) => (m.record?.original_event as any)?.id === goodEvent.id);
  suite.check('DLQ records retained for audit after replay (originals not deleted)', Boolean(poisonStill) && Boolean(goodStill), `dlq_count=${after.count}`);
  const again = await replayIndex(goodIndex);
  await sleep(1500);
  const snapAfterDup = await catalogSnapshot();
  const pAfterDup = (snapAfterDup.products as any[]).find((x) => x.store_id === goodStore && x.product_id === goodProduct);
  suite.check('replaying the same record again is idempotent (consumer inbox dedupe)', again.includes('Replayed 1') && pAfterDup.stock === 7 && pAfterDup.stock_version === 1, `stock=${pAfterDup?.stock} version=${pAfterDup?.stock_version} dlq_events_processed_for_store=${(snapAfterDup.products as any[]).filter((x) => x.store_id === goodStore).length}`);

  await producer.disconnect();

  const summary = suite.summary();
  if (summary.failed > 0) process.exit(1);
}

main().catch((err) => {
  console.error(`dlq demo failed: ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
  process.exit(1);
});
