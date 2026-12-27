import { CheckRunner, cfg, parseArgs, request, sleep } from './lib';

function internal(path: string, method = 'GET', body?: unknown): ReturnType<typeof request> {
  return request(cfg.publicBaseUrl, method, path, { internal: true, body, timeoutMs: 30000 });
}

async function snapshot(): Promise<any> {
  const res = await internal('/internal/snapshot');
  if (!res.ok) throw new Error(`snapshot failed: HTTP ${res.status} ${res.text.slice(0, 200)}`);
  return res.body;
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
  const storeVersions = Object.fromEntries(
    Object.entries(snap.store_versions ?? {}).sort(([a], [b]) => a.localeCompare(b)),
  );
  return JSON.stringify({ products, store_versions: storeVersions, sales_ledger: snap.sales_ledger });
}

async function fetchAllInventoryEvents(): Promise<any[]> {
  const events: any[] = [];
  let after = 0;
  for (let page = 0; page < 100; page++) {
    const path = `/internal/outbox?topic=inventory.events&limit=2000${after > 0 ? `&after_id=${after}` : ''}`;
    const res = await internal(path);
    if (!res.ok) throw new Error(`outbox export failed: HTTP ${res.status} ${res.text.slice(0, 200)}`);
    const body = res.body as { events: Array<{ event: any }>; next_after_id: number | null; total: number };
    for (const row of body.events) events.push(row.event);
    if (!body.next_after_id) break;
    after = body.next_after_id;
  }
  return events;
}

async function main(): Promise<void> {
  parseArgs();
  const suite = new CheckRunner('Blinkut Worker catalog replay');

  const before = await snapshot();
  const beforeNorm = normalizeSnapshot(before);
  console.log(
    `Target: ${cfg.publicBaseUrl}\nCatalog before replay: products=${before.products.length} stores=${Object.keys(before.store_versions).length} processed_events=${before.processed_events} sales=${JSON.stringify(before.sales_ledger)}`,
  );

  const events = await fetchAllInventoryEvents();
  suite.check('exported inventory.events from the Durable Object outbox', events.length > 0, `events=${events.length}`);

  const reset = await internal('/internal/replay/reset', 'POST', {});
  suite.check(
    'POST /internal/replay/reset clears the catalog projection',
    reset.ok && (reset.body as any)?.reset === true,
    `HTTP ${reset.status}`,
  );
  const empty = await snapshot();
  suite.check(
    'catalog projection is empty after reset',
    empty.products.length === 0 && empty.processed_events === 0 && Object.keys(empty.store_versions).length === 0,
    `products=${empty.products.length} processed_events=${empty.processed_events}`,
  );

  let applied = 0;
  let duplicates = 0;
  let rejectedInvalid = 0;
  const errors: string[] = [];
  for (const event of events) {
    const res = await internal('/internal/replay/apply', 'POST', event);
    if (res.status >= 400 && res.status < 500 && res.status !== 408 && res.status !== 429) {
      rejectedInvalid++;
    } else if (res.ok) {
      const result = (res.body as any)?.result;
      if (result === 'processed') applied++;
      else duplicates++;
    } else {
      errors.push(`HTTP ${res.status} ${res.text.slice(0, 160)}`);
    }
  }
  console.log(
    `Replayed ${events.length} event(s): applied=${applied} skipped_stale_or_duplicate=${duplicates} rejected_invalid=${rejectedInvalid} errors=${errors.length}`,
  );

  const after = await snapshot();
  const afterNorm = normalizeSnapshot(after);
  console.log(
    `Catalog after replay:  products=${after.products.length} stores=${Object.keys(after.store_versions).length} processed_events=${after.processed_events} sales=${JSON.stringify(after.sales_ledger)}`,
  );
  suite.check('replay completed without transport/5xx errors', errors.length === 0, errors.slice(0, 3).join('; '));
  suite.check('projection is byte-identical to the pre-replay snapshot', beforeNorm === afterNorm);
  if (beforeNorm !== afterNorm) {
    let i = 0;
    while (i < beforeNorm.length && i < afterNorm.length && beforeNorm[i] === afterNorm[i]) i++;
    console.error(`First difference at char ${i}:`);
    console.error(`  before: ...${beforeNorm.slice(Math.max(0, i - 120), i + 240)}...`);
    console.error(`  after:  ...${afterNorm.slice(Math.max(0, i - 120), i + 240)}...`);
  }

  await sleep(10);
  const summary = suite.summary();
  if (summary.failed > 0) process.exit(1);
}

main().catch((err) => {
  console.error(`worker-replay failed: ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
  process.exit(1);
});
