import { CheckRunner, cfg, request, sleep, waitFor } from './lib';

function internal<T = any>(path: string, method = 'GET', body?: unknown): ReturnType<typeof request<T>> {
  return request<T>(cfg.publicBaseUrl, method, path, { internal: true, body, timeoutMs: 20000 });
}

async function snapshot(): Promise<any> {
  const res = await internal('/internal/snapshot');
  if (!res.ok) throw new Error(`snapshot failed: HTTP ${res.status} ${res.text.slice(0, 200)}`);
  return res.body;
}

async function dlqList(): Promise<{ count: number; events: any[] }> {
  const res = await internal('/internal/dlq?limit=1000');
  if (!res.ok) throw new Error(`dlq list failed: HTTP ${res.status} ${res.text.slice(0, 200)}`);
  return res.body;
}

function dlqMetricSum(metrics: string): number {
  let sum = 0;
  for (const line of metrics.split('\n')) {
    if (!line.startsWith('dlq_events_total')) continue;
    const parts = line.trim().split(/\s+/);
    sum += Number(parts[parts.length - 1] ?? 0) || 0;
  }
  return sum;
}

async function main(): Promise<void> {
  const suite = new CheckRunner('Blinkut Worker DLQ + replay demo');
  const runId = Date.now().toString(36);
  const poisonStore = `worker-dlq-poison-${runId}`;
  const poisonProduct = `phone-poison-${runId}`;
  const goodStore = `worker-dlq-good-${runId}`;
  const goodProduct = `phone-good-${runId}`;
  console.log(`Target: ${cfg.publicBaseUrl}`);

  const metricsBeforeRes = await request<string>(cfg.publicBaseUrl, 'GET', '/metrics');
  const dlqMetricBefore = dlqMetricSum(String(metricsBeforeRes.text ?? ''));
  const dlqBefore = await dlqList();

  // 1) Poison event through the outbox: valid envelope, invalid data (stock_version must be >= 1).
  const poisonEventId = `evt_poison_${runId}`;
  const poisonEvent = {
    id: poisonEventId,
    type: 'inventory.stock.reserved.v1',
    occurred_at: new Date().toISOString(),
    producer: 'worker-dlq-demo',
    correlation_id: `corr_poison_${runId}`,
    causation_id: `corr_poison_${runId}`,
    data: {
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
  };
  const enqueue = await internal('/internal/eval/outbox', 'POST', {
    topic: 'inventory.events',
    key: `${poisonStore}:${poisonProduct}`,
    event: poisonEvent,
  });
  suite.check(
    'poison event accepted into the outbox test hook',
    enqueue.status === 200 && enqueue.body?.enqueued === true,
    `HTTP ${enqueue.status} event=${poisonEventId}`,
  );

  const poisonRow = await waitFor(
    async () => {
      const list = await dlqList();
      return list.events.find((e) => e.original_event?.id === poisonEventId) ?? null;
    },
    { timeoutMs: 10_000, intervalMs: 200, label: 'poison event in DLQ' },
  );
  suite.check(
    'poison event routed to inventory.events.dlq with consumer metadata and error',
    poisonRow.dlq_topic === 'inventory.events.dlq' &&
      poisonRow.consumer === 'catalog-projection' &&
      Number(poisonRow.attempts) >= 1 &&
      typeof poisonRow.error === 'string' &&
      poisonRow.error.includes('stock_version'),
    `dlq_id=${poisonRow.id} attempts=${poisonRow.attempts} error=${String(poisonRow.error).replace(/\s+/g, ' ').slice(0, 100)}`,
  );

  const metricsAfterRes = await request<string>(cfg.publicBaseUrl, 'GET', '/metrics');
  const dlqMetricAfter = dlqMetricSum(String(metricsAfterRes.text ?? ''));
  suite.check(
    'dlq_events_total counter increments for the routed poison event',
    dlqMetricAfter > dlqMetricBefore,
    `${dlqMetricBefore} -> ${dlqMetricAfter}`,
  );
  const dlqAfterPoison = await dlqList();
  suite.check(
    'DLQ list count grows by the routed record',
    dlqAfterPoison.count >= dlqBefore.count + 1,
    `${dlqBefore.count} -> ${dlqAfterPoison.count}`,
  );

  // 2) Replaying the poison row stays rejected and the record is retained for audit.
  const poisonReplay = await internal(`/internal/dlq/${poisonRow.id}/replay`, 'POST', {});
  suite.check(
    'poison DLQ record cannot be replayed (422 DLQ_REPLAY_FAILED)',
    poisonReplay.status === 422 && poisonReplay.body?.error?.code === 'DLQ_REPLAY_FAILED',
    `HTTP ${poisonReplay.status}`,
  );

  // 3) Valid event whose original delivery failed (simulated) sits in the DLQ. Replay republishes it.
  const goodEventId = `evt_good_${runId}`;
  const goodEvent = {
    id: goodEventId,
    type: 'inventory.product.seeded.v1',
    occurred_at: new Date().toISOString(),
    producer: 'worker-dlq-demo',
    correlation_id: `corr_good_${runId}`,
    causation_id: `corr_good_${runId}`,
    data: {
      store_id: goodStore,
      product_id: goodProduct,
      product: { name: 'Replayed Phone', price_cents: 32900, currency: 'INR' },
      on_hand: 7,
      reserved: 0,
      sold: 0,
      available: 7,
      stock_version: 1,
    },
  };
  const seed = await internal('/internal/eval/dlq', 'POST', {
    original_topic: 'inventory.events',
    original_key: `${goodStore}:${goodProduct}`,
    event: goodEvent,
    consumer: 'catalog-projection',
    error: 'simulated: catalog projection temporarily unavailable during original delivery',
    attempts: 3,
  });
  suite.check(
    'valid DLQ record seeded for replay',
    seed.status === 200 && Number(seed.body?.id) > 0,
    `dlq_id=${seed.body?.id} event=${goodEventId}`,
  );
  const goodDlqId = Number(seed.body?.id);
  const dlqBeforeReplay = await dlqList();
  const dlqCountBeforeReplay = dlqBeforeReplay.count;

  const beforeReplay = await snapshot();
  const goodBefore = (beforeReplay.products as any[]).find(
    (p) => p.store_id === goodStore && p.product_id === goodProduct,
  );
  suite.check('valid event is not yet projected (sitting in DLQ)', goodBefore === undefined);

  const goodReplay = await internal(`/internal/dlq/${goodDlqId}/replay`, 'POST', {});
  suite.check(
    'DLQ replay applies the valid event to the catalog projection',
    goodReplay.status === 200 && goodReplay.body?.result === 'processed',
    `HTTP ${goodReplay.status} result=${goodReplay.body?.result}`,
  );

  const projected = await snapshot();
  const p = (projected.products as any[]).find((x) => x.store_id === goodStore && x.product_id === goodProduct);
  suite.check(
    'replayed projection has stock=7, stock_version=1, name=Replayed Phone',
    p && p.stock === 7 && p.stock_version === 1 && p.name === 'Replayed Phone',
    p ? `stock=${p.stock} stock_version=${p.stock_version} name=${p.name}` : 'missing',
  );

  const afterReplayList = await dlqList();
  const poisonStill = afterReplayList.events.find((e) => e.original_event?.id === poisonEventId);
  const goodStill = afterReplayList.events.find((e) => e.original_event?.id === goodEventId);
  suite.check(
    'DLQ records retained for audit after replay (originals not deleted)',
    Boolean(poisonStill) &&
      Boolean(goodStill) &&
      afterReplayList.count === dlqCountBeforeReplay &&
      afterReplayList.count >= dlqAfterPoison.count + 1,
    `dlq_count=${afterReplayList.count}`,
  );

  const goodAgain = await internal(`/internal/dlq/${goodDlqId}/replay`, 'POST', {});
  await sleep(100);
  const projectedAgain = await snapshot();
  const productsForStore = (projectedAgain.products as any[]).filter((x) => x.store_id === goodStore);
  suite.check(
    'replaying the same DLQ record again is idempotent (consumer inbox dedupe)',
    goodAgain.status === 200 &&
      goodAgain.body?.result === 'duplicate' &&
      productsForStore.length === 1 &&
      productsForStore[0].stock === 7 &&
      productsForStore[0].stock_version === 1,
    `result=${goodAgain.body?.result} stock=${productsForStore[0]?.stock} version=${productsForStore[0]?.stock_version}`,
  );

  const summary = suite.summary();
  if (summary.failed > 0) process.exit(1);
}

main().catch((err) => {
  console.error(`worker-dlq failed: ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
  process.exit(1);
});
