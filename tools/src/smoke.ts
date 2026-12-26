import {
  cfg,
  checkout,
  evalSetup,
  getCatalog,
  getOrder,
  notificationCount,
  request,
  reserve,
  sleep,
  waitFor,
  waitForCatalogStock,
} from './lib';

async function main(): Promise<void> {
  console.log(`Blinkut smoke test against ${cfg.publicBaseUrl}`);
  const health = await request<string>(cfg.publicBaseUrl, 'GET', '/healthz');
  if (health.status !== 200) throw new Error(`healthz returned HTTP ${health.status}`);

  const suffix = Date.now().toString(36);
  const storeId = `smoke-store-${suffix}`;
  const productId = `smoke-product-${suffix}`;
  const setup = await evalSetup({ store_id: storeId, product_id: productId, stock: 3, users: 2, name: 'Smoke Test Phone', price_cents: 49900 });
  const [user] = setup.users;
  console.log(`Seeded ${storeId}/${productId} stock=${setup.stock} stock_version=${setup.stock_version} catalog_synced=${setup.catalog_synced}`);

  const catalog = await getCatalog(user!.token, storeId);
  if (catalog.status !== 200) throw new Error(`catalog returned HTTP ${catalog.status}: ${catalog.text.slice(0, 200)}`);
  const product = (catalog.body.products as any[]).find((p) => p.product_id === productId);
  if (!product || product.stock !== 3) throw new Error(`catalog does not show seeded product/stock: ${JSON.stringify(product)}`);
  console.log(`Catalog OK (x-cache=${catalog.headers.get('x-cache')}, stock=${product.stock})`);

  let confirmedOrder: any = null;
  let attempts = 0;
  for (attempts = 1; attempts <= 8 && !confirmedOrder; attempts++) {
    const res = await reserve(user!.token, { store_id: storeId, product_id: productId, qty: 1 }, { idempotencyKey: `smoke-res-${suffix}-${attempts}` });
    if (res.status !== 201) throw new Error(`reserve failed: HTTP ${res.status} ${res.text.slice(0, 300)}`);
    const reservationId = res.body.reservation_id as string;
    const chk = await checkout(user!.token, reservationId, `smoke-chk-${suffix}-${attempts}`);
    if (chk.status !== 201) throw new Error(`checkout failed: HTTP ${chk.status} ${chk.text.slice(0, 300)}`);
    const orderId = chk.body.id as string;
    console.log(`Attempt ${attempts}: reservation=${reservationId} order=${orderId} status=${chk.body.status} payment=${chk.body.payment?.payment_id} (${chk.body.payment?.status})`);
    const final = await waitFor(
      async () => {
        const o = await getOrder(user!.token, orderId);
        if (!o.ok) return null;
        if (['CONFIRMED', 'PAYMENT_FAILED', 'CANCELLED', 'REFUNDED'].includes(o.body.status)) return o.body;
        return null;
      },
      { timeoutMs: 20_000, intervalMs: 200, label: `order ${orderId} terminal state` },
    );
    console.log(`  -> order ${final.id} settled as ${final.status}`);
    if (final.status === 'CONFIRMED') confirmedOrder = final;
    else console.log('  -> simulated payment did not succeed; retrying with a fresh reservation');
  }
  if (!confirmedOrder) throw new Error(`Order was not confirmed after ${attempts - 1} attempts (PSP failure rate may be 100%)`);

  const notif = await waitFor(
    async () => {
      const n = await notificationCount(confirmedOrder.id);
      return n.count >= 1 ? n : null;
    },
    { timeoutMs: 8000, intervalMs: 200, label: 'notification' },
  );
  if (notif.count !== 1) throw new Error(`expected exactly 1 notification for ${confirmedOrder.id}, got ${notif.count}`);

  await waitForCatalogStock(user!.token, storeId, productId, (p) => p.stock === 2, 5000);
  await sleep(200);
  const stateRes = await request(cfg.publicBaseUrl, 'GET', `/api/eval/state?store_id=${storeId}&product_id=${productId}`);
  const state = stateRes.body;
  if (state.available !== 2 || state.sold !== 1 || state.reserved !== 0) {
    throw new Error(`unexpected inventory state after confirmation: ${stateRes.text}`);
  }
  console.log(`Notifications=${notif.count}, inventory state: on_hand=${state.on_hand} reserved=${state.reserved} sold=${state.sold} available=${state.available}`);
  console.log(`\nSMOKE PASS — order ${confirmedOrder.id} CONFIRMED, catalog synced, notification delivered once.`);
}

main().catch((err) => {
  console.error(`\nSMOKE FAIL — ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
});
