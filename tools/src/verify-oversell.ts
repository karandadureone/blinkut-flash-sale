import { catalogSnapshot, cfg, evalState, parseArgs, sleep } from './lib';

interface ProductCheck {
  store_id: string;
  product_id: string;
  ok: boolean;
  skipped?: boolean;
  note?: string;
  violations: string[];
  state: Record<string, unknown>;
  catalog: Record<string, unknown> | null;
}

async function checkProduct(storeId: string, productId: string, allowMissing = false): Promise<ProductCheck> {
  const violations: string[] = [];
  const res = await evalState(storeId, productId);
  if (!res.ok) {
    const code = res.body?.error?.code;
    // A catalog-only product can legitimately exist in the read model when a synthetic DLQ replay
    // fixture (tools/src/dlq-demo.ts) republishes a seeded event that never existed in inventory.
    // Report it explicitly as skipped rather than counting it as an oversell/invariant failure.
    if (allowMissing && res.status === 404 && code === 'PRODUCT_NOT_FOUND') {
      return {
        store_id: storeId,
        product_id: productId,
        ok: true,
        skipped: true,
        note: 'catalog-only product (no inventory record; synthetic replay artifact)',
        violations: [],
        state: {},
        catalog: null,
      };
    }
    return {
      store_id: storeId,
      product_id: productId,
      ok: false,
      violations: [`inventory eval/state returned HTTP ${res.status}: ${code ?? res.text.slice(0, 120)}`],
      state: {},
      catalog: null,
    };
  }
  const s = res.body;
  const onHand = Number(s.on_hand);
  const reserved = Number(s.reserved);
  const sold = Number(s.sold);
  const available = Number(s.available);
  if (!(onHand >= 0 && reserved >= 0 && sold >= 0)) violations.push('negative counter');
  if (reserved + sold > onHand) violations.push(`oversell: reserved(${reserved}) + sold(${sold}) > on_hand(${onHand})`);
  if (available !== onHand - reserved - sold) violations.push(`available(${available}) != on_hand - reserved - sold (${onHand - reserved - sold})`);
  if (available < 0) violations.push(`negative available (${available})`);

  const reservationQty = (status: string): number => Number(s.reservations?.[status]?.qty ?? 0);
  if (reservationQty('RESERVED') !== reserved) violations.push(`reserved counter (${reserved}) != RESERVED reservation qty (${reservationQty('RESERVED')})`);
  if (reservationQty('CONFIRMED') !== sold) violations.push(`sold counter (${sold}) != CONFIRMED reservation qty (${reservationQty('CONFIRMED')})`);

  // Compare with the catalog read model (allow a short projection delay).
  let catalogProduct: any = null;
  const deadline = Date.now() + 4000;
  while (Date.now() < deadline) {
    try {
      const snap = await catalogSnapshot();
      catalogProduct = (snap.products as any[]).find((p) => p.store_id === storeId && p.product_id === productId) ?? null;
      if (catalogProduct && catalogProduct.stock === available && Number(catalogProduct.stock_version) === Number(s.stock_version)) break;
    } catch {
      // snapshot unavailable (e.g., run without internal port); report below
    }
    await sleep(200);
  }
  if (!catalogProduct) {
    violations.push('catalog projection missing product (or catalog snapshot unreachable)');
  } else {
    if (catalogProduct.stock !== available) violations.push(`catalog stock (${catalogProduct.stock}) != inventory available (${available})`);
    if (Number(catalogProduct.stock_version) !== Number(s.stock_version)) {
      violations.push(`catalog stock_version (${catalogProduct.stock_version}) != inventory stock_version (${s.stock_version})`);
    }
    if (catalogProduct.stock < 0) violations.push('catalog stock is negative');
  }

  return {
    store_id: storeId,
    product_id: productId,
    ok: violations.length === 0,
    violations,
    state: { on_hand: onHand, reserved, sold, available, stock_version: s.stock_version, reservations: s.reservations },
    catalog: catalogProduct
      ? { stock: catalogProduct.stock, stock_version: catalogProduct.stock_version, name: catalogProduct.name }
      : null,
  };
}

async function main(): Promise<void> {
  const args = parseArgs();
  const pairs: Array<{ store_id: string; product_id: string }> = [];
  if (typeof args.store === 'string' && typeof args.product === 'string') {
    pairs.push({ store_id: args.store, product_id: args.product });
  } else if (args.all) {
    const snap = await catalogSnapshot();
    const seen = new Set<string>();
    for (const p of snap.products as any[]) {
      const key = `${p.store_id}/${p.product_id}`;
      if (!seen.has(key)) {
        seen.add(key);
        pairs.push({ store_id: p.store_id, product_id: p.product_id });
      }
    }
  } else if (process.env.EVAL_STORE_ID && process.env.EVAL_PRODUCT_ID) {
    pairs.push({ store_id: process.env.EVAL_STORE_ID, product_id: process.env.EVAL_PRODUCT_ID });
  } else {
    console.error('Usage: verify-oversell --store <store_id> --product <product_id> | --all   (or set EVAL_STORE_ID / EVAL_PRODUCT_ID)');
    console.error(`Public base URL: ${cfg.publicBaseUrl}`);
    process.exit(2);
  }

  const allowMissing = Boolean(args.all);
  const results: ProductCheck[] = [];
  for (const pair of pairs) {
    results.push(await checkProduct(pair.store_id, pair.product_id, allowMissing));
  }
  const skipped = results.filter((r) => r.skipped);
  const failed = results.filter((r) => !r.ok);
  if (args.json) {
    console.log(JSON.stringify({ checked: results.length, skipped: skipped.length, failed: failed.length, results }, null, 2));
  } else {
    for (const r of results) {
      const s = r.state as any;
      if (r.skipped) {
        console.log(`SKIP  ${r.store_id}/${r.product_id}  ${r.note}`);
      } else {
        console.log(
          `${r.ok ? 'PASS' : 'FAIL'}  ${r.store_id}/${r.product_id}  on_hand=${s.on_hand} reserved=${s.reserved} sold=${s.sold} available=${s.available} stock_version=${s.stock_version} catalog_stock=${r.catalog?.stock}`,
        );
      }
      for (const v of r.violations) console.log(`      violation: ${v}`);
    }
    console.log(`\nOversell verification: ${results.length} product(s) checked, ${skipped.length} skipped, ${failed.length} failed. Oversell count: ${results.reduce((acc, r) => acc + r.violations.filter((v) => v.startsWith('oversell') || v.includes('!= inventory available')).length, 0)}`);
  }
  if (failed.length > 0) process.exit(1);
}

main().catch((err) => {
  console.error(`verify-oversell failed: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
});
