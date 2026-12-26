import { catalogSnapshot, cfg, evalSetup } from './lib';

async function main(): Promise<void> {
  console.log(`Seeding demo data through ${cfg.publicBaseUrl} ...`);
  const flash = await evalSetup({
    store_id: 'demo',
    product_id: 'flash-1',
    stock: 25,
    users: 30,
    name: 'Blinkut Flash Phone 5G (128GB)',
    price_cents: 49900,
    currency: 'INR',
  });
  console.log(
    `  demo/flash-1: stock=${flash.stock} stock_version=${flash.stock_version} catalog_synced=${flash.catalog_synced} users=${flash.users.length} (waiting room flagged)`,
  );

  const regular = await evalSetup({
    store_id: 'demo-store',
    product_id: 'smartwatch-1',
    stock: 100,
    users: 5,
    name: 'Blinkut Smartwatch Active',
    price_cents: 129900,
    currency: 'INR',
  });
  console.log(
    `  demo-store/smartwatch-1: stock=${regular.stock} stock_version=${regular.stock_version} catalog_synced=${regular.catalog_synced} users=${regular.users.length}`,
  );
  console.log(`  demo user token (first user): ${flash.users[0]!.token.slice(0, 40)}...`);
  try {
    const snap = await catalogSnapshot();
    console.log(`  catalog snapshot: products=${snap.products.length} stores=${Object.keys(snap.store_versions).length}`);
  } catch {
    // catalog snapshot requires the internal port; harmless when tools run remotely
  }
  console.log('Demo seed complete. Example users/tokens are printed by eval/setup when you call it in your tests.');
}

main().catch((err) => {
  console.error(`seed-demo failed: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
});
