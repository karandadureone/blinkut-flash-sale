import { CheckRunner, evalSetup, evalState, reserve } from './lib';

async function main(): Promise<void> {
  const suite = new CheckRunner('Nearest-store fulfilment demo');
  const suffix = Date.now().toString(36);
  const productId = `shared-demo-${suffix}`;
  const storeA = `store-north-${suffix}`;
  const storeB = `store-south-${suffix}`;
  const setupA = await evalSetup({ store_id: storeA, product_id: productId, stock: 1, users: 1, name: 'Blinkut Flash Phone (shared SKU)' });
  await evalSetup({ store_id: storeB, product_id: productId, stock: 3, users: 1, name: 'Blinkut Flash Phone (shared SKU)' });
  const user = setupA.users[0]!;
  console.log(`Product ${productId}: ${storeA} stock=1, ${storeB} stock=3`);

  const first = await reserve(user.token, { store_id: storeA, product_id: productId, qty: 1 });
  suite.check('reserve from requested store succeeds', first.status === 201 && first.body.store_id === storeA, `status=${first.status} store=${first.body?.store_id}`);

  const soldOut = await reserve(user.token, { store_id: storeA, product_id: productId, qty: 1 });
  suite.check('without opt-in: sold-out store returns 409 SOLD_OUT', soldOut.status === 409 && soldOut.body?.error?.code === 'SOLD_OUT', `status=${soldOut.status} code=${soldOut.body?.error?.code}`);

  const optIn = await reserve(user.token, { store_id: storeA, product_id: productId, qty: 1, allow_nearest_store: true });
  suite.check(
    'with opt-in (allow_nearest_store=true): fulfilled by the other store',
    optIn.status === 201 && optIn.body.fulfilled_from_other_store === true && optIn.body.fulfilled_by_store_id === storeB && optIn.body.store_id === storeB,
    `status=${optIn.status} fulfilled_by=${optIn.body?.fulfilled_by_store_id}`,
  );

  const stateA = (await evalState(storeA, productId)).body;
  const stateB = (await evalState(storeB, productId)).body;
  suite.check('requested store fully reserved (available=0)', stateA.available === 0 && stateA.reserved === 1, JSON.stringify({ available: stateA.available, reserved: stateA.reserved }));
  suite.check('fulfilling store reserved one unit (available=2)', stateB.available === 2 && stateB.reserved === 1, JSON.stringify({ available: stateB.available, reserved: stateB.reserved }));

  const summary = suite.summary();
  if (summary.failed > 0) process.exit(1);
}

main().catch((err) => {
  console.error(`nearest-store demo failed: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
});
