import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { fileURLToPath } from 'node:url';
import {
  CheckRunner,
  cfg,
  checkout,
  evalSetup,
  evalState,
  getCatalog,
  getOrder,
  notificationCount,
  reserve,
  setPspConfig,
  sleep,
  waitFor,
  waitForCatalogStock,
} from './lib';

const execFileAsync = promisify(execFile);
const REPO_ROOT = fileURLToPath(new URL('../../', import.meta.url));
const COMPOSE_FILE = 'deploy/docker-compose.yml';
const TERMINAL = ['CONFIRMED', 'PAYMENT_FAILED', 'CANCELLED', 'REFUNDED'];

async function compose(...args: string[]): Promise<string> {
  const { stdout, stderr } = await execFileAsync('docker', ['compose', '-f', COMPOSE_FILE, ...args], {
    cwd: REPO_ROOT,
    timeout: 120_000,
    maxBuffer: 4 * 1024 * 1024,
  });
  return `${stdout}${stderr}`.trim();
}

async function waitServiceReady(service: string, probeUrl: string, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(probeUrl, { signal: AbortSignal.timeout(1500) });
      if (res.ok) return;
    } catch {
      // not ready yet
    }
    await sleep(400);
  }
  throw new Error(`${service} did not become ready at ${probeUrl} within ${timeoutMs}ms`);
}

async function terminalOrder(token: string, orderId: string, timeoutMs = 30_000): Promise<any> {
  return waitFor(
    async () => {
      const res = await getOrder(token, orderId);
      if (!res.ok) return null;
      return TERMINAL.includes(res.body?.status) ? res.body : null;
    },
    { timeoutMs, intervalMs: 250, label: `order ${orderId} terminal` },
  );
}

/**
 * Chaos / recovery demo. Deliberately kills services mid-flow and proves the system converges without
 * losing or duplicating effects:
 *   1. catalog down while a sale is confirmed -> event log + outbox hold the projection; catalog catches up on restart.
 *   2. notification worker down while an order confirms -> notification arrives once after restart (exactly-once effect).
 *   3. checkout stopped mid-saga -> PSP webhook delivery retries until checkout returns, order confirms, single notification.
 */
async function main(): Promise<void> {
  const suite = new CheckRunner('Blinkut chaos recovery');
  const runId = Date.now().toString(36);

  try {
    await setPspConfig({ force_outcome: 'success', failure_rate: 0, min_delay_ms: 150, max_delay_ms: 350 });

    // ---------------------------------------------------------------------
    suite.section('1. Catalog outage during a confirmed sale (projection catches up after restart)');
    // ---------------------------------------------------------------------
    try {
      const storeId = `chaos-cat-${runId}`;
      const productId = `phone-cat-${runId}`;
      const setup = await evalSetup({ store_id: storeId, product_id: productId, stock: 1, users: 1, name: 'Chaos Catalog Phone', price_cents: 49900 });
      const user = setup.users[0]!;
      const before = await getCatalog(user.token, storeId);
      suite.check('catalog healthy before outage', before.status === 200 && before.body.products[0]?.stock === 1, `status=${before.status}`);

      console.log('  ... stopping catalog container');
      await compose('stop', 'catalog');
      let catalogDown = false;
      try {
        const res = await getCatalog(user.token, storeId);
        catalogDown = res.status >= 500 || res.status === 502 || res.status === 503 || res.status === 404;
      } catch {
        catalogDown = true;
      }
      suite.check('catalog unreachable while stopped', catalogDown);

      const rz = await reserve(user.token, { store_id: storeId, product_id: productId, qty: 1 });
      suite.check('reserve still works while catalog is down (inventory does not depend on catalog)', rz.status === 201, `status=${rz.status}`);
      const chk = await checkout(user.token, rz.body.reservation_id, `chaos-cat-${runId}`);
      suite.check('checkout accepted while catalog is down', chk.status === 201, `status=${chk.status}`);
      const order = await terminalOrder(user.token, chk.body.id);
      suite.check('order CONFIRMED during catalog outage', order.status === 'CONFIRMED', `status=${order.status}`);
      const inv = (await evalState(storeId, productId)).body;
      suite.check('inventory source of truth updated (sold=1, available=0)', inv.sold === 1 && inv.available === 0, `sold=${inv.sold} available=${inv.available} v=${inv.stock_version}`);

      console.log('  ... starting catalog container');
      await compose('start', 'catalog');
      await waitServiceReady('catalog', `${cfg.catalogUrl}/readyz`);
      const cat = await waitForCatalogStock(user.token, storeId, productId, (p) => p.stock === 0 && p.stock_version === inv.stock_version, 25_000);
      suite.check('catalog projection converged after restart', cat.stock === 0 && cat.stock_version === inv.stock_version, `stock=${cat.stock} stock_version=${cat.stock_version} inventory_version=${inv.stock_version}`);

      const notch = await waitFor(async () => {
        const n = await notificationCount(order.id);
        return n.count >= 1 ? n : null;
      }, { timeoutMs: 15_000, label: 'notification after catalog recovery' });
      suite.check('notification emitted exactly once', notch.count === 1, `count=${notch.count} types=${notch.notifications.map((n: any) => n.type).join(',')}`);
    } catch (err) {
      await compose('start', 'catalog').catch(() => undefined);
      suite.fail('scenario 1 threw', err instanceof Error ? err.message : String(err));
    }

    // ---------------------------------------------------------------------
    suite.section('2. Notification worker outage during confirmation (no lost or duplicate notifications)');
    // ---------------------------------------------------------------------
    try {
      const storeId = `chaos-notif-${runId}`;
      const productId = `phone-notif-${runId}`;
      const setup = await evalSetup({ store_id: storeId, product_id: productId, stock: 1, users: 1, name: 'Chaos Notification Phone', price_cents: 49900 });
      const user = setup.users[0]!;

      console.log('  ... stopping notification container');
      await compose('stop', 'notification');
      const rz = await reserve(user.token, { store_id: storeId, product_id: productId, qty: 1 });
      const chk = await checkout(user.token, rz.body.reservation_id, `chaos-notif-${runId}`);
      suite.check('checkout accepted while notification worker is down', chk.status === 201, `status=${chk.status}`);
      const order = await terminalOrder(user.token, chk.body.id);
      suite.check('order CONFIRMED while notification worker is down', order.status === 'CONFIRMED', `status=${order.status}`);
      let downCount = -1;
      try {
        downCount = (await notificationCount(order.id)).count;
      } catch {
        downCount = -1;
      }
      suite.check('no notification persisted yet (worker down)', downCount === 0 || downCount === -1, `count=${downCount}`);

      console.log('  ... starting notification container');
      await compose('start', 'notification');
      await waitServiceReady('notification', `${cfg.notificationUrl}/readyz`);
      const n1 = await waitFor(async () => {
        const n = await notificationCount(order.id);
        return n.count >= 1 ? n : null;
      }, { timeoutMs: 25_000, label: 'notification delivered after restart' });
      await sleep(2500);
      const n2 = await notificationCount(order.id);
      suite.check('notification delivered after worker restart', n1.count === 1 && n1.notifications[0]?.type === 'ORDER_CONFIRMED', `count=${n1.count} type=${n1.notifications[0]?.type}`);
      suite.check('no duplicate notifications after replay window', n2.count === 1, `count=${n2.count}`);
    } catch (err) {
      await compose('start', 'notification').catch(() => undefined);
      suite.fail('scenario 2 threw', err instanceof Error ? err.message : String(err));
    }

    // ---------------------------------------------------------------------
    suite.section('3. Checkout outage mid-saga (PSP webhook delivery retries until settlement)');
    // ---------------------------------------------------------------------
    try {
      await setPspConfig({ force_outcome: 'success', failure_rate: 0, min_delay_ms: 1800, max_delay_ms: 2200 });
      const storeId = `chaos-chk-${runId}`;
      const productId = `phone-chk-${runId}`;
      const setup = await evalSetup({ store_id: storeId, product_id: productId, stock: 1, users: 1, name: 'Chaos Checkout Phone', price_cents: 49900 });
      const user = setup.users[0]!;
      const rz = await reserve(user.token, { store_id: storeId, product_id: productId, qty: 1 });
      suite.check('reservation created', rz.status === 201, `status=${rz.status}`);
      const chk = await checkout(user.token, rz.body.reservation_id, `chaos-chk-${runId}`);
      suite.check('checkout created order (payment pending)', chk.status === 201 && chk.body.status === 'PAYMENT_PENDING', `status=${chk.status} order=${chk.body?.status}`);

      console.log('  ... stopping checkout for ~4s while PSP will try to deliver the webhook');
      await compose('stop', 'checkout');
      await sleep(4000);
      await compose('start', 'checkout');
      await waitServiceReady('checkout', `${cfg.checkoutUrl}/readyz`);

      const order = await terminalOrder(user.token, chk.body.id, 40_000);
      suite.check('order settled after checkout restart (webhook retried by PSP)', order.status === 'CONFIRMED', `status=${order.status} cancel_reason=${order.cancel_reason ?? 'none'}`);
      const inv = await waitFor(async () => {
        const s = (await evalState(storeId, productId)).body;
        return s.sold === 1 && s.reserved === 0 ? s : null;
      }, { timeoutMs: 10_000, label: 'inventory sold after checkout restart' });
      suite.check('inventory: exactly 1 unit sold, 0 reserved, 0 oversell', inv.sold === 1 && inv.reserved === 0 && inv.available === 0, `sold=${inv.sold} reserved=${inv.reserved} available=${inv.available}`);
      const n = await waitFor(async () => {
        const c = await notificationCount(order.id);
        return c.count === 1 ? c : null;
      }, { timeoutMs: 15_000, label: 'single notification' });
      await sleep(2000);
      const nAgain = await notificationCount(order.id);
      suite.check('exactly one ORDER_CONFIRMED notification', nAgain.count === 1 && nAgain.notifications[0]?.type === 'ORDER_CONFIRMED', `count=${nAgain.count} type=${nAgain.notifications[0]?.type}`);
      const cat = await waitForCatalogStock(user.token, storeId, productId, (p) => p.stock === 0 && p.stock_version === inv.stock_version, 15_000);
      suite.check('catalog projection converged to 0 available', cat.stock === 0, `stock=${cat.stock} stock_version=${cat.stock_version}`);
    } catch (err) {
      await compose('start', 'checkout').catch(() => undefined);
      suite.fail('scenario 3 threw', err instanceof Error ? err.message : String(err));
    }
  } finally {
    // Always leave the stack healthy and the PSP in its default configuration.
    await compose('start', 'catalog', 'checkout', 'notification').catch(() => undefined);
    await setPspConfig({ force_outcome: 'random', failure_rate: 0.15, min_delay_ms: 500, max_delay_ms: 3000 }).catch(() => undefined);
  }

  const summary = suite.summary();
  if (summary.failed > 0) process.exit(1);
}

main().catch((err) => {
  console.error(`chaos failed: ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
  process.exit(1);
});
