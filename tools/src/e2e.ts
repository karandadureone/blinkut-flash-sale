import {
  CheckRunner,
  catalogSnapshot,
  cfg,
  checkout,
  evalSetup,
  evalState,
  getCatalog,
  getOrder,
  getOrderInternal,
  makeWebhookPayload,
  notificationCount,
  postWebhook,
  request,
  reserve,
  setPspConfig,
  sleep,
  waitFor,
  waitForCatalogStock,
  type EvalSetupResponse,
} from './lib';
import { signWebhook } from '@blinkut/shared';

const suite = new CheckRunner('Blinkut e2e');
const runId = Date.now().toString(36);

async function terminalOrder(token: string, orderId: string, timeoutMs = 20_000): Promise<any> {
  return waitFor(
    async () => {
      const res = await getOrder(token, orderId);
      if (!res.ok) return null;
      return ['CONFIRMED', 'PAYMENT_FAILED', 'CANCELLED', 'REFUNDED'].includes(res.body.status) ? res.body : null;
    },
    { timeoutMs, intervalMs: 200, label: `order ${orderId} terminal` },
  );
}

async function main(): Promise<void> {
  console.log(`Blinkut e2e against ${cfg.publicBaseUrl} (run ${runId})`);
  const health = await request(cfg.publicBaseUrl, 'GET', '/healthz');
  suite.check('public /healthz responds 200', health.status === 200);

  // Use deterministic fast PSP for most scenarios.
  const pspInit = await setPspConfig({ force_outcome: 'success', failure_rate: 0, min_delay_ms: 100, max_delay_ms: 400 });
  suite.check('mock-psp test hook reachable', pspInit.status === 200, `force_outcome=${pspInit.body?.force_outcome}`);

  // =========================================================================
  suite.section('A. Auth, validation, idempotency, sold-out, webhook signatures, happy path');
  // =========================================================================
  try {
    const storeA = `e2e-a-${runId}`;
    const prodA = `phone-a-${runId}`;
    const setupA: EvalSetupResponse = await evalSetup({ store_id: storeA, product_id: prodA, stock: 2, users: 3, name: 'Blinkut A Phone', price_cents: 49900 });
    const [u0, u1, u2] = setupA.users;
    suite.check('eval setup returns users with tokens', setupA.users.length === 3 && Boolean(u0!.token));
    suite.check('eval setup syncs catalog', setupA.catalog_synced === true, `stock_version=${setupA.stock_version}`);

    // No auth -> 401
    const noAuthCatalog = await request(cfg.publicBaseUrl, 'GET', `/api/stores/${storeA}/products`);
    suite.check('catalog without auth -> 401', noAuthCatalog.status === 401, `got ${noAuthCatalog.status}`);
    const noAuthReserve = await request(cfg.publicBaseUrl, 'POST', '/api/cart/reserve', { body: { store_id: storeA, product_id: prodA, qty: 1 } });
    suite.check('reserve without auth -> 401', noAuthReserve.status === 401, `got ${noAuthReserve.status}`);
    const noAuthCheckout = await request(cfg.publicBaseUrl, 'POST', '/api/checkout', { body: { reservation_id: 'res_x' }, headers: { 'idempotency-key': 'k' } });
    suite.check('checkout without auth -> 401', noAuthCheckout.status === 401, `got ${noAuthCheckout.status}`);

    // Reserve idempotency
    const resA0 = await reserve(u0!.token, { store_id: storeA, product_id: prodA, qty: 1 }, { idempotencyKey: 'res-a-0' });
    suite.check('reserve returns 201 with reservation_id', resA0.status === 201 && typeof resA0.body.reservation_id === 'string', `status=${resA0.status} id=${resA0.body?.reservation_id}`);
    const resA0Replay = await reserve(u0!.token, { store_id: storeA, product_id: prodA, qty: 1 }, { idempotencyKey: 'res-a-0' });
    suite.check('reserve replay with same Idempotency-Key returns same reservation', resA0Replay.status === 200 && resA0Replay.body.reservation_id === resA0.body.reservation_id);
    const resA0Conflict = await reserve(u0!.token, { store_id: storeA, product_id: prodA, qty: 2 }, { idempotencyKey: 'res-a-0' });
    suite.check('reserve same key different body -> 409 IDEMPOTENCY_CONFLICT', resA0Conflict.status === 409 && resA0Conflict.body?.error?.code === 'IDEMPOTENCY_CONFLICT', `got ${resA0Conflict.status} ${resA0Conflict.body?.error?.code}`);

    const resA1 = await reserve(u1!.token, { store_id: storeA, product_id: prodA, qty: 1 });
    suite.check('second user reserves remaining stock', resA1.status === 201, `status=${resA1.status}`);
    const resA2 = await reserve(u2!.token, { store_id: storeA, product_id: prodA, qty: 1 });
    suite.check('third user gets 409 SOLD_OUT', resA2.status === 409 && resA2.body?.error?.code === 'SOLD_OUT', `got ${resA2.status} ${resA2.body?.error?.code}`);
    const stateA0 = (await evalState(storeA, prodA)).body;
    suite.check('inventory state after reserves: reserved=2 available=0', stateA0.reserved === 2 && stateA0.available === 0 && stateA0.sold === 0, JSON.stringify({ on_hand: stateA0.on_hand, reserved: stateA0.reserved, available: stateA0.available }));

    // Checkout validation
    const checkoutNoKey = await checkout(u0!.token, resA0.body.reservation_id);
    suite.check('checkout without Idempotency-Key -> 400 IDEMPOTENCY_KEY_REQUIRED', checkoutNoKey.status === 400 && checkoutNoKey.body?.error?.code === 'IDEMPOTENCY_KEY_REQUIRED', `got ${checkoutNoKey.status} ${checkoutNoKey.body?.error?.code}`);
    const checkoutWrongUser = await checkout(u1!.token, resA0.body.reservation_id, 'chk-a-u1');
    suite.check("checkout with another user's reservation -> 403", checkoutWrongUser.status === 403, `got ${checkoutWrongUser.status}`);
    const checkoutNoRes = await checkout(u0!.token, 'res_does_not_exist', 'chk-a-nores');
    suite.check('checkout unknown reservation -> 404', checkoutNoRes.status === 404, `got ${checkoutNoRes.status}`);

    const chkA0 = await checkout(u0!.token, resA0.body.reservation_id, 'chk-a-0');
    suite.check('checkout returns 201 with order id + PAYMENT_PENDING', chkA0.status === 201 && chkA0.body.id?.startsWith('ord_') && chkA0.body.status === 'PAYMENT_PENDING', `status=${chkA0.status} order=${chkA0.body?.id} state=${chkA0.body?.status}`);
    const orderA0 = chkA0.body;
    suite.check('checkout order has amount 49900 INR and payment id', orderA0.amount_cents === 49900 && orderA0.currency === 'INR' && Boolean(orderA0.payment?.payment_id));

    const concurrentCheckouts = await Promise.all(
      Array.from({ length: 5 }, () => checkout(u0!.token, resA0.body.reservation_id, 'chk-a-0')),
    );
    suite.check(
      'concurrent duplicate checkouts converge on one order',
      concurrentCheckouts.every((r) => (r.status === 200 || r.status === 201) && r.body.id === orderA0.id),
      concurrentCheckouts.map((r) => `${r.status}:${r.body?.id === orderA0.id ? 'same' : r.body?.error?.code ?? 'other'}`).join(','),
    );
    const checkoutDifferentRes = await checkout(u0!.token, resA1.body.reservation_id, 'chk-a-0');
    suite.check('checkout same key different reservation -> 409 IDEMPOTENCY_CONFLICT', checkoutDifferentRes.status === 409 && checkoutDifferentRes.body?.error?.code === 'IDEMPOTENCY_CONFLICT', `got ${checkoutDifferentRes.status} ${checkoutDifferentRes.body?.error?.code}`);

    // Webhook signature negative tests
    const fakePayload = makeWebhookPayload({ type: 'payment.succeeded', order_id: orderA0.id, payment_id: orderA0.payment.payment_id, amount_cents: 49900, currency: 'INR' });
    const badSig = await postWebhook(fakePayload, { signature: `t=${Math.floor(Date.now() / 1000)},v1=${'0'.repeat(64)}` });
    suite.check('webhook with bad signature -> 401', badSig.status === 401, `got ${badSig.status}`);
    const wrongSecret = await postWebhook(fakePayload, { secret: 'whsec_wrong_secret' });
    suite.check('webhook signed with wrong secret -> 401', wrongSecret.status === 401, `got ${wrongSecret.status}`);
    const oldTs = Math.floor(Date.now() / 1000) - 1000;
    const stalePayload = makeWebhookPayload({ type: 'payment.succeeded', order_id: orderA0.id, payment_id: orderA0.payment.payment_id, amount_cents: 49900, currency: 'INR' });
    const stale = await postWebhook(stalePayload, { timestamp: oldTs });
    suite.check('webhook with timestamp outside tolerance -> 401', stale.status === 401, `got ${stale.status}`);
    const unsigned = await request(cfg.publicBaseUrl, 'POST', '/api/payments/webhook', { rawBody: JSON.stringify(fakePayload) });
    suite.check('webhook without X-Signature -> 401', unsigned.status === 401, `got ${unsigned.status}`);

    // Happy path settles asynchronously via the real PSP webhook
    const finalA0 = await terminalOrder(u0!.token, orderA0.id);
    suite.check('order becomes CONFIRMED after payment webhook', finalA0.status === 'CONFIRMED' && finalA0.payment?.status === 'SUCCEEDED', `status=${finalA0.status} payment=${finalA0.payment?.status}`);
    suite.check('order timeline records order.confirmed.v1', Array.isArray(finalA0.timeline) && finalA0.timeline.some((t: any) => t.type === 'order.confirmed.v1'));

    const notifA0 = await waitFor(
      async () => {
        const n = await notificationCount(orderA0.id);
        return n.count >= 1 ? n : null;
      },
      { timeoutMs: 8000, label: 'order A0 notification' },
    );
    suite.check('notification worker delivers exactly one CONFIRMED notification', notifA0.count === 1 && notifA0.notifications[0]?.type === 'ORDER_CONFIRMED', `count=${notifA0.count} type=${notifA0.notifications[0]?.type}`);

    // 2 units seeded: 1 sold (u0) + 1 still reserved (u1) -> 0 available; projection reached the confirm event.
    const catA0 = await waitForCatalogStock(u0!.token, storeA, prodA, (p) => p.stock === 0 && p.stock_version >= 4, 5000);
    suite.check('catalog reflects confirmed sale within seconds', catA0.stock === 0 && catA0.stock_version >= 4, `stock=${catA0.stock} stock_version=${catA0.stock_version}`);
    const cacheHeaders = await getCatalog(u0!.token, storeA);
    suite.check('catalog second read is served from versioned cache', cacheHeaders.headers.get('x-cache') === 'HIT', `x-cache=${cacheHeaders.headers.get('x-cache')}`);

    // Owner-only order reads
    const readOther = await getOrder(u2!.token, orderA0.id);
    suite.check("reading another user's order -> 403", readOther.status === 403, `got ${readOther.status}`);
    const readOwn = await getOrder(u0!.token, orderA0.id);
    suite.check('reading own order -> 200', readOwn.status === 200 && readOwn.body.id === orderA0.id);
    const readAnon = await getOrder('', orderA0.id);
    suite.check('reading order without auth -> 401', readAnon.status === 401, `got ${readAnon.status}`);
  } catch (err) {
    suite.fail('scenario A threw', err instanceof Error ? err.message : String(err));
  }

  // =========================================================================
  suite.section('B. Duplicate/concurrent webhooks, out-of-order webhooks, restock projection');
  // =========================================================================
  try {
    await setPspConfig({ force_outcome: 'success', min_delay_ms: 3500, max_delay_ms: 3500 });
    const storeB = `e2e-b-${runId}`;
    const prodB = `phone-b-${runId}`;
    const setupB = await evalSetup({ store_id: storeB, product_id: prodB, stock: 2, users: 1, name: 'Blinkut B Phone', price_cents: 49900 });
    const ub = setupB.users[0]!;
    const resB = await reserve(ub.token, { store_id: storeB, product_id: prodB, qty: 1 });
    const chkB = await checkout(ub.token, resB.body.reservation_id, 'chk-b-0');
    const orderB = chkB.body;
    suite.check('order B created', chkB.status === 201 && Boolean(orderB.payment?.payment_id));

    const dupPayload = makeWebhookPayload({ type: 'payment.succeeded', order_id: orderB.id, payment_id: orderB.payment.payment_id, amount_cents: orderB.amount_cents, currency: orderB.currency });
    const dupResults = await Promise.all(Array.from({ length: 6 }, () => postWebhook(dupPayload)));
    suite.check('6 concurrent duplicate webhooks all return 200', dupResults.every((r) => r.status === 200), dupResults.map((r) => r.status).join(','));
    suite.check('duplicate webhooks processed exactly once (1 processed, 5 duplicates)', dupResults.filter((r) => r.body?.duplicate === false).length === 1 && dupResults.filter((r) => r.body?.duplicate === true).length === 5, dupResults.map((r) => `${r.body?.duplicate ? 'dup' : 'new'}:${r.body?.order_status}`).join(','));

    const finalB = await terminalOrder(ub.token, orderB.id);
    suite.check('order B CONFIRMED from concurrent webhooks', finalB.status === 'CONFIRMED');
    suite.check('exactly one order.confirmed.v1 emitted', finalB.timeline.filter((t: any) => t.type === 'order.confirmed.v1').length === 1, `count=${finalB.timeline.filter((t: any) => t.type === 'order.confirmed.v1').length}`);

    // Wait for the real (delayed) PSP webhook to arrive too.
    await sleep(4200);
    const traceB = (await getOrderInternal(orderB.id)).body;
    suite.check('real PSP webhook after manual webhook is deduped/idempotent', traceB.status === 'CONFIRMED' && traceB.timeline.filter((t: any) => t.type === 'order.confirmed.v1').length === 1, `webhooks=${traceB.webhooks?.length} status=${traceB.status}`);
    const notifB = await waitFor(async () => {
      const n = await notificationCount(orderB.id);
      return n.count >= 1 ? n : null;
    }, { timeoutMs: 6000, label: 'notification B' });
    await sleep(500);
    const notifB2 = await notificationCount(orderB.id);
    suite.check('notification for order B created exactly once', notifB.count === 1 && notifB2.count === 1, `count=${notifB2.count} types=${notifB2.notifications.map((n: any) => n.type).join(',')}`);

    // Restock suggestions reflect the confirmed sale.
    const restock = await request(cfg.publicBaseUrl, 'GET', `/api/stores/${storeB}/restock-suggestions?window_hours=24&lead_time_days=3&target_days=7`, { token: ub.token });
    const suggestion = restock.body?.suggestions?.find((s: any) => s.product_id === prodB);
    suite.check(
      'restock suggestion computes velocity/days-of-cover/reorder qty',
      restock.status === 200 && suggestion?.units_sold_in_window === 1 && suggestion?.velocity_units_per_day === 1 && suggestion?.days_of_cover === 1 && suggestion?.suggested_reorder_qty === 9 && suggestion?.reason === 'stockout_risk_before_lead_time',
      JSON.stringify(suggestion),
    );

    // Out-of-order: payment.failed arrives first (reservation released), real payment.succeeded arrives later -> REFUNDED, never CONFIRMED.
    const storeC = `e2e-c-${runId}`;
    const prodC = `phone-c-${runId}`;
    const setupC = await evalSetup({ store_id: storeC, product_id: prodC, stock: 1, users: 1, name: 'Blinkut C Phone', price_cents: 49900 });
    const uc = setupC.users[0]!;
    const resC = await reserve(uc.token, { store_id: storeC, product_id: prodC, qty: 1 });
    const chkC = await checkout(uc.token, resC.body.reservation_id, 'chk-c-0');
    const orderC = chkC.body;
    const failedEarly = makeWebhookPayload({ type: 'payment.failed', order_id: orderC.id, payment_id: orderC.payment.payment_id, amount_cents: orderC.amount_cents, currency: orderC.currency, failure_code: 'card_declined' });
    const earlyRes = await postWebhook(failedEarly);
    suite.check('out-of-order payment.failed webhook accepted', earlyRes.status === 200 && earlyRes.body?.order_status === 'PAYMENT_FAILED', `status=${earlyRes.status} order=${earlyRes.body?.order_status}`);
    await waitFor(async () => {
      const s = (await evalState(storeC, prodC)).body;
      return s.reserved === 0 && s.available === 1 && s.sold === 0 ? s : null;
    }, { timeoutMs: 5000, label: 'stock released after failure' });
    suite.pass('reservation released after early failure webhook');
    const finalC = await waitFor(async () => {
      const res = await getOrder(uc.token, orderC.id);
      return res.ok && ['REFUNDED', 'CONFIRMED'].includes(res.body.status) ? res.body : null;
    }, { timeoutMs: 12_000, intervalMs: 200, label: 'order C late success refund' });
    suite.check('late payment success after release -> REFUNDED (never CONFIRMED)', finalC.status === 'REFUNDED' && Boolean(finalC.refund_id) && finalC.refund_reason === 'PAYMENT_AFTER_FAILURE', `status=${finalC.status} reason=${finalC.refund_reason} refund=${finalC.refund_id}`);
    suite.check('no order.confirmed.v1 emitted for order C', !finalC.timeline.some((t: any) => t.type === 'order.confirmed.v1'), finalC.timeline.map((t: any) => t.type).join(','));
    const stateC = (await evalState(storeC, prodC)).body;
    suite.check('inventory after late-success refund: available=1 sold=0', stateC.available === 1 && stateC.sold === 0 && stateC.reserved === 0, JSON.stringify({ available: stateC.available, sold: stateC.sold, reserved: stateC.reserved }));
    const catC = await waitForCatalogStock(uc.token, storeC, prodC, (p) => p.stock === 1, 5000);
    suite.check('catalog stock stays 1 after refund (no phantom sale)', catC.stock === 1);
  } catch (err) {
    suite.fail('scenario B threw', err instanceof Error ? err.message : String(err));
  }

  // =========================================================================
  suite.section('C. Payment failure releases stock and emits notification');
  // =========================================================================
  try {
    await setPspConfig({ force_outcome: 'failure', min_delay_ms: 200, max_delay_ms: 400 });
    const storeD = `e2e-d-${runId}`;
    const prodD = `phone-d-${runId}`;
    const setupD = await evalSetup({ store_id: storeD, product_id: prodD, stock: 2, users: 1, name: 'Blinkut D Phone', price_cents: 49900 });
    const ud = setupD.users[0]!;
    const resD = await reserve(ud.token, { store_id: storeD, product_id: prodD, qty: 1 });
    const chkD = await checkout(ud.token, resD.body.reservation_id, 'chk-d-0');
    const orderD = chkD.body;
    const finalD = await terminalOrder(ud.token, orderD.id);
    suite.check('failed payment -> PAYMENT_FAILED', finalD.status === 'PAYMENT_FAILED' && finalD.payment?.status === 'FAILED' && Boolean(finalD.failure_code), `status=${finalD.status} failure_code=${finalD.failure_code}`);
    const stateD = await waitFor(async () => {
      const s = (await evalState(storeD, prodD)).body;
      return s.reserved === 0 && s.available === 2 && s.sold === 0 ? s : null;
    }, { timeoutMs: 5000, label: 'stock release after payment failure' });
    suite.check('inventory released after payment failure', stateD.available === 2 && stateD.reserved === 0 && stateD.sold === 0);
    const catD = await waitForCatalogStock(ud.token, storeD, prodD, (p) => p.stock === 2, 5000);
    suite.check('catalog reflects released stock', catD.stock === 2);
    const notifD = await waitFor(async () => {
      const n = await notificationCount(orderD.id);
      return n.count >= 1 ? n : null;
    }, { timeoutMs: 8000, label: 'notification D' });
    suite.check('PAYMENT_FAILED notification delivered once', notifD.count === 1 && notifD.notifications[0]?.type === 'PAYMENT_FAILED', `count=${notifD.count} type=${notifD.notifications[0]?.type}`);

    // A failed-payment order can be retried by reserving again with the released stock.
    const retryRes = await reserve(ud.token, { store_id: storeD, product_id: prodD, qty: 1 });
    suite.check('released stock can be reserved again', retryRes.status === 201, `status=${retryRes.status}`);
  } catch (err) {
    suite.fail('scenario C threw', err instanceof Error ? err.message : String(err));
  }

  // =========================================================================
  suite.section('D. Payment timeout -> CANCELLED -> late success -> REFUNDED');
  // =========================================================================
  try {
    await setPspConfig({ force_outcome: 'success', min_delay_ms: 60000, max_delay_ms: 60000 });
    const storeE = `e2e-e-${runId}`;
    const prodE = `phone-e-${runId}`;
    const setupE = await evalSetup({ store_id: storeE, product_id: prodE, stock: 1, users: 1, name: 'Blinkut E Phone', price_cents: 49900 });
    const ue = setupE.users[0]!;
    const resE = await reserve(ue.token, { store_id: storeE, product_id: prodE, qty: 1 });
    const chkE = await checkout(ue.token, resE.body.reservation_id, 'chk-e-0');
    const orderE = chkE.body;
    suite.check('order E created PAYMENT_PENDING (PSP delayed 60s)', chkE.status === 201 && orderE.status === 'PAYMENT_PENDING');
    console.log('  waiting for the payment timeout sweeper (up to ~25s at default PAYMENT_TIMEOUT_MS=20000)...');
    const cancelledE = await waitFor(async () => {
      const res = await getOrder(ue.token, orderE.id);
      return res.ok && res.body.status === 'CANCELLED' ? res.body : null;
    }, { timeoutMs: 45_000, intervalMs: 250, label: 'order E timeout cancellation' });
    suite.check('timed-out order -> CANCELLED (PAYMENT_TIMEOUT)', cancelledE.cancel_reason === 'PAYMENT_TIMEOUT', `status=${cancelledE.status} cancel_reason=${cancelledE.cancel_reason}`);
    const stateE = await waitFor(async () => {
      const s = (await evalState(storeE, prodE)).body;
      return s.reserved === 0 && s.available === 1 && s.sold === 0 ? s : null;
    }, { timeoutMs: 5000, label: 'stock release after timeout' });
    suite.check('inventory released after timeout cancellation', stateE.available === 1 && stateE.sold === 0 && stateE.reserved === 0);
    const catE = await waitForCatalogStock(ue.token, storeE, prodE, (p) => p.stock === 1, 5000);
    suite.check('catalog shows stock 1 after timeout cancellation', catE.stock === 1);

    // Late success webhook after cancellation: must refund, never confirm.
    const latePayload = makeWebhookPayload({ type: 'payment.succeeded', order_id: orderE.id, payment_id: orderE.payment.payment_id, amount_cents: orderE.amount_cents, currency: orderE.currency });
    const lateRes = await postWebhook(latePayload);
    suite.check('late success webhook accepted', lateRes.status === 200, `status=${lateRes.status} body=${JSON.stringify(lateRes.body)}`);
    const refundedE = await waitFor(async () => {
      const res = await getOrder(ue.token, orderE.id);
      return res.ok && res.body.status === 'REFUNDED' ? res.body : null;
    }, { timeoutMs: 10_000, intervalMs: 200, label: 'order E late success refund' });
    suite.check('late success after cancel -> REFUNDED with refund_id + reason', Boolean(refundedE.refund_id) && refundedE.refund_reason === 'LATE_PAYMENT_AFTER_CANCEL', `refund_id=${refundedE.refund_id} reason=${refundedE.refund_reason}`);
    suite.check('late success never emits order.confirmed.v1', !refundedE.timeline.some((t: any) => t.type === 'order.confirmed.v1') && refundedE.timeline.some((t: any) => t.type === 'order.refunded.v1'), refundedE.timeline.map((t: any) => t.type).join(','));
    const stateE2 = (await evalState(storeE, prodE)).body;
    suite.check('late success does not consume stock (sold=0 available=1)', stateE2.sold === 0 && stateE2.available === 1 && stateE2.reserved === 0);
    const notifE = await waitFor(async () => {
      const n = await notificationCount(orderE.id);
      return n.count >= 2 ? n : null;
    }, { timeoutMs: 8000, label: 'notifications E' });
    suite.check('notifications: ORDER_CANCELLED and ORDER_REFUNDED once each', notifE.count === 2 && new Set(notifE.notifications.map((n: any) => n.type)).size === 2, notifE.notifications.map((n: any) => n.type).join(','));
  } catch (err) {
    suite.fail('scenario D threw', err instanceof Error ? err.message : String(err));
  } finally {
    await setPspConfig({ force_outcome: 'success', failure_rate: 0.15, min_delay_ms: 100, max_delay_ms: 400 }).catch(() => undefined);
  }

  // =========================================================================
  suite.section('E. Concurrency: 25 users compete for 5 units, zero oversell');
  // =========================================================================
  try {
    const storeF = `e2e-f-${runId}`;
    const prodF = `phone-f-${runId}`;
    const setupF = await evalSetup({ store_id: storeF, product_id: prodF, stock: 5, users: 25, name: 'Blinkut F Phone', price_cents: 49900 });
    const results = await Promise.all(
      setupF.users.map((u, i) => reserve(u.token, { store_id: storeF, product_id: prodF, qty: 1 }, { idempotencyKey: `res-f-${i}` })),
    );
    const created = results.filter((r) => r.status === 201).length;
    const soldOut = results.filter((r) => r.status === 409 && r.body?.error?.code === 'SOLD_OUT').length;
    const serverErrors = results.filter((r) => r.status >= 500).length;
    suite.check('exactly 5 reservations accepted out of 25', created === 5, `created=${created} sold_out=${soldOut} 5xx=${serverErrors} statuses=${[...new Set(results.map((r) => r.status))].join(',')}`);
    suite.check('remaining 20 requests get 409 SOLD_OUT (no 5xx)', soldOut === 20 && serverErrors === 0, `sold_out=${soldOut} 5xx=${serverErrors}`);
    const stateF = (await evalState(storeF, prodF)).body;
    suite.check('invariant holds: 0 <= reserved + sold <= on_hand', stateF.reserved === 5 && stateF.sold === 0 && stateF.available === 0 && stateF.reserved <= stateF.on_hand, JSON.stringify({ on_hand: stateF.on_hand, reserved: stateF.reserved, sold: stateF.sold, available: stateF.available }));
    const catF = await waitForCatalogStock(setupF.users[0]!.token, storeF, prodF, (p) => p.stock === 0, 5000);
    suite.check('catalog converges to 0 available', catF.stock === 0);
  } catch (err) {
    suite.fail('scenario E threw', err instanceof Error ? err.message : String(err));
  }

  // =========================================================================
  suite.section('F. Bonus: nearest-store fulfilment (opt-in only)');
  // =========================================================================
  try {
    const productG = `shared-${runId}`;
    const storeG1 = `e2e-g1-${runId}`;
    const storeG2 = `e2e-g2-${runId}`;
    const setupG1 = await evalSetup({ store_id: storeG1, product_id: productG, stock: 1, users: 1, name: 'Shared Product' });
    await evalSetup({ store_id: storeG2, product_id: productG, stock: 2, users: 1, name: 'Shared Product' });
    const ug = setupG1.users[0]!;
    const first = await reserve(ug.token, { store_id: storeG1, product_id: productG, qty: 1 });
    suite.check('first reserve takes the requested store unit', first.status === 201 && first.body.store_id === storeG1 && first.body.fulfilled_by_store_id === storeG1 && first.body.fulfilled_from_other_store === false);
    const secondNoOptIn = await reserve(ug.token, { store_id: storeG1, product_id: productG, qty: 1 });
    suite.check('sold-out store without opt-in -> 409 SOLD_OUT (default unchanged)', secondNoOptIn.status === 409 && secondNoOptIn.body?.error?.code === 'SOLD_OUT', `got ${secondNoOptIn.status}`);
    const secondOptIn = await reserve(ug.token, { store_id: storeG1, product_id: productG, qty: 1, allow_nearest_store: true }, { idempotencyKey: 'res-g-optin' });
    suite.check('opt-in nearest-store fulfils from the other store', secondOptIn.status === 201 && secondOptIn.body.fulfilled_by_store_id === storeG2 && secondOptIn.body.store_id === storeG2 && secondOptIn.body.fulfilled_from_other_store === true, `status=${secondOptIn.status} fulfilled_by=${secondOptIn.body?.fulfilled_by_store_id}`);
    const stateG2 = (await evalState(storeG2, productG)).body;
    suite.check('other store stock is reserved (available=1)', stateG2.reserved === 1 && stateG2.available === 1);
    const chkG = await checkout(ug.token, secondOptIn.body.reservation_id, 'chk-g-optin');
    suite.check('checkout of nearest-store reservation uses fulfilling store', chkG.status === 201 && chkG.body.store_id === storeG2, `status=${chkG.status} store=${chkG.body?.store_id}`);
    const finalG = await terminalOrder(ug.token, chkG.body.id);
    suite.check('nearest-store order confirms', finalG.status === 'CONFIRMED', `status=${finalG.status}`);
    const stateG2After = await waitFor(async () => {
      const s = (await evalState(storeG2, productG)).body;
      return s.sold === 1 && s.reserved === 0 && s.available === 1 ? s : null;
    }, { timeoutMs: 5000, label: 'fulfilling store sold' });
    suite.check('fulfilling store inventory updated (sold=1 available=1)', stateG2After.sold === 1 && stateG2After.available === 1);
  } catch (err) {
    suite.fail('scenario F threw', err instanceof Error ? err.message : String(err));
  }

  // =========================================================================
  suite.section('G. Bonus: waiting room gate for flagged flash product');
  // =========================================================================
  try {
    const storeW = 'demo';
    const prodW = 'flash-1';
    const setupW = await evalSetup({ store_id: storeW, product_id: prodW, stock: 2, users: 2, name: 'Blinkut Flash Phone', price_cents: 49900 });
    const uw = setupW.users[0]!;
    const enter = await request(cfg.publicBaseUrl, 'POST', '/api/waiting-room/enter', { token: uw.token, body: { store_id: storeW, product_id: prodW } });
    if (enter.status === 200 && enter.body?.admission_token === null) {
      console.log('  (skipped: demo:flash-1 is not flagged in WAITING_ROOM_PRODUCTS for this deployment)');
    } else {
      suite.check('waiting room admits user and returns admission token', enter.status === 200 && enter.body?.admitted === true && typeof enter.body?.admission_token === 'string', `status=${enter.status} admitted=${enter.body?.admitted}`);
      const noToken = await reserve(uw.token, { store_id: storeW, product_id: prodW, qty: 1 });
      suite.check('flagged product reserve without admission token -> 429 + Retry-After', noToken.status === 429 && noToken.body?.error?.code === 'WAITING_ROOM_REQUIRED' && Boolean(noToken.headers.get('retry-after')), `status=${noToken.status} code=${noToken.body?.error?.code} retry-after=${noToken.headers.get('retry-after')}`);
      const withToken = await reserve(uw.token, { store_id: storeW, product_id: prodW, qty: 1 }, { admissionToken: enter.body.admission_token });
      suite.check('flagged product reserve with admission token -> 201', withToken.status === 201, `status=${withToken.status} code=${withToken.body?.error?.code}`);
    }
  } catch (err) {
    suite.fail('scenario G threw', err instanceof Error ? err.message : String(err));
  }

  // =========================================================================
  suite.section('H. Catalog health while inventory is busy (snapshot sanity)');
  // =========================================================================
  try {
    const snap = await catalogSnapshot();
    suite.check('catalog internal snapshot reachable', Array.isArray(snap.products) && snap.products.length > 0, `products=${snap.products?.length}`);
    const weird = (snap.products as any[]).filter((p) => p.stock < 0);
    suite.check('no negative projected stock in catalog', weird.length === 0);
  } catch (err) {
    suite.fail('scenario H threw', err instanceof Error ? err.message : String(err));
  }

  // Leave the mock PSP in its default configuration so later load tests see realistic outcomes.
  await setPspConfig({ force_outcome: 'random', failure_rate: 0.15, min_delay_ms: 500, max_delay_ms: 3000 }).catch(() => undefined);

  const summary = suite.summary();
  if (summary.failed > 0) process.exit(1);
}

main().catch((err) => {
  console.error(`E2E crashed: ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
  process.exit(1);
});
