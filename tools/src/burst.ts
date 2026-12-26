import fs from 'node:fs';
import path from 'node:path';
import {
  cfg,
  checkout,
  evalSetup,
  evalState,
  getCatalog,
  getOrder,
  notificationCount,
  parseArgs,
  reserve,
  sleep,
  waitFor,
} from './lib';

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil(p * sorted.length) - 1));
  return sorted[idx]!;
}

function stats(values: number[]) {
  const sorted = [...values].sort((a, b) => a - b);
  const sum = sorted.reduce((a, b) => a + b, 0);
  return {
    count: sorted.length,
    avg_ms: sorted.length ? Math.round((sum / sorted.length) * 10) / 10 : 0,
    p50_ms: Math.round(percentile(sorted, 0.5) * 10) / 10,
    p95_ms: Math.round(percentile(sorted, 0.95) * 10) / 10,
    p99_ms: Math.round(percentile(sorted, 0.99) * 10) / 10,
    max_ms: sorted.length ? Math.round(sorted[sorted.length - 1]! * 10) / 10 : 0,
  };
}

async function timed<T>(fn: () => Promise<T>): Promise<{ value: T; ms: number }> {
  const start = performance.now();
  const value = await fn();
  return { value, ms: performance.now() - start };
}

async function main(): Promise<void> {
  const args = parseArgs();
  const users = Number(args.users ?? 200);
  const stock = Number(args.stock ?? 25);
  const doCheckout = args.checkout !== 'false' && args.checkout !== false;
  const includeNearest = args.nearest === true;
  const suffix = Date.now().toString(36);
  const storeId = `burst-${suffix}`;
  const productId = `flash-${suffix}`;
  const startedAt = new Date().toISOString();
  console.log(`Burst: users=${users} stock=${stock} checkout=${doCheckout} against ${cfg.publicBaseUrl}`);

  const setup = await evalSetup({ store_id: storeId, product_id: productId, stock, users, name: 'Blinkut Burst Flash Phone', price_cents: 49900 });
  const tokens = setup.users.map((u) => u.token);
  const firstToken = tokens[0]!;

  // 1. Browse burst (catalog reads)
  const browseTimes: number[] = [];
  const browseStatuses: Record<string, number> = {};
  await Promise.all(
    tokens.map(async (token, i) => {
      const { value, ms } = await timed(() => getCatalog(token, storeId));
      browseTimes.push(ms);
      const key = String(value.status) + (value.headers.get('x-cache') ? `:${value.headers.get('x-cache')}` : '');
      browseStatuses[key] = (browseStatuses[key] ?? 0) + 1;
      void i;
    }),
  );

  // 2. Reserve burst: every user races for one unit
  const reserveTimes: number[] = [];
  const reserveStatuses: Record<string, number> = {};
  const reserveErrors: Array<{ status: number; code?: string; retry_after?: string | null }> = [];
  const accepted: Array<{ token: string; reservation_id: string }> = [];
  const reserveStarted = performance.now();
  await Promise.all(
    tokens.map(async (token, i) => {
      const { value, ms } = await timed(() =>
        reserve(token, { store_id: storeId, product_id: productId, qty: 1 }, { idempotencyKey: `burst-res-${i}` }),
      );
      reserveTimes.push(ms);
      const code = value.body?.error?.code;
      const key = code ? `${value.status}:${code}` : String(value.status);
      reserveStatuses[key] = (reserveStatuses[key] ?? 0) + 1;
      if (value.status >= 500 || value.status === 429) {
        reserveErrors.push({ status: value.status, code, retry_after: value.headers.get('retry-after') });
      }
      if (value.status === 201) accepted.push({ token, reservation_id: value.body.reservation_id });
    }),
  );
  const reserveSeconds = (performance.now() - reserveStarted) / 1000;

  const stateAfterReserve = (await evalState(storeId, productId)).body;
  const oversellAfterReserve = Math.max(0, (stateAfterReserve.reserved ?? 0) + (stateAfterReserve.sold ?? 0) - (stateAfterReserve.on_hand ?? 0));

  // 3. Checkout burst for accepted reservations
  const checkoutTimes: number[] = [];
  const checkoutStatuses: Record<string, number> = {};
  const orders: Array<{ token: string; order_id: string }> = [];
  if (doCheckout && accepted.length > 0) {
    await Promise.all(
      accepted.map(async ({ token, reservation_id }, i) => {
        const { value, ms } = await timed(() => checkout(token, reservation_id, `burst-chk-${suffix}-${i}`));
        checkoutTimes.push(ms);
        const code = value.body?.error?.code;
        const key = code ? `${value.status}:${code}` : String(value.status);
        checkoutStatuses[key] = (checkoutStatuses[key] ?? 0) + 1;
        if (value.status === 201) orders.push({ token, order_id: value.body.id });
      }),
    );
  }

  // 4. Wait for settlement
  const orderStatuses: Record<string, number> = {};
  const unsettled: string[] = [];
  if (orders.length > 0) {
    const deadline = Date.now() + 30_000;
    const pending = new Map(orders.map((o) => [o.order_id, o]));
    while (pending.size > 0 && Date.now() < deadline) {
      await Promise.all(
        [...pending.values()].map(async (o) => {
          const res = await getOrder(o.token, o.order_id);
          if (!res.ok) return;
          const st = res.body.status as string;
          if (['CONFIRMED', 'PAYMENT_FAILED', 'CANCELLED', 'REFUNDED'].includes(st)) {
            orderStatuses[st] = (orderStatuses[st] ?? 0) + 1;
            pending.delete(o.order_id);
          }
        }),
      );
      if (pending.size > 0) await sleep(300);
    }
    for (const id of pending.keys()) unsettled.push(id);
  }

  // 5. Notifications for confirmed orders
  let confirmedWithNotification = 0;
  const confirmedTotal = orderStatuses.CONFIRMED ?? 0;
  if (confirmedTotal > 0) {
    const confirmedOrders = (
      await Promise.all(
        orders.map(async (o) => {
          const res = await getOrder(o.token, o.order_id);
          return res.ok && res.body.status === 'CONFIRMED' ? o.order_id : null;
        }),
      )
    ).filter((x): x is string => Boolean(x));
    await Promise.all(
      confirmedOrders.map(async (id) => {
        try {
          const n = await waitFor(async () => {
            const c = await notificationCount(id);
            return c.count >= 1 ? c : null;
          }, { timeoutMs: 8000, intervalMs: 250 });
          if (n.count === 1) confirmedWithNotification++;
        } catch {
          // counted as missing
        }
      }),
    );
  }

  // 6. Final invariant check
  const finalState = (await evalState(storeId, productId)).body;
  const oversell = Math.max(0, (finalState.reserved ?? 0) + (finalState.sold ?? 0) - (finalState.on_hand ?? 0));
  const acceptedCount = accepted.length;
  const report = {
    started_at: startedAt,
    finished_at: new Date().toISOString(),
    base_url: cfg.publicBaseUrl,
    scenario: { store_id: storeId, product_id: productId, users, stock, checkout: doCheckout, allow_nearest_store: includeNearest },
    browse: { statuses: browseStatuses, latency: stats(browseTimes) },
    reserve: {
      duration_seconds: Math.round(reserveSeconds * 1000) / 1000,
      rps: Math.round((tokens.length / Math.max(reserveSeconds, 0.001)) * 10) / 10,
      statuses: reserveStatuses,
      latency: stats(reserveTimes),
      errors_sample: reserveErrors.slice(0, 10),
      accepted: acceptedCount,
    },
    checkout: {
      attempted: acceptedCount,
      statuses: checkoutStatuses,
      latency: stats(checkoutTimes),
      orders_created: orders.length,
    },
    settlement: {
      order_statuses: orderStatuses,
      unsettled_count: unsettled.length,
      confirmed_with_exactly_one_notification: confirmedWithNotification,
    },
    inventory: {
      after_reserve: {
        on_hand: stateAfterReserve.on_hand,
        reserved: stateAfterReserve.reserved,
        sold: stateAfterReserve.sold,
        available: stateAfterReserve.available,
      },
      final: {
        on_hand: finalState.on_hand,
        reserved: finalState.reserved,
        sold: finalState.sold,
        available: finalState.available,
        stock_version: finalState.stock_version,
      },
      oversell_after_reserve: oversellAfterReserve,
      oversell_final: oversell,
    },
    checks: {
      zero_oversell: oversell === 0 && oversellAfterReserve === 0,
      accepted_equals_stock: acceptedCount === stock,
      zero_5xx_reserve: Object.keys(reserveStatuses).filter((k) => k.startsWith('5')).length === 0,
      no_unsettled_orders: unsettled.length === 0,
      notifications_complete: confirmedWithNotification === confirmedTotal,
    },
  };

  const out = typeof args.out === 'string' ? args.out : path.join('docs', 'evidence', `burst-${suffix}.json`);
  fs.mkdirSync(path.dirname(out), { recursive: true });
  fs.writeFileSync(out, JSON.stringify(report, null, 2));

  console.log(JSON.stringify(report, null, 2));
  console.log(`\nEvidence written to ${out}`);
  const allOk = Object.values(report.checks).every(Boolean);
  if (!allOk) {
    console.error('BURST CHECKS FAILED');
    process.exit(1);
  }
  console.log('BURST PASS');
}

main().catch((err) => {
  console.error(`burst failed: ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
  process.exit(1);
});
