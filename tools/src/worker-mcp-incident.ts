import fs from 'node:fs';
import path from 'node:path';
import {
  CheckRunner,
  cfg,
  checkout,
  evalSetup,
  parseArgs,
  request,
  reserve,
  sleep,
} from './lib';

async function mcp(method: string, params?: unknown): Promise<any> {
  const res = await request<any>(cfg.publicBaseUrl, 'POST', '/mcp', {
    body: { jsonrpc: '2.0', id: 1, method, ...(params ? { params } : {}) },
  });
  if (!res.ok) throw new Error(`MCP ${method} failed: HTTP ${res.status} ${res.text.slice(0, 200)}`);
  return res.body;
}

async function mcpTool(name: string, args: Record<string, unknown> = {}): Promise<any> {
  const body = await mcp('tools/call', { name, arguments: args });
  const text = body?.result?.content?.[0]?.text;
  if (body?.result?.isError) throw new Error(`MCP tool ${name} error: ${text}`);
  return JSON.parse(text);
}

async function main(): Promise<void> {
  const args = parseArgs();
  const suite = new CheckRunner('Blinkut Worker MCP incident diagnosis');
  const runId = Date.now().toString(36);
  console.log(`Target: ${cfg.publicBaseUrl}`);

  // 1) Real order for order-trace verification.
  const setup = await evalSetup({
    store_id: `worker-mcp-${runId}`,
    product_id: 'phone',
    stock: 5,
    users: 1,
    name: 'MCP Phone',
    price_cents: 49900,
  });
  const user = setup.users[0]!;
  const res = await reserve(user.token, { store_id: setup.store_id, product_id: setup.product_id, qty: 1 }, {
    idempotencyKey: `mcp-res-${runId}`,
  });
  if (res.status !== 201) throw new Error(`reserve failed: HTTP ${res.status} ${res.text.slice(0, 200)}`);
  const ord = await checkout(user.token, res.body.reservation_id, `mcp-order-${runId}`);
  if (ord.status !== 201) throw new Error(`checkout failed: HTTP ${ord.status} ${ord.text.slice(0, 200)}`);
  const orderId = String(ord.body.id);
  const paymentId = String(ord.body.payment?.payment_id ?? '');
  console.log(`Created order ${orderId} (payment ${paymentId})`);

  // 2) Induce a real incident signal: burst of payment webhooks with an invalid signature.
  const spikeAt = new Date();
  const burst = 40;
  const statuses: number[] = [];
  for (let i = 0; i < burst; i++) {
    const payload = {
      id: `evt_bad_sig_${runId}_${i}`,
      type: 'payment.succeeded',
      created_at: new Date().toISOString(),
      data: {
        payment_id: paymentId || `pay_bad_${runId}`,
        order_id: orderId,
        amount_cents: 49900,
        currency: 'INR',
      },
    };
    const r = await request(cfg.publicBaseUrl, 'POST', '/api/payments/webhook', {
      body: payload,
      headers: { 'x-signature': `t=${Math.floor(Date.now() / 1000)},v1=${'0'.repeat(64)}` },
    });
    statuses.push(r.status);
  }
  suite.check(
    'induced invalid-signature webhook burst is rejected with 401',
    statuses.filter((s) => s === 401).length === burst,
    `401=${statuses.filter((s) => s === 401).length}/${burst}`,
  );
  await sleep(250);

  // 3) MCP protocol + tool discovery.
  const init = await mcp('initialize', { protocolVersion: '2025-03-26', capabilities: {}, clientInfo: { name: 'worker-mcp-evidence', version: '1.0.0' } });
  suite.check(
    'MCP initialize returns server info',
    init?.result?.serverInfo?.name === 'blinkut-ops-mcp',
    `server=${init?.result?.serverInfo?.name} protocol=${init?.result?.protocolVersion}`,
  );
  const list = await mcp('tools/list');
  const names = (list?.result?.tools ?? []).map((t: any) => t.name).sort();
  const expected = ['diagnose_checkout_spike', 'get_order_trace', 'query_metrics', 'search_logs', 'service_health'];
  suite.check(
    'MCP exposes all five ops tools',
    expected.every((n) => names.includes(n)),
    names.join(', '),
  );

  // 4) Diagnosis of the induced spike.
  const at = spikeAt.toISOString();
  const diagnosis = await mcpTool('diagnose_checkout_spike', { at, window_seconds: 120 });
  suite.check(
    'diagnosis identifies invalid webhook signature as root cause (confidence high)',
    diagnosis?.verdict?.root_cause === 'webhook_invalid_signature' && diagnosis?.verdict?.confidence === 'high',
    `root_cause=${diagnosis?.verdict?.root_cause} confidence=${diagnosis?.verdict?.confidence}`,
  );
  suite.check(
    'diagnosis explains the PAYMENT_WEBHOOK_SECRET mismatch / clock skew',
    String(diagnosis?.verdict?.explanation ?? '').includes('PAYMENT_WEBHOOK_SECRET'),
    String(diagnosis?.verdict?.explanation ?? '').slice(0, 140),
  );
  const topLogMsgs = (diagnosis?.logs?.top_messages ?? [])
    .map((m: any) => `[${m.service}] ${m.msg} (x${m.count})`)
    .join(' | ');
  suite.check(
    'log evidence groups the rejected webhook warnings',
    String(topLogMsgs).includes('payment webhook rejected: invalid signature'),
    String(topLogMsgs).slice(0, 200),
  );
  suite.check(
    'diagnosis ranks webhook_invalid_signature as the top elevated signal',
    diagnosis?.causes_ranked?.[0]?.key === 'webhook_invalid_signature' && diagnosis?.causes_ranked?.[0]?.elevated === true,
    `top=${diagnosis?.causes_ranked?.[0]?.key} during_max=${diagnosis?.causes_ranked?.[0]?.during_max}`,
  );
  const breakdown = diagnosis?.impact?.checkout_4xx_5xx_breakdown ?? [];
  suite.check(
    'impact breakdown shows 401 responses on /api/payments/webhook',
    breakdown.some((b: any) => b.route === '/api/payments/webhook' && b.status === '401'),
    JSON.stringify(breakdown.slice(0, 4)),
  );
  console.log(`\nQuestion: ${diagnosis?.question}`);
  console.log(`Summary:  ${diagnosis?.summary}`);
  console.log(`ROOT CAUSE: ${diagnosis?.verdict?.label} [${diagnosis?.verdict?.root_cause}]`);
  console.log(`Sample:   ${(diagnosis?.logs?.sample_correlation_ids ?? []).slice(0, 3).join(', ')}`);
  if (typeof args.save === 'string' && args.save) {
    const out = path.resolve(process.cwd(), args.save);
    fs.writeFileSync(out, JSON.stringify(diagnosis, null, 2) + '\n');
    console.log(`Saved full diagnosis JSON to ${out}`);
  }

  // 5) Companion MCP tools.
  const logs = await mcpTool('search_logs', {
    query: '{service="checkout"} |= "payment webhook rejected: invalid signature"',
    start: '-10m',
    limit: 5,
  });
  suite.check('search_logs finds the invalid-signature warnings', Number(logs?.count ?? 0) > 0, `count=${logs?.count}`);

  const metrics = await mcpTool('query_metrics', {
    promql: 'sum(rate(webhook_events_total{service="checkout",result="invalid_signature"}[5m]))',
    start: '-5m',
    step: '15s',
  });
  const maxMetric = Math.max(0, ...(metrics?.series ?? []).map((s: any) => Number(s.max ?? 0)));
  suite.check('query_metrics reports a non-zero invalid-signature rate', maxMetric > 0, `max=${maxMetric}`);

  const trace = await mcpTool('get_order_trace', { order_id: orderId });
  suite.check('get_order_trace returns the order and correlated logs', trace?.found === true && Number(trace?.logs_count ?? 0) > 0, `found=${trace?.found} logs=${trace?.logs_count}`);

  const health = await mcpTool('service_health');
  suite.check(
    'service_health reports all Worker services healthy',
    health?.overall === 'healthy' && (health?.services ?? []).length === 6,
    `overall=${health?.overall} services=${(health?.services ?? []).length}`,
  );

  const summary = suite.summary();
  if (summary.failed > 0) process.exit(1);
}

main().catch((err) => {
  console.error(`worker-mcp-incident failed: ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
  process.exit(1);
});
