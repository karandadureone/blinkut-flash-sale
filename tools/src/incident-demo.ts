import { execFile } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { promisify } from 'node:util';
import { fileURLToPath } from 'node:url';
import {
  CheckRunner,
  cfg,
  checkout,
  evalSetup,
  getOrder,
  parseArgs,
  reserve,
  setPspConfig,
  sleep,
  waitFor,
} from './lib';

const execFileAsync = promisify(execFile);
const HERE = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.join(HERE, '..', '..');
const TSX_BIN = path.join(REPO_ROOT, 'node_modules', '.bin', 'tsx');
const COMPOSE_FILE = 'deploy/docker-compose.yml';
const TERMINAL = ['CONFIRMED', 'PAYMENT_FAILED', 'CANCELLED', 'REFUNDED'];

function displayTimezone(): string {
  return process.env.DISPLAY_TIMEZONE || 'Asia/Kolkata';
}

function hhmmInTz(date: Date, tz: string): string {
  return new Intl.DateTimeFormat('en-GB', { timeZone: tz, hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }).format(date);
}

async function compose(extraEnv: Record<string, string | undefined>, ...args: string[]): Promise<string> {
  const env: NodeJS.ProcessEnv = { ...process.env, ...extraEnv };
  for (const [k, v] of Object.entries(extraEnv)) if (v === undefined) delete env[k];
  const { stdout, stderr } = await execFileAsync('docker', ['compose', '-f', COMPOSE_FILE, ...args], {
    cwd: REPO_ROOT,
    timeout: 120_000,
    maxBuffer: 4 * 1024 * 1024,
    env,
  });
  return `${stdout}${stderr}`.trim();
}

async function waitReady(url: string, label: string, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(1500) });
      if (res.ok) return;
    } catch {
      // keep waiting
    }
    await sleep(300);
  }
  throw new Error(`${label} not ready at ${url} within ${timeoutMs}ms`);
}

async function promValue(expr: string): Promise<number> {
  const promUrl = (process.env.PROMETHEUS_URL || 'http://localhost:59090').replace(/\/$/, '');
  const res = await fetch(`${promUrl}/api/v1/query?query=${encodeURIComponent(expr)}`, { signal: AbortSignal.timeout(5000) });
  if (!res.ok) throw new Error(`prometheus HTTP ${res.status}`);
  const body = (await res.json()) as { data?: { result?: Array<{ value?: [number, string] }> } };
  return Number(body.data?.result?.[0]?.value?.[1] ?? 0);
}

async function mcpPost(url: string, payload: unknown): Promise<{ status: number; json: any; text: string }> {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(90_000),
  });
  const text = await res.text();
  let json: any = null;
  try {
    json = text ? JSON.parse(text) : null;
  } catch {
    json = null;
  }
  return { status: res.status, json, text };
}

async function main(): Promise<void> {
  const args = parseArgs();
  const mcpUrl = (process.env.OPS_MCP_URL || 'http://localhost:53010').replace(/\/$/, '');
  const tz = displayTimezone();
  const suite = new CheckRunner('Blinkut induced incident + AI ops MCP diagnosis');
  const runId = Date.now().toString(36);
  const wrongSecret = `whsec_wrong_${runId}_checkout_expects_whsec_aiopen_r2_test`;
  let induced = false;

  const evidenceDir = path.join(REPO_ROOT, 'docs', 'evidence');
  fs.mkdirSync(evidenceDir, { recursive: true });

  const restorePsp = async () => {
    await compose({ MOCK_PSP_WEBHOOK_SECRET: undefined }, 'up', '-d', '--no-deps', '--force-recreate', 'mock-psp').catch(() => undefined);
    await waitReady(`${cfg.pspUrl}/readyz`, 'mock-psp').catch(() => undefined);
    await setPspConfig({ force_outcome: 'random', failure_rate: 0.15, min_delay_ms: 500, max_delay_ms: 3000 }).catch(() => undefined);
  };

  try {
    // ---------------------------------------------------------------------
    suite.section('1. Induce a real incident: PSP signs webhooks with the wrong secret');
    // ---------------------------------------------------------------------
    await compose({ MOCK_PSP_WEBHOOK_SECRET: wrongSecret }, 'up', '-d', '--no-deps', '--force-recreate', 'mock-psp');
    await waitReady(`${cfg.pspUrl}/readyz`, 'mock-psp');
    induced = true;
    await setPspConfig({ force_outcome: 'success', failure_rate: 0, min_delay_ms: 250, max_delay_ms: 350 });
    console.log('  mock-psp recreated with a mismatched signing secret; checkout still trusts whsec_aiopen_r2_test');

    const storeId = `incident-${runId}`;
    const productId = `phone-${runId}`;
    const users = 40;
    const setup = await evalSetup({ store_id: storeId, product_id: productId, stock: users, users, name: 'Incident Flash Phone', price_cents: 49900 });
    const orderIds: string[] = [];
    const startedAt = new Date();
    for (const [i, user] of setup.users.entries()) {
      const rz = await reserve(user.token, { store_id: storeId, product_id: productId, qty: 1 }, { idempotencyKey: `inc-${runId}-res-${i}` });
      if (rz.status !== 201) continue;
      const chk = await checkout(user.token, rz.body.reservation_id, `inc-${runId}-chk-${i}`);
      if (chk.status === 201) orderIds.push(chk.body.id);
    }
    console.log(`  placed ${orderIds.length}/${users} orders starting at ${startedAt.toISOString()}`);
    suite.check('orders created (checkout intent creation still succeeds)', orderIds.length === users, `orders=${orderIds.length}`);

    // PSP delivers signed webhooks ~250-350ms after each intent; checkout rejects them with 401 and logs a warning.
    // PSP keeps retrying with backoff, so 401s keep arriving while the secret is wrong.
    const failures = await waitFor(
      async () => {
        const count = await promValue('sum(webhook_events_total{service="checkout",result="invalid_signature"})');
        const rate = await promValue('sum(rate(webhook_events_total{service="checkout",result="invalid_signature"}[1m]))');
        return count >= 25 && rate >= 0.2 ? { count, rate } : null;
      },
      { timeoutMs: 30_000, intervalMs: 1000, label: 'checkout invalid-signature failures to accumulate' },
    );
    suite.check('checkout is rejecting PSP webhooks (invalid_signature counter climbing)', failures.count >= 25, `total=${failures.count} rate=${failures.rate.toFixed(2)}/s`);

    const pending = orderIds.length > 0 ? await getOrder(setup.users[0]!.token, orderIds[0]!) : null;
    suite.check('affected orders remain unsettled (PAYMENT_PENDING)', pending?.body?.status === 'PAYMENT_PENDING', `status=${pending?.body?.status}`);

    // Give Prometheus one more scrape so the window is fully populated before diagnosing.
    await sleep(6500);
    const incidentTime = new Date();
    const at = hhmmInTz(incidentTime, tz);
    console.log(`  running diagnosis: "why did checkout errors spike at ${at}?" (${tz})`);

    // ---------------------------------------------------------------------
    suite.section('2. AI ops MCP server (HTTP, Streamable HTTP JSON-RPC) answers the question');
    // ---------------------------------------------------------------------
    const init = await mcpPost(`${mcpUrl}/mcp`, {
      jsonrpc: '2.0',
      id: 1,
      method: 'initialize',
      params: { protocolVersion: '2025-03-26', capabilities: {}, clientInfo: { name: 'blinkut-incident-demo', version: '1.0.0' } },
    });
    suite.check('MCP initialize succeeds', init.status === 200 && Boolean(init.json?.result?.serverInfo?.name), `server=${init.json?.result?.serverInfo?.name} protocol=${init.json?.result?.protocolVersion}`);
    await mcpPost(`${mcpUrl}/mcp`, { jsonrpc: '2.0', method: 'notifications/initialized' }).catch(() => undefined);

    const list = await mcpPost(`${mcpUrl}/mcp`, { jsonrpc: '2.0', id: 2, method: 'tools/list', params: {} });
    const toolNames: string[] = (list.json?.result?.tools ?? []).map((t: any) => t.name);
    const expectedTools = ['diagnose_checkout_spike', 'search_logs', 'query_metrics', 'get_order_trace', 'service_health'];
    suite.check('MCP exposes all five ops tools', expectedTools.every((t) => toolNames.includes(t)), toolNames.join(', '));

    const call = await mcpPost(`${mcpUrl}/mcp`, {
      jsonrpc: '2.0',
      id: 3,
      method: 'tools/call',
      params: { name: 'diagnose_checkout_spike', arguments: { at, window_seconds: 300, include_logs: true } },
    });
    const callText: string = call.json?.result?.content?.[0]?.text ?? '';
    let diagnosis: any = null;
    try {
      diagnosis = JSON.parse(callText);
    } catch {
      diagnosis = null;
    }
    suite.check('MCP tools/call returns a diagnosis payload', Boolean(diagnosis?.verdict), `isError=${call.json?.result?.isError ?? false}`);
    if (diagnosis) {
      const verdict = diagnosis.verdict;
      console.log(`  question: ${diagnosis.question}`);
      console.log(`  summary:  ${diagnosis.summary}`);
      console.log(`  ROOT CAUSE: ${verdict.label} [${verdict.root_cause}] (confidence: ${verdict.confidence})`);
      suite.check('diagnosis identifies the webhook signature mismatch as root cause', verdict.root_cause === 'webhook_invalid_signature', `root_cause=${verdict.root_cause} confidence=${verdict.confidence}`);
      suite.check('diagnosis explains the PAYMENT_WEBHOOK_SECRET mismatch', /PAYMENT_WEBHOOK_SECRET/.test(String(verdict.explanation)), String(verdict.explanation).slice(0, 140) + '...');
      const logMsgs: Array<{ service: string; msg: string; count: number }> = diagnosis.logs?.top_messages ?? [];
      const sigLog = logMsgs.find((m) => /invalid signature/i.test(m.msg));
      suite.check('Loki log evidence groups "payment webhook rejected: invalid signature"', Boolean(sigLog) && sigLog!.count > 0, sigLog ? `[${sigLog.service}] x${sigLog.count}: ${sigLog.msg}` : 'not found');
      suite.check('sample correlation IDs included for follow-up', (diagnosis.logs?.sample_correlation_ids ?? []).length > 0, `sample=${(diagnosis.logs?.sample_correlation_ids ?? []).slice(0, 3).join(', ')}`);
      const topCause = (diagnosis.causes_ranked ?? []).find((c: any) => c.elevated);
      suite.check('webhook_invalid_signature is the top-ranked elevated signal', topCause?.key === 'webhook_invalid_signature', `top=${topCause?.key} during_max=${topCause?.during_max} before_avg=${topCause?.before_avg}`);
      fs.writeFileSync(path.join(evidenceDir, 'ai-ops-mcp-diagnosis.json'), JSON.stringify({ mcp_url: `${mcpUrl}/mcp`, asked_at: at, timezone: tz, diagnosis }, null, 2) + '\n');
    }

    // Same question through the operator CLI (same tool implementation, formatted report).
    const cliRun = await execFileAsync(TSX_BIN, ['apps/ops-mcp/src/cli.ts', 'diagnose', '--at', at], {
      cwd: REPO_ROOT,
      timeout: 60_000,
      maxBuffer: 16 * 1024 * 1024,
      env: process.env,
    });
    fs.writeFileSync(path.join(evidenceDir, 'ai-ops-diagnosis.txt'), `$ pnpm ops:diagnose -- --at "${at}"\n\n${cliRun.stdout}`);
    const cliOk = /ROOT CAUSE: .*\[webhook_invalid_signature\]/.test(cliRun.stdout);
    suite.check('CLI `pnpm ops:diagnose -- --at "<HH:MM>"` reports the same root cause', cliOk);

    // ---------------------------------------------------------------------
    suite.section('3. Remediate: restore the shared secret and watch checkout recover');
    // ---------------------------------------------------------------------
    console.log('  recreating mock-psp with the correct webhook secret...');
    await compose({ MOCK_PSP_WEBHOOK_SECRET: undefined }, 'up', '-d', '--no-deps', '--force-recreate', 'mock-psp');
    await waitReady(`${cfg.pspUrl}/readyz`, 'mock-psp');
    induced = false;
    await setPspConfig({ force_outcome: 'success', failure_rate: 0, min_delay_ms: 250, max_delay_ms: 350 });

    const storeFix = `incident-fix-${runId}`;
    const productFix = `phone-fix-${runId}`;
    const setupFix = await evalSetup({ store_id: storeFix, product_id: productFix, stock: 1, users: 1, name: 'Post-fix Phone', price_cents: 49900 });
    const uf = setupFix.users[0]!;
    const rzFix = await reserve(uf.token, { store_id: storeFix, product_id: productFix, qty: 1 });
    const chkFix = await checkout(uf.token, rzFix.body.reservation_id, `inc-fix-${runId}`);
    const fixedOrder = await waitFor(
      async () => {
        const res = await getOrder(uf.token, chkFix.body.id);
        return res.ok && TERMINAL.includes(res.body?.status) ? res.body : null;
      },
      { timeoutMs: 15_000, intervalMs: 250, label: 'post-fix order to settle' },
    );
    suite.check('new order confirms after secret is restored', fixedOrder.status === 'CONFIRMED', `status=${fixedOrder.status}`);

    const recovered = await waitFor(
      async () => {
        const rate = await promValue('sum(rate(webhook_events_total{service="checkout",result="invalid_signature"}[1m]))');
        return rate < 0.01 ? { rate } : null;
      },
      { timeoutMs: 90_000, intervalMs: 2000, label: 'invalid-signature rate to drain' },
    );
    suite.check('invalid-signature rate drains back to zero after remediation', recovered.rate < 0.01, `rate=${recovered.rate.toFixed(4)}/s`);
    const webhookOkRate = await promValue('sum(rate(webhook_events_total{service="checkout",result=~"processed|duplicate|ok|accepted"}[2m]))');
    console.log(`  webhook success rate over last 2m: ${webhookOkRate.toFixed(3)}/s (retries of previously rejected deliveries now succeed or orders were already cancelled/refunded)`);
  } catch (err) {
    suite.fail('scenario threw', err instanceof Error ? err.stack ?? err.message : String(err));
  } finally {
    if (induced) await restorePsp();
    else await setPspConfig({ force_outcome: 'random', failure_rate: 0.15, min_delay_ms: 500, max_delay_ms: 3000 }).catch(() => undefined);
  }

  const summary = suite.summary();
  if (summary.failed > 0) process.exit(1);
}

main().catch((err) => {
  console.error(`incident demo failed: ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
  process.exit(1);
});
