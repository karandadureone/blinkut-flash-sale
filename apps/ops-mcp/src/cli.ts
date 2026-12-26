import { diagnoseCheckoutSpike, formatDiagnosisReport } from './diagnose';
import { getOrderTrace, queryMetrics, searchLogs, serviceHealth } from './tools';

function parseArgs(argv: string[]): Record<string, string | boolean> {
  const out: Record<string, string | boolean> = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (!arg.startsWith('--')) continue;
    const eq = arg.indexOf('=');
    const key = eq >= 0 ? arg.slice(2, eq) : arg.slice(2);
    if (eq >= 0) {
      out[key] = arg.slice(eq + 1);
    } else if (i + 1 < argv.length && !argv[i + 1]!.startsWith('--')) {
      out[key] = argv[++i]!;
    } else {
      out[key] = true;
    }
  }
  return out;
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  const command = argv[0] && !argv[0].startsWith('--') ? argv[0] : 'diagnose';
  const args = parseArgs(command === 'diagnose' && argv[0] && !argv[0].startsWith('--') ? argv.slice(1) : argv);

  if (args.help || command === 'help') {
    console.log(`Blinkut AI Ops CLI

Usage:
  pnpm ops:diagnose -- --at "20:03" [--window 300] [--json] [--no-logs]
  tsx apps/ops-mcp/src/cli.ts trace --order ord_...
  tsx apps/ops-mcp/src/cli.ts logs --query "invalid signature" [--start -15m]
  tsx apps/ops-mcp/src/cli.ts metrics --query 'sum(rate(http_requests_total[1m]))'
  tsx apps/ops-mcp/src/cli.ts health

Environment:
  PROMETHEUS_URL (default http://localhost:59090)
  LOKI_URL (default http://localhost:53100)
  DISPLAY_TIMEZONE (default Asia/Kolkata)
  INTERNAL_TOKEN, *_BASE_URL for service health and order traces
`);
    return;
  }

  if (command === 'diagnose') {
    const result = await diagnoseCheckoutSpike({
      at: args.at ? String(args.at) : undefined,
      window_seconds: args.window ? Number(args.window) : args['window-seconds'] ? Number(args['window-seconds']) : undefined,
      include_logs: !args['no-logs'],
    });
    if (args.json) console.log(JSON.stringify(result, null, 2));
    else console.log(formatDiagnosisReport(result));
    return;
  }

  if (command === 'trace') {
    const result = await getOrderTrace({ order_id: String(args.order ?? args['order-id'] ?? '') });
    console.log(JSON.stringify(result, null, 2));
    return;
  }

  if (command === 'logs') {
    const result = await searchLogs({
      query: String(args.query ?? ''),
      start: args.start ? String(args.start) : undefined,
      end: args.end ? String(args.end) : undefined,
      limit: args.limit ? Number(args.limit) : undefined,
      service: args.service ? String(args.service) : undefined,
    });
    console.log(JSON.stringify(result, null, 2));
    return;
  }

  if (command === 'metrics') {
    const result = await queryMetrics({
      promql: String(args.query ?? args.promql ?? ''),
      start: args.start ? String(args.start) : undefined,
      end: args.end ? String(args.end) : undefined,
      step: args.step ? String(args.step) : undefined,
    });
    console.log(JSON.stringify(result, null, 2));
    return;
  }

  if (command === 'health') {
    console.log(JSON.stringify(await serviceHealth(), null, 2));
    return;
  }

  throw new Error(`Unknown command ${JSON.stringify(command)}; try --help`);
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
