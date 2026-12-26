import { cfg, parseArgs, request } from './lib';

async function main(): Promise<void> {
  const args = parseArgs();
  const store = typeof args.store === 'string' ? args.store : 'demo';
  const token = typeof args.token === 'string' ? args.token : process.env.VERIFY_TOKEN || process.env.EVAL_TOKEN || '';
  if (!token) {
    console.error('Usage: restock --store <store_id> --token <user JWT> [--window 24] [--lead 3] [--target 7]');
    console.error('The token is any valid user token (e.g. from POST /api/eval/setup or seed output).');
    process.exit(2);
  }
  const params = new URLSearchParams({
    window_hours: String(args.window ?? 24),
    lead_time_days: String(args.lead ?? 3),
    target_days: String(args.target ?? 7),
  });
  const res = await request(cfg.publicBaseUrl, 'GET', `/api/stores/${encodeURIComponent(store)}/restock-suggestions?${params}`, { token });
  if (!res.ok) {
    console.error(`restock-suggestions failed: HTTP ${res.status} ${res.text.slice(0, 300)}`);
    process.exit(1);
  }
  if (args.json) {
    console.log(JSON.stringify(res.body, null, 2));
    return;
  }
  console.log(`Restock suggestions for store ${store} (window=${res.body.params.window_hours}h lead=${res.body.params.lead_time_days}d target=${res.body.params.target_days}d)`);
  console.log('formula:', JSON.stringify(res.body.formula));
  for (const s of res.body.suggestions) {
    console.log(
      `  ${s.needs_restock ? 'RESTOCK' : 'ok     '} ${s.product_id}: stock=${s.current_stock} sold=${s.units_sold_in_window} velocity=${s.velocity_units_per_day}/day days_of_cover=${s.days_of_cover ?? 'n/a'} reorder_point=${s.reorder_point} target=${s.target_level} suggested_qty=${s.suggested_reorder_qty} reason=${s.reason}`,
    );
  }
}

main().catch((err) => {
  console.error(`restock failed: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
});
