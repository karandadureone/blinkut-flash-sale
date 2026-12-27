# AI Ops (MCP Server + CLI)

**Live endpoint:** `POST https://blinkut-flash-sale.karandadureone.workers.dev/mcp` — the MCP server is embedded in
the Cloudflare Worker (`workers/src/ops.ts`) and reads the Durable Object's own logs, metrics, orders and service
health. The exact same five tools and JSON-RPC protocol are exposed by the standalone `apps/ops-mcp` service in the
Docker Compose reference stack (over Streamable HTTP on `:53010/mcp` and stdio). The server is **read-only**.

## Tools

| Tool | Purpose | Main inputs |
|---|---|---|
| `diagnose_checkout_spike` | Answers "why did checkout errors spike around `<time>`?" with a ranked, evidence-backed root cause, timeline, log groups, sample correlation IDs and suggested actions. | `at` (`"20:03"` in display timezone, ISO-8601, or epoch seconds; default now), `window_seconds` (30–3600, default 300), `include_logs` (default true) |
| `search_logs` | Search structured logs in Loki. Free text is matched with `|=`; a query containing `{` is treated as LogQL. | `query`, `start`, `end`, `limit` (≤500), `service` |
| `query_metrics` | Bounded PromQL range query (≤6h range, step ≥5s, ≤~1500 points). | `promql`, `start`, `end`, `step` |
| `get_order_trace` | Order view + emitted event timeline + received webhooks + notifications + saga diagnostics for one order. | `order_id` |
| `service_health` | Health/readiness and key counters for catalog, inventory, checkout, notification, mock-psp. | — |

Time inputs accept `HH:MM` (interpreted in `DISPLAY_TIMEZONE`, default `Asia/Kolkata`), ISO-8601, relative durations
like `-15m`, or nothing (defaults to the last 15 minutes; diagnosis defaults to now).

## How diagnosis works

1. **Windows:** `at` is the center of a 300s "during" window (clamped at `now`). The baseline is the equal-length window
   immediately before it.
2. **Signals compared during vs baseline:** webhook signature rejections, checkout webhook dependency errors, checkout
   5xx, checkout 429 shedding, PSP webhook delivery errors, inventory 5xx, inventory 429 (rate limit / waiting room /
   bulkhead), checkout DB pool waiters, outbox lag, DLQ growth, checkout p95 latency, plus checkout error-rate and
   throughput/status/route breakdowns. In the live Worker these series and logs are read from the Durable Object's
   SQLite metrics/log tables (`metric_totals`, `request_latency_totals`, `requests`, `logs`, `dlq`); in Compose they
   are queried from Prometheus and Loki.
3. **Ranking:** each signal gets an elevation score (ratio/absolute change vs baseline); the top elevated signal (or the
   error-rate route breakdown if none stands out) determines the root cause key with high/medium/low confidence.
4. **Logs:** Loki is queried for `level=warn|error` in the window, grouped by service + normalized message, with sample
   correlation IDs attached. Those IDs can be fed to `search_logs` for full traces.
5. **Output:** question, window, summary, verdict (`root_cause`, `label`, `confidence`, `explanation`,
   `suggested_actions`, `supporting_log_messages`), `causes_ranked`, `signals`, `logs`, `order_examples` (if any),
   `timeline`.

Known root-cause keys include `webhook_invalid_signature`, `webhook_dependency_errors`, `checkout_5xx`, `checkout_429`,
`checkout_psp_errors`, `inventory_5xx`, `inventory_429`, `checkout_db_waiting`, `outbox_lag`, `dlq`,
`checkout_p95_latency`, `no_significant_checkout_error_spike`, `undetermined_checkout_errors`.

### Worked example (real induced incident)

`pnpm incident:demo` recreates `mock-psp` with a signing secret different from checkout's `PAYMENT_WEBHOOK_SECRET`,
places 40 orders, then asks the MCP server (and the CLI) about the spike:

```
$ pnpm ops:diagnose -- --at "02:55"

=== Blinkut AI Ops Diagnosis ===
Question: why did checkout errors spike at 02:55?
Summary: Checkout errors spiked around 2026-12-27 02:55:00 Asia/Kolkata: top cause "Payment webhooks rejected:
invalid signature/timestamp" (webhook_invalid_signature) — during avg 2.2145, peak 2.2145 vs before avg 0.
Checkout error rate 0.00% → 91.72% (peak 91.72%), p95 0.105s → 0.005s.

ROOT CAUSE: Payment webhooks rejected: invalid signature/timestamp [webhook_invalid_signature] (confidence: high)
Checkout is rejecting PSP webhooks during signature verification ... The most likely cause is a
PAYMENT_WEBHOOK_SECRET mismatch between checkout and the PSP/webhook sender, or clock skew beyond the 300s
timestamp tolerance.

Logs matching window (326):
  [mock-psp] warn x160: webhook delivery failed; will retry
  [checkout] warn x160: payment webhook rejected: invalid signature
  ...
Suggested actions:
  - Compare PAYMENT_WEBHOOK_SECRET on checkout and mock-psp (or the external PSP); rotate/align them and redeploy.
  - Check host clock sync (timedatectl) — signatures older/newer than 300s are rejected.
  ...
```

Full outputs: [`docs/evidence/ai-ops-diagnosis.txt`](evidence/ai-ops-diagnosis.txt),
[`docs/evidence/ai-ops-mcp-diagnosis.json`](evidence/ai-ops-mcp-diagnosis.json),
[`docs/evidence/incident-diagnosis-run.txt`](evidence/incident-diagnosis-run.txt). After restoring the shared secret the
demo confirms a new order confirms and the `invalid_signature` rate drains to zero.

### Worked example (live public Worker)

`pnpm worker:mcp` (with `PUBLIC_BASE_URL=https://blinkut-flash-sale.karandadureone.workers.dev`) places a real order,
then sends 40 webhooks signed with an invalid signature to `/api/payments/webhook` and asks the public MCP endpoint
why checkout errors spiked:

```
$ pnpm worker:mcp
Created order ord_8cbf28f5-c529-449a-9487-91ce4edc224d (payment pay_cdde0a69-20c4-41a8-afad-2a41664c7421)
  PASS  induced invalid-signature webhook burst is rejected with 401 — 401=40/40
  PASS  MCP initialize returns server info — server=blinkut-ops-mcp protocol=2025-03-26
  PASS  MCP exposes all five ops tools — diagnose_checkout_spike, get_order_trace, query_metrics, search_logs, service_health
  PASS  diagnosis identifies invalid webhook signature as root cause (confidence high) — root_cause=webhook_invalid_signature confidence=high
  PASS  log evidence groups the rejected webhook warnings — [checkout] payment webhook rejected: invalid signature (x40)
  ...
ROOT CAUSE: Payment webhooks rejected: invalid signature/timestamp [webhook_invalid_signature]
Blinkut Worker MCP incident diagnosis: 12 passed, 0 failed
```

Full evidence: [`docs/evidence/worker-mcp-diagnosis.txt`](evidence/worker-mcp-diagnosis.txt) and
[`docs/evidence/worker-mcp-diagnosis.json`](evidence/worker-mcp-diagnosis.json). Note: because the DLQ signal is a
5-minute rolling increase, run `pnpm worker:mcp` after any DLQ test or wait 5 minutes so unrelated DLQ records are not
in the diagnosis window.

## Transports

### 1. Live Worker HTTP endpoint (embedded)

`POST https://blinkut-flash-sale.karandadureone.workers.dev/mcp` accepts the same stateless JSON-RPC calls as below
with `content-type: application/json`. It is implemented inside the Worker/Durable Object, so metrics/logs/traces are
local to the deployment (no extra URLs or Prometheus/Loki credentials needed). Example:

```bash
MCP=https://blinkut-flash-sale.karandadureone.workers.dev/mcp
curl -sS -X POST "$MCP" -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"curl","version":"1.0"}}}'
curl -sS -X POST "$MCP" -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"diagnose_checkout_spike","arguments":{"window_seconds":120,"include_logs":true}}}'
```

### 2. HTTP (Streamable HTTP, stateless) — Compose reference

In the local stack, `ops-mcp` serves `POST http://localhost:53010/mcp` (container port 3010). It is bound to
`127.0.0.1` on the host and has **no authentication**, so keep it on loopback or put it behind an authenticated
proxy / SSH tunnel. Each POST is stateless JSON-RPC; responses are JSON (`enableJsonResponse: true`).

```bash
MCP=http://localhost:53010/mcp

# 1) initialize
curl -sS -X POST "$MCP" -H 'content-type: application/json' -H 'accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"curl","version":"1.0"}}}'

# 2) list tools
curl -sS -X POST "$MCP" -H 'content-type: application/json' -H 'accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}'

# 3) ask why checkout errors spiked at 02:55
curl -sS -X POST "$MCP" -H 'content-type: application/json' -H 'accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"diagnose_checkout_spike","arguments":{"at":"02:55","window_seconds":300,"include_logs":true}}}'
```

Any MCP client that supports Streamable HTTP can point at that URL (with `Accept: application/json, text/event-stream`).

### 3. stdio — for local MCP clients (Claude Desktop, MCP-capable editors/agents)

`pnpm ops:mcp` (or `OPS_MCP_TRANSPORT=stdio tsx apps/ops-mcp/src/server.ts` from the repo root) speaks MCP over stdio.
Example generic client configuration:

```json
{
  "mcpServers": {
    "blinkut-ops": {
      "command": "pnpm",
      "args": ["--dir", "/path/to/blinkut-flash-sale", "ops:mcp"],
      "env": {
        "PROMETHEUS_URL": "http://localhost:59090",
        "LOKI_URL": "http://localhost:53100",
        "DISPLAY_TIMEZONE": "Asia/Kolkata",
        "INTERNAL_TOKEN": "dev-internal-token-change-me",
        "CATALOG_BASE_URL": "http://localhost:53002",
        "INVENTORY_BASE_URL": "http://localhost:53001",
        "CHECKOUT_BASE_URL": "http://localhost:53003",
        "NOTIFICATION_BASE_URL": "http://localhost:53004",
        "MOCK_PSP_BASE_URL": "http://localhost:53006"
      }
    }
  }
}
```

Adjust `command`/paths for your client; `pnpm` must be on `PATH` (or invoke `node_modules/.bin/tsx
apps/ops-mcp/src/server.ts` directly). For a deployed VM, either run the client on the VM, or forward the ports over
SSH (`ssh -L 59090:127.0.0.1:59090 -L 53100:127.0.0.1:53100 -L 53010:127.0.0.1:53010 ...`) and keep URLs as above.

## CLI

The CLI uses the same functions as the MCP tools:

```bash
pnpm ops:diagnose -- --at "20:03"                 # formatted report (IST unless DISPLAY_TIMEZONE is set)
pnpm ops:diagnose -- --at "2026-12-27T02:55:00+05:30" --json > diagnosis.json
pnpm ops:diagnose -- --at "20:03" --window 600 --no-logs

# extra subcommands (run from repo root)
node_modules/.bin/tsx apps/ops-mcp/src/cli.ts trace --order ord_...
node_modules/.bin/tsx apps/ops-mcp/src/cli.ts logs --query "invalid signature" --start -15m --service checkout
node_modules/.bin/tsx apps/ops-mcp/src/cli.ts metrics --query 'sum(rate(http_requests_total[1m]))'
node_modules/.bin/tsx apps/ops-mcp/src/cli.ts health
```

Environment: `PROMETHEUS_URL` (default `http://localhost:59090`), `LOKI_URL` (`http://localhost:53100`),
`DISPLAY_TIMEZONE` (`Asia/Kolkata`), `INTERNAL_TOKEN` (`dev-internal-token-change-me`), and service base URLs
(`CATALOG_BASE_URL`, `INVENTORY_BASE_URL`, `CHECKOUT_BASE_URL`, `NOTIFICATION_BASE_URL`, `MOCK_PSP_BASE_URL`).
In Compose these point at internal hostnames.

## Notes & limits

- Diagnosis depends on recent metric/log samples: wait a few seconds after an incident before asking. In Compose it
  depends on Prometheus scrape windows (~1–2 scrapes, 5s each); the Worker evaluates its own persisted series
  immediately. If the spike is outside the window, adjust `--at` or `--window`.
- The `checkout_error_rate` includes 4xx (e.g. webhook 401) and 5xx; the report shows the status/route breakdown so it
  is clear what drove the spike.
- The server never mutates state; remediation is left to the operator (or an agent acting with separate credentials).
- `search_logs` and `query_metrics` are bounded (time range, points, limit) to avoid overloading Prometheus/Loki.
