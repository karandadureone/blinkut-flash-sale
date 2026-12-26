# Load tests (k6)

k6 scripts for the Blinkut Flash Sale API. They use a prebuilt k6 Docker image (`grafana/k6:0.54.0`) because k6 is
not installed on the host. All scripts read `BASE_URL` (default `http://localhost:8080`).

```
loadtest/k6/
  lib.js            shared HTTP helpers, counters/trends, expected statuses (409/429 are expected, 5xx are not)
  flash-sale.js     300 VUs x 1 iteration: browse -> reserve -> checkout -> poll order -> teardown invariants
  smoke.js          wrapper around flash-sale with small defaults (USERS=60, STOCK=10) for deployed smoke runs
  catalog-read.js   constant-arrival-rate cached catalog read benchmark (default 1000 RPS for 30s)
  results/          JSON summaries written by prior runs
```

## Run against local Compose

From the repository root (stack up with `pnpm compose:up`):

```bash
# Full flash sale: 300 users racing for 50 units, PSP default random failures
docker run --rm --network host \
  -e BASE_URL=http://localhost:8080 -e USERS=300 -e STOCK=50 \
  -v "$PWD/loadtest/k6:/scripts" -v "$PWD/loadtest/k6/results:/scripts/results" \
  grafana/k6:0.54.0 run /scripts/flash-sale.js

# Cached catalog reads: 1,000 RPS for 20 seconds
docker run --rm --network host \
  -e BASE_URL=http://localhost:8080 -e RATE=1000 -e DURATION=20s \
  -v "$PWD/loadtest/k6:/scripts" -v "$PWD/loadtest/k6/results:/scripts/results" \
  grafana/k6:0.54.0 run /scripts/catalog-read.js

# Quick smoke for a deployed URL (HTTPS; don't pass --network host if docker remaps it)
docker run --rm --network host \
  -e BASE_URL=https://<your-host> -e USERS=60 -e STOCK=10 \
  -v "$PWD/loadtest/k6:/scripts" -v "$PWD/loadtest/k6/results:/scripts/results" \
  grafana/k6:0.54.0 run /scripts/smoke.js
```

k6 is run with `--network host` so `localhost:8080` resolves to the host Caddy; on Docker Desktop (macOS/Windows)
replace `localhost` with `host.docker.internal` and drop `--network host` (ports are mapped on the host). The `/scripts`
mount lets `SUMMARY_OUT` (default `/scripts/results/<file>.json`) persist summaries into `loadtest/k6/results/`.

## Environment variables

| Variable | Default | Used by | Meaning |
|---|---|---|---|
| `BASE_URL` | `http://localhost:8080` | all | Public edge URL (Caddy). |
| `USERS` | `300` | flash-sale, smoke | Number of virtual users = number of user tokens minted by eval setup. |
| `STOCK` | `50` | flash-sale, smoke | Units seeded by `POST /api/eval/setup`. |
| `STORE_ID` / `PRODUCT_ID` | `k6-flash-<runid>` / `flash-<runid>` | flash-sale | Override seeds (useful for fixed test products; avoid waiting-room-gated `demo:flash-1`). |
| `SETTLE_TIMEOUT` | `35` | flash-sale | Seconds teardown waits for orders to reach a terminal state before counting `order_unsettled`. |
| `RATE` | `1000` | catalog-read | Target requests/second (constant-arrival-rate). |
| `DURATION` | `30s` (run used `20s`) | catalog-read | Test duration. |
| `PRE_VUS` / `MAX_VUS` | `100` / `400` | catalog-read | Pre-allocated and max VUs. |
| `SUMMARY_OUT` | `/scripts/results/<prefix>` | all | Where `handleSummary` writes the JSON summary. |

## What the scripts check

- **flash-sale.js**: thresholds `reserve_5xx count==0`, `checkout_5xx count==0`, `catalog_errors count==0`,
  `http_req_failed rate<0.01`, catalog p95 < 1000 ms, reserve p95 < 1500 ms, checkout p95 < 2000 ms. Custom metrics:
  `reserve_created`, `reserve_sold_out`, `reserve_429`, `reserve_other_4xx`, `reserve_5xx`, `checkout_created`,
  `checkout_replay`, `checkout_429`, `checkout_5xx`, `checkout_other_errors`, `catalog_ok`, `catalog_errors`,
  `order_confirmed`, `order_payment_failed`, `order_cancelled`, `order_refunded`, `order_unsettled`, `settle_ms`.
  Teardown queries `GET /api/eval/state` and asserts `reserved + sold <= on_hand`, `reserve_created == STOCK` (for
  success-forced runs), `oversell == 0`, all accepted orders settled, and final statuses are consistent. Set
  `MOCK_PSP_FORCE_OUTCOME=success`/config for deterministic all-confirmed runs; defaults exercise the 15% failure path.
- **catalog-read.js**: thresholds `catalog_errors count==0` and p95 < 100 ms; reports achieved RPS, hits, latency
  percentiles and any failed thresholds.
- **Expected statuses**: `http.setResponseCallback(http.expectedStatuses({min:200,max:201},400,403,404,409,429))` in
  `lib.js` means `409 SOLD_OUT` and `429` shedding count as expected outcomes (tracked by counters), while 5xx and
  other statuses count as failures (`http_req_failed`).

## Reading results

The JSON summaries in `loadtest/k6/results/` (and copies in `docs/evidence/`) include the custom counters plus
`http_req_duration` percentiles. See [`docs/load-test-results.md`](../docs/load-test-results.md) for the latest local
results and interpretation.

Tip: avoid running `flash-sale.js` concurrently with `catalog-read.js` or other tests; each run seeds its own
store/product, and shared host CPU/PSP latency will skew percentiles. Restore PSP defaults after forcing outcomes:
`{"force_outcome":"random","failure_rate":0.15,"min_delay_ms":500,"max_delay_ms":3000}` via
`POST http://localhost:53006/internal/test/config` with `x-internal-token` (dev default `dev-internal-token-change-me`).
