# Load Test Results (local reference + public Cloudflare Worker)

The k6 benchmarks below were measured on **27 Dec 2026 (IST)** against the full Docker Compose stack on a single Linux
machine (Node v22.14.0 host, 22 GiB RAM, NVMe disk, Docker Compose v5.8.1). The stack ran 14 containers at the time
of the load tests (5 services, Postgres 16, Redis 7, Redpanda, Prometheus, Loki, Promtail, Grafana, Caddy, ops-mcp) on
one host; Alertmanager was added afterwards for email alerts and is not in the request path. Traffic went through
Caddy on `http://localhost:8080`.

The live public Cloudflare Worker at **https://blinkut-flash-sale.karandadureone.workers.dev** was verified with the
same contract smoke/E2E suites plus a 100-user concurrent burst, zero-oversell verifier, nearest-store demo, catalog
replay, DLQ/replay demo and MCP incident diagnosis — results in the public Worker section below. The heavy k6 runs
(1,000 RPS catalog read, 300-VU flash sale) were not repeated against the Worker because of Workers Free daily limits
and single-Durable-Object throughput; they remain reference-stack evidence.

Raw evidence is in [`docs/evidence/`](evidence/).

## Public Cloudflare Worker (live, Free plan)

Measured on 27 Dec 2026 (UTC) against `https://blinkut-flash-sale.karandadureone.workers.dev` (one Worker + one
SQLite Durable Object, embedded mock PSP, Workers Free plan; no credit card).

| Test | Load | Result | Evidence |
|---|---|---|---|
| Smoke (`pnpm smoke`) | same contract walkthrough | PASS — order CONFIRMED, catalog synced, notification delivered once | `worker-smoke.txt` |
| E2E (`pnpm e2e`) | full contract + concurrency suite | **76 passed, 0 failed** | `worker-e2e.txt` |
| Concurrent flash burst (`pnpm burst`) | 100 users, 10 stock, checkout for winners | 10 `201` + 90 `409 SOLD_OUT`; **oversell 0**; 10/10 checkout `201`; 9 CONFIRMED / 1 PAYMENT_FAILED; 0 unsettled; 9/9 notifications; reserve 44.4 RPS over 2.252 s | `worker-burst.json`, `worker-burst.txt` |
| Zero-oversell verification (`pnpm verify:oversell -- --all`) | all products in DO | **18 checked, 0 skipped, 0 failed, oversell 0** | `worker-oversell-verify.txt` |
| Nearest-store fulfilment (`pnpm nearest`) | two stores sharing a product | **5/5 PASS** | `worker-nearest-store.txt` |
| Catalog replay (`pnpm worker:replay`) | `POST /internal/replay/reset` + apply every outbox event | **78 events replayed, 0 errors, snapshot byte-identical** (5/5 checks) | `worker-replay.txt` |
| DLQ + replay (`pnpm worker:dlq`) | poison outbox event + seeded valid DLQ record | **11/11 PASS** — poison → DLQ with error, `dlq_events_total` increments, poison replay `422 DLQ_REPLAY_FAILED`, valid replay `processed`, re-replay `duplicate`, records retained | `worker-dlq.txt` |
| MCP incident diagnosis (`pnpm worker:mcp`) | 40 invalid-signature webhooks on a real order | **12/12 PASS** — root cause `webhook_invalid_signature` (high confidence), all 5 MCP tools work | `worker-mcp-diagnosis.txt`, `worker-mcp-diagnosis.json` |
| Grafana Cloud alerting | temporary firing test rule | rule fired → policy `blinkut-email` → email received at `karandaduretwo@gmail.com` | `grafana-alerting-test.txt` |

Worker burst details (from `worker-burst.json`):

| Phase | Result |
|---|---|
| Browse | 100/100 `200` (99 cache HIT, 1 MISS); avg 1030.2 ms, p50 914.2 ms, p95 1721 ms |
| Reserve | **10 `201`**, **90 `409 SOLD_OUT`**, 0 errors; 2.252 s for 100 requests (44.4 RPS); avg 630 ms, p50 549.5 ms, p95 1007.5 ms, max 2237.8 ms |
| Checkout | 10/10 `201`; avg 417.3 ms, p95 563.4 ms |
| Settlement | **9 CONFIRMED**, 1 PAYMENT_FAILED (PSP random failure rate), 0 unsettled; 9 confirmed orders each had exactly one notification |
| Inventory | after reserve `on_hand=10 reserved=10 sold=0 available=0`; final `on_hand=10 reserved=0 sold=9 available=1 stock_version=21`; **oversell 0** |
| Checks | `zero_oversell`, `accepted_equals_stock`, `zero_5xx_reserve`, `no_unsettled_orders`, `notifications_complete` all true |

Digital (Cloudflare) latency includes client → edge network round-trips from the test host and DO single-writer
serialization; status correctness and invariants match the local reference.

## Local reference Summary

| Test | Load | Result | Primary evidence |
|---|---|---|---|
| Catalog reads (k6) | 1,000 RPS constant for 20 s | **20,002 requests, 1,000.1 req/s, 0 errors**, p95 **6.59 ms**, p99 12.56 ms | `k6-catalog-read-summary.json`, `k6-catalog-read-raw.log` |
| Flash sale (k6) | 300 VUs, 50 stock, PSP default 15% failure | 50 reserved / 250 `409 SOLD_OUT`, **0 5xx, 0 429, oversell 0**; 39 CONFIRMED, 11 PAYMENT_FAILED; reserve p95 578.6 ms | `k6-flash-sale-summary.json`, `k6-flash-sale-raw.log` |
| Flash burst (Node) | 300 users, 40 stock, checkout for winners, PSP forced success | 40 accepted + 260 `SOLD_OUT`, 40 orders all CONFIRMED with 1 notification each, oversell 0; reserve 325.7 RPS over 0.921 s | `burst-node-300u-40s.json` |
| Zero-oversell verification | inventory + catalog invariants for all products | 42 checked, 1 skipped (synthetic DLQ fixture), **0 failed, oversell count 0** | `oversell-verify.txt` |
| Contract smoke / E2E | 1 / 76 checks | PASS / **76 passed, 0 failed** | `smoke.txt`, `e2e.txt` |
| Unit tests / typecheck | vitest / tsc | 34 passed / clean | `unit-tests.txt`, `typecheck.txt` |

## Environment & setup

- Host: Linux (Kernel on NVMe), 22 GiB RAM, 23 GiB available at test time. All containers on the same Docker network.
- Services: TypeScript on Node 22 (`tsx`), Fastify, PostgreSQL 16 (5 databases on one instance), Redis 7, Redpanda
  (Kafka API, 12 partitions per event topic), Caddy edge.
- PSP simulator defaults during k6 flash sale: `force_outcome=random`, `failure_rate=0.15`, delay 500–3000 ms.
- Every test seeds state through `POST /api/eval/setup` (stock + N user JWTs); no pre-warmed JIT/cache beyond the
  setup call's catalog sync. The catalog-read test warms the store's version key with its first read.

### Commands used

```bash
# k6 scripts run from repo root with the mounted /scripts directory and results directory:
docker run --rm --network host -e BASE_URL=http://localhost:8080 \
  -v "$PWD/loadtest/k6:/scripts" -v "$PWD/loadtest/k6/results:/scripts/results" \
  grafana/k6:0.54.0 run /scripts/catalog-read.js

docker run --rm --network host -e BASE_URL=http://localhost:8080 -e USERS=300 -e STOCK=50 \
  -v "$PWD/loadtest/k6:/scripts" -v "$PWD/loadtest/k6/results:/scripts/results" \
  grafana/k6:0.54.0 run /scripts/flash-sale.js

pnpm burst -- --users 300 --stock 40
pnpm verify:oversell -- --all
```

(Only one flash-sale run should be active at a time; the catalog-read and flash-sale results above were separate runs.)

## 1. Catalog read benchmark (k6)

Script: [`loadtest/k6/catalog-read.js`](../loadtest/k6/catalog-read.js) — constant-arrival-rate executor,
`RATE=1000`, `DURATION=20s`, 100 pre-allocated VUs (max 400), 20 users cycling cached `GET
/api/stores/:id/products` calls.

| Metric | Value |
|---|---|
| Target / achieved rate | 1,000 / **1,000.1 req/s** |
| Requests | 20,002 (20,001 cached hits; setup call not counted) |
| Errors (`catalog_errors`) | **0** |
| `http_req_failed` | **0%** |
| Latency avg / p50 / p95 / p99 / max | 3.20 / 1.63 / **6.59** / 12.56 / 642.97 ms |
| Thresholds | `catalog_errors count==0` PASS, `p95<100ms` PASS |

Interpretation: cached catalog reads are served from Redis + a small Postgres version lookup; the single 643 ms max
outlier is likely GC/cache miss noise but p99 stayed at 12.6 ms. This confirms the read path can absorb 1k RPS without
touching inventory.

## 2. Flash sale (k6)

Script: [`loadtest/k6/flash-sale.js`](../loadtest/k6/flash-sale.js) — 300 VUs × 1 iteration (`per-vu-iterations`),
each VU browses catalog → reserves 1 unit (unique `Idempotency-Key`) → if accepted, checks out with a unique
`Idempotency-Key` → polls `GET /api/orders/:id` until terminal; `teardown` checks inventory + oversell. Seed: stock 50,
300 users. PSP default random with 15% failure.

| Metric | Value |
|---|---|
| Iterations / HTTP requests | 300 / 906 |
| HTTP failed rate | **0%** (threshold `<1%` PASS) |
| Reserve outcomes | **50 `201` created**, **250 `409 SOLD_OUT`**, 0 `429`, 0 5xx, 0 other 4xx |
| Checkout outcomes | **50 `201` created**, 0 replay, 0 429, 0 5xx, 0 errors |
| Catalog | 300 ok, 0 errors |
| Reserve latency avg / p95 / p99 | 482.1 / **578.6** / 580.1 ms |
| Checkout latency avg / p95 / p99 | 462.7 / **566.9** / 602.9 ms |
| Catalog latency avg / p95 / p99 | 149.2 / **256.5** / 270.5 ms |
| HTTP request duration p95 / p99 | **575.1** / 579.6 ms |
| Order outcomes (settled) | **CONFIRMED 39**, PAYMENT_FAILED 11, CANCELLED 0, REFUNDED 0, UNSETTLED **0** |
| Settlement time (`settle_ms`) avg / p95 / max | 2007.6 / 3233.5 / 3238 ms |
| Final inventory | `on_hand=50 sold=39 available=11 stock_version=101`, **oversell=0** |

All k6 thresholds passed (`reserve_5xx==0`, `checkout_5xx==0`, `catalog_errors==0`, `http_req_failed<0.01`, catalog
p95<1s, reserve p95<1.5s, checkout p95<2s). The 11 `PAYMENT_FAILED` orders match the simulated failure rate; stock for
those was released (`sold 39`, `available 11`).

Note: 50 concurrent checkouts create PSP intents whose latency is 500–3000 ms, yet checkout API p95 stays ~567 ms
because intent creation is the only synchronous PSP call and the container/database absorbs the burst; order
settlement (webhook + confirm + notification) is asynchronous.

## 3. 300-user flash burst (Node tool)

Tool: [`tools/src/burst.ts`](../tools/src/burst.ts) (`pnpm burst -- --users 300 --stock 40`), PSP forced to `success`,
0% failure, 250–350 ms delay, so every winner should settle. Seed stock 40, 300 users.

| Phase | Result |
|---|---|
| Browse | 300 / 300 `200` cached hits (`x-cache: HIT`); avg 432.9 ms, p95 705.3 ms |
| Reserve burst | **0.921 s for 300 requests ⇒ 325.7 req/s**; **40 `201`**, **260 `409 SOLD_OUT`**, 0 errors |
| Reserve latency | avg 661.8 ms, p50 680.8 ms, p95 857.6 ms, p99 868.0 ms, max 873.2 ms |
| Checkout | 40 / 40 `201`, orders=40; avg 283.4 ms, p95 340.0 ms |
| Settlement | **40 / 40 CONFIRMED**, 0 unsettled, 40 orders with exactly one notification each |
| Inventory after reserve | `on_hand=40 reserved=40 sold=0 available=0`, oversell 0 |
| Inventory final | `on_hand=40 reserved=0 sold=40 available=0 stock_version=81`, **oversell 0** |
| Checks | `zero_oversell=true`, `accepted_equals_stock=true`, `zero_5xx_reserve=true`, `no_unsettled_orders=true`, `notifications_complete=true` |

Interpretation: 300 simultaneous reserves serialize on one Postgres stock row; 40 win, 260 get `409`, no 5xx and no
oversell. Throughput (~326 req/s) is bounded by the row lock + response time; `429` shedding was not triggered
because 300 users with 50-token per-user buckets only sent one request each and the global bucket (5,000) was far from
exhausted. To exercise `429`/waiting-room, use repeated requests per user or a gated product (`demo:flash-1`).

## 4. Zero-oversell verification

`pnpm verify:oversell -- --all` cross-checks every product in the catalog snapshot against inventory `GET
/api/eval/state` and waits up to 4 s for projection convergence:

- counters non-negative, `reserved + sold <= on_hand`, `available == on_hand - reserved - sold`,
- reservation aggregates (`RESERVED` qty == `reserved`, `CONFIRMED` qty == `sold`),
- catalog `stock == inventory available` and `stock_version` equal.

Result at last run: **42 products checked, 1 skipped (catalog-only synthetic DLQ replay fixture
`dlq-good-*` — no inventory row by design), 0 failed, oversell count 0.** The skipped item is explicitly reported by
the tool; single-product checks on k6 flash-sale product passed with oversell 0.

## 5. Supporting functional evidence

- `pnpm smoke` → order confirmed, catalog synced, notification delivered once.
- `pnpm e2e` → **76 passed, 0 failed** covering contract, concurrency invariants, idempotency conflicts, reservation
  expiry, payment failure/timeout, late-payment refunds, webhook signature/tolerance/dedupe, waiting room, nearest
  store, restock, notifications, catalog cache isolation and oversell checks.
- `pnpm chaos` → 19/19 recovery checks (catalog/notification/checkout outages).
- `pnpm dlq:demo` → 6/6 DLQ + replay checks.
- `pnpm replay:catalog` → 530 events replayed, projection identical to pre-replay snapshot.
- `pnpm incident:demo` → 14/14 checks; MCP diagnosis root cause `webhook_invalid_signature` (high confidence).

## Limitations & next measurements

- The k6 benchmarks are single-host, single-Postgres local runs; network latency to a remote client is not represented.
  The public Worker supports the full contract but runs on Workers Free (100k requests/day, 10 ms CPU/req) and a single
  Durable Object, so the 1,000-RPS k6 benchmark is not applicable there without sharding/paid capacity.
- Worker burst used 100 users / 10 stock (10 winners) to stay well within free daily limits; a 300-user burst was run
  against the local Compose reference (40 stock) with the same zero-oversell invariants. `429` and waiting-room paths
  were exercised functionally in e2e for both implementations rather than in k6.
- Worker browse latency (~1 s avg) reflects the test host's network path to Cloudflare and DO cold/warm behavior; no
  CDN/caching layer sits in front of the Worker for authenticated API calls.
- For a production scale-out, re-run k6 against a multi-DO/sharded deployment and track Cloudflare analytics + Grafana
  Cloud panels over a longer soak.
