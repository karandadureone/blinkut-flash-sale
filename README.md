# Blinkut Flash Sale

A flash-sale backend that never oversells: atomic inventory reservations, an idempotent checkout saga with a
payment simulator (`mock-psp`), an event-driven catalog read model with versioned caching, notifications,
full observability, and an AI ops MCP server that answers questions like *"why did checkout errors spike at 20:03?"*.

**Live deployment:** **https://blinkut-flash-sale.karandadureone.workers.dev** — a Cloudflare Worker (Free plan,
no credit card) backed by a SQLite Durable Object, with the same HTTP/event/webhook contract as the reference stack.
Telemetry is pushed to Grafana Cloud for the RED/saga dashboard and email alerts; the MCP endpoint is live at
`/mcp`.

- **Production (live):** TypeScript Cloudflare Worker + one SQLite-backed Durable Object (`workers/`), embedded
  mock PSP and MCP, Durable Object alarms for reservation expiry, payment timeouts, outbox/PSP delivery and telemetry;
  Grafana Cloud (OTLP metrics + Loki logs, 12 alert rules, email contact point).
- **Reference stack (local, verified):** TypeScript (Node 22, Fastify, Zod), PostgreSQL 16 (one database per service),
  Redis 7, Redpanda (Kafka API), Prometheus, Alertmanager, Loki, Promtail, Grafana, Caddy, Docker Compose.
- **Services:** `catalog`, `inventory`, `checkout`, `notification`, `mock-psp`, `ops-mcp` (plus `tools` CLIs); in the
  Worker these are modules inside the Durable Object with the same API contract.
- **Contracts:** [`contracts/openapi.yaml`](contracts/openapi.yaml), [`contracts/events/`](contracts/events),
  [`docs/events.md`](docs/events.md).

> **Deployment status:** LIVE at **https://blinkut-flash-sale.karandadureone.workers.dev** since 27 Dec 2026 on
> Cloudflare Workers Free (limits reset daily, no credit card) and Grafana Cloud Free (email alerts verified to
> `karandaduretwo@gmail.com`; no card added). Stable HTTPS URL through 31 Jan 2027. See
> [`docs/deploy.md`](docs/deploy.md), *Live deployment* below, and *Status* at the end.

---

## Architecture

The diagram below is the **reference Docker Compose implementation** (used locally and to verify PostgreSQL/Redis/Kafka
semantics). The **live Cloudflare Worker** keeps the same public/internal API, event envelope, webhook signature
contract, saga state machine and observability — but collapses the services into one Worker module set over a single
SQLite Durable Object:

```mermaid
flowchart LR
    Client[Client] -->|HTTPS| Worker[Cloudflare Worker<br/>router + auth + correlation IDs]
    Worker -->|single-writer RPC| DO[(BlinkutStore<br/>SQLite Durable Object)]
    DO -->|inventory / orders / notifications / psp<br/>outbox / dlq / cache / rate limits / breakers| SQL[(SQLite tables)]
    DO -->|alarm: expiry, timeout,<br/>webhook delivery, outbox, telemetry| DO
    DO -->|OTLP metrics + Loki JSON logs<br/>every 60s| GC[Grafana Cloud<br/>Prometheus + Loki + alerts]
    GC -->|email alert| Mail[karandaduretwo@gmail.com]
    Worker -.->|POST /mcp| MCP[embedded AI ops MCP<br/>diagnose / logs / metrics / trace / health]
    DO -.->|mock PSP signed webhook<br/>internal fetch| Worker
```

```mermaid
flowchart LR
    C[Client] -->|HTTP :8080| Caddy

    subgraph Edge
        Caddy -->|/api/stores/*| Catalog[catalog :3002]
        Caddy -->|/api/cart/*<br/>/api/eval/*<br/>/api/waiting-room/*| Inventory[inventory :3001]
        Caddy -->|/api/checkout*<br/>/api/payments/*<br/>/api/orders/*| Checkout[checkout :3003]
        Caddy -->|/api/notifications*| Notification[notification :3004]
        Caddy -->|/grafana/*| Grafana[Grafana :3000]
    end

    Inventory -->|atomic SQL + outbox| PG[(PostgreSQL 16<br/>per-service DBs)]
    Catalog -->|read model| PG
    Checkout -->|order saga + outbox| PG
    Notification -->|dedupe + inbox| PG
    PSP[mock-psp :3006] -->|intents / refunds| PG

    Inventory -->|outbox relay| Kafka[(Redpanda / Kafka)]
    Checkout -->|outbox relay| Kafka
    Kafka -->|inventory.events<br/>key store:product| Catalog
    Kafka -->|order.events<br/>key store:product| Notification
    Kafka -.->|after retries| DLQ[(dead-letter topics)]

    Catalog --> Redis[(Redis 7)]
    Inventory --> Redis
    Checkout --> Redis

    Checkout -->|claim / confirm / release| Inventory
    Checkout -->|create intent / cancel / refund| PSP
    PSP -->|signed webhook<br/>X-Signature HMAC-SHA256| Checkout

    Catalog & Inventory & Checkout & Notification & PSP -->|/metrics| Prometheus[Prometheus]
    Catalog & Inventory & Checkout & Notification & PSP -->|JSON logs via Docker| Promtail --> Loki[Loki]
    Prometheus --> Grafana
    Prometheus -->|rules| Alertmanager[Alertmanager<br/>email alerts]
    Loki --> Grafana
    Prometheus --> Ops[ops-mcp :3010<br/>MCP + CLI]
    Loki --> Ops
    Ops -->|order traces / health| Services[Internal APIs]
```

**Key design points** (details in [`docs/architecture.md`](docs/architecture.md)):

- **Inventory is the single source of truth** for stock. `available = on_hand - reserved - sold >= 0` is enforced by
  a `CHECK` constraint and a single conditional `UPDATE ... WHERE on_hand - reserved - sold >= $qty` statement, so
  concurrent requests can never oversell. Reservations expire after a TTL (30s default) via a 1s sweeper.
- **Catalog is an independent CQRS read model.** It consumes `inventory.events` (keyed `store_id:product_id` for
  per-product ordering), guards against stale events with a monotonic `stock_version` + inbox table, and serves
  `GET /api/stores/:storeId/products` from Postgres + a version-keyed Redis cache. Browsing keeps working while
  inventory or checkout is having an incident.
- **Checkout is a saga** with per-order advisory locks and idempotency keys: `CREATED → PAYMENT_PENDING →
  CONFIRMED | PAYMENT_FAILED | CANCELLED | REFUND_PENDING → REFUNDED`. Compensation releases reservations on
  failure/timeout; payments that succeed after cancellation are refunded, never confirmed.
- **Transactional outbox** in inventory and checkout; at-least-once delivery, idempotent consumers, DLQ after retries,
  and an operator replay CLI.
- **Spike protection:** per-user + global Redis token buckets, bounded bulkheads with `Retry-After` shedding, a
  Redis sorted-set waiting room for flagged flash products, per-dependency circuit breakers in checkout, and a
  version-keyed catalog cache.
- **Observability:** structured pino JSON logs with `correlation_id` propagated across HTTP/Kafka/webhooks, RED metrics
  for every service (`http_requests_total`, `http_request_duration_seconds`, `http_errors_total`) plus domain metrics
  (reservations, transitions, webhooks, saga errors, outbox lag, DLQ, cache hits, waiting room, circuit breakers),
  Prometheus, Alertmanager (email alerts), Loki, and a provisioned 25-panel Grafana dashboard.
- **AI ops:** a real MCP server (`@modelcontextprotocol/sdk`) with `diagnose_checkout_spike`, `search_logs`,
  `query_metrics`, `get_order_trace`, `service_health` — over stdio or stateless Streamable HTTP. See
  [`docs/ai-ops.md`](docs/ai-ops.md).

---

## Repository layout

```
apps/
  catalog/        CQRS read model, versioned Redis cache, restock suggestions, replay endpoints
  inventory/      stock ledger, reservations + TTL sweeper, waiting room, rate limits, nearest-store opt-in
  checkout/       idempotent order saga, webhook verification/settlement, refunds, timeouts, order views
  notification/   order.events consumer → in-app notifications
  mock-psp/       payment intent simulator with signed webhook delivery, retries, cancel/refund, test hooks
  ops-mcp/        MCP server (stdio + Streamable HTTP) and `ops:diagnose` CLI
workers/          LIVE Cloudflare Worker implementation: router, Durable Object engine, catalog/inventory/
                  checkout/notification/psp, outbox/DLQ, MCP ops, Grafana Cloud OTLP+Loki telemetry, wrangler.toml
packages/shared/  http, auth, webhook signatures, event envelope, kafka consumer wrapper, outbox relay,
                  redis limiter, bulkhead, circuit breaker, metrics, logging, db migrations
tools/src/        smoke, e2e, burst, verify-oversell, dlq, dlq-demo, replay-catalog, chaos, incident-demo,
                  restock, nearest-store, seed-demo, init-topics, worker-replay, worker-dlq, worker-mcp-incident
contracts/        OpenAPI 3.1 spec + JSON Schemas for every event, DLQ record and the payment webhook
deploy/           Dockerfile, docker-compose.yml (+ prod override), Caddy, Postgres init, observability configs,
                  Grafana dashboard, Grafana Cloud dashboard + alert-rules JSON, systemd unit, backup/restore
                  scripts, production env example
loadtest/         k6 scripts (flash-sale, catalog-read, smoke) and results
docs/             architecture, events, ai-ops, runbook, deploy, load-test-results, evidence/
tests/            unit tests (vitest)
```

---

## Live deployment (Cloudflare Workers Free)

| Endpoint | URL |
|---|---|
| Public API | **https://blinkut-flash-sale.karandadureone.workers.dev** (`/healthz`, `/readyz`, `/api/*`, `/metrics`) |
| MCP (Streamable HTTP) | **https://blinkut-flash-sale.karandadureone.workers.dev/mcp** |
| Grafana Cloud dashboard | **https://calmcrab1962.grafana.net/d/blinkut-overview** |
| Internal API | same origin `/internal/*` with `X-Internal-Token` (not routed by any proxy filter) |

- `workers/src/index.ts` is the Worker entry; every request is dispatched to one SQLite-backed Durable Object
  (`BlinkutStore`, binding `STORE`) that owns inventory/orders/notifications/payments, idempotency, catalog cache,
  rate limits, circuit breakers, logs, metrics, outbox, DLQ and the embedded mock PSP. Outbox projections and PSP
  webhook deliveries run inline/through the outbox; Durable Object alarms wake for reservation expiry, payment
  timeout, webhook retries, outbox work and the 60-second telemetry push.
- **Deploy** (Wrangler requires Node >= 22.19; tested with Node 23.11.0):
  ```bash
  cd workers
  npx wrangler deploy
  npx wrangler secret put GRAFANA_INGEST_TOKEN   # Grafana Cloud OTLP/Loki token; stored as a Worker secret
  ```
  Vars (eval mode, webhook secret, limits, Grafana endpoints, 60s telemetry interval) live in
  [`workers/wrangler.toml`](workers/wrangler.toml).
- **Verify the public deployment:**
  ```bash
  export PUBLIC_BASE_URL=https://blinkut-flash-sale.karandadureone.workers.dev
  export OPS_MCP_URL=$PUBLIC_BASE_URL MOCK_PSP_URL=$PUBLIC_BASE_URL
  pnpm smoke && pnpm e2e
  pnpm worker:replay && pnpm worker:dlq && pnpm worker:mcp
  ```
- **Telemetry & alerting:** the Durable Object pushes cumulative OTLP metrics + Loki JSON logs to Grafana Cloud every
  60s (and on demand via `POST /internal/telemetry/flush` with `X-Internal-Token`). The Grafana Cloud stack
  `https://calmcrab1962.grafana.net` (org `calmcrab1962`, Prometheus `grafanacloud-prom`, Loki `grafanacloud-logs`)
  hosts dashboard `blinkut-overview` (31 panels), 12 alert rules
  ([`deploy/observability/grafana/cloud-alert-rules.json`](deploy/observability/grafana/cloud-alert-rules.json)) and
  the `blinkut-email` contact point → `karandaduretwo@gmail.com`. Alert evaluation + email delivery was verified
  end-to-end: [`docs/evidence/grafana-alerting-test.txt`](docs/evidence/grafana-alerting-test.txt).
- **Plan / limits through 31 Jan 2027:** Cloudflare Workers Free + SQLite Durable Objects Free (100k Worker
  requests/day, 10ms CPU/request, 128MB; DO 100k requests/day, 13,000 GB-s/day, 5GB storage; limits reset daily; no
  card). Grafana Cloud Free has no card; the 14-day unlimited trial ends 10 Jan 2027 and falls back to Cloud Free caps
  with 14-day retention ([`docs/evidence/grafana-cloud-free-plan.txt`](docs/evidence/grafana-cloud-free-plan.txt)).
  Full details: [`docs/deploy.md`](docs/deploy.md).

---

## Quickstart (local, Docker Compose reference)

**Prerequisites:** Docker Engine + Compose v2.24+ (for `!override`; tested on v5.8.1), Node.js 22, pnpm 9.15.1
(`corepack enable && corepack prepare pnpm@9.15.1 --activate`). Everything else runs in containers.

```bash
pnpm install                      # workspace dependencies (only needed for host-side tests/tools)
pnpm test                         # 34 unit tests (webhook HMAC, JWT/admission, circuit breaker, ops-mcp time parsing)
pnpm compose:up                   # builds the shared image and starts 15 containers (topic-init creates Kafka topics)
pnpm smoke                        # contract smoke: eval setup → catalog → reserve → checkout → webhook → CONFIRMED
pnpm e2e                          # full 76-check integration suite (~2 min; see docs/load-test-results.md)
```

| Endpoint | URL |
|---|---|
| Public API (Caddy) | `http://localhost:8080` (`/healthz`, `/api/*`) |
| Grafana dashboard | `http://localhost:8080/grafana/` — `admin` / `blinkut-admin` (dev defaults) |
| Prometheus / Alertmanager / Loki | `http://localhost:59090` / `http://localhost:59093` / `http://localhost:53100` (loopback) |
| MCP (Streamable HTTP) | `http://localhost:53010/mcp` (loopback) |
| Postgres / Redis / Redpanda | `localhost:55432` (`blinkut`/`blinkut`) / `localhost:56379` / `localhost:59092` (loopback) |
| Internal service ports | catalog 53002, inventory 53001, checkout 53003, notification 53004, mock-psp 53006 |

Internal APIs (`/internal/*`) are only bound to `127.0.0.1` and additionally require `X-Internal-Token`; Caddy never
routes them.

Stop the stack with `pnpm compose:down` (add `-v` to also delete volumes).

### Scripts

| Command | What it does |
|---|---|
| `pnpm typecheck` / `pnpm test` | TypeScript check / vitest unit tests |
| `pnpm compose:up` / `compose:down` / `compose:logs` | Local stack lifecycle |
| `pnpm smoke` / `pnpm e2e` | Contract smoke / full integration suite (76 checks) |
| `pnpm burst -- --users 300 --stock 40` | Host-side concurrent flash-sale burst with evidence JSON + zero-oversell assertions |
| `pnpm verify:oversell -- --all` | Cross-checks inventory invariants and catalog projection for every product |
| `pnpm chaos` | Stops catalog/notification/checkout mid-flow, restarts them, verifies convergence and no duplicates |
| `pnpm dlq:demo` / `pnpm dlq` / `pnpm dlq -- --replay <index\|all>` | DLQ demo, list, and replay |
| `pnpm replay:catalog` | Rebuilds the catalog projection from `inventory.events` and verifies it matches |
| `pnpm worker:replay` | Public Worker equivalent: exports DO outbox, resets + replays the catalog projection, verifies byte-identical snapshot |
| `pnpm worker:dlq` | Public Worker DLQ + replay demo: poison event → DLQ → 422, valid DLQ record replayed, idempotent re-replay |
| `pnpm worker:mcp` | Public Worker MCP incident demo: invalid-signature burst → `diagnose_checkout_spike` + companion tools |
| `pnpm incident:demo` | Induces a real PSP↔checkout secret mismatch, asks the MCP server why checkout errors spiked, remediates |
| `pnpm verify:alerts` | End-to-end Alertmanager → email verification against a local mock SMTP server (no real mail sent; needs host port 9093 free) |
| `pnpm ops:diagnose -- --at "20:03"` | CLI version of the AI ops diagnosis (IST by default, override `DISPLAY_TIMEZONE`) |
| `pnpm ops:mcp` | MCP server over stdio |
| `pnpm restock -- --store <id> --token <jwt>` / `pnpm nearest` | Restock suggestions CLI / nearest-store demo |

---

## API walkthrough (curl)

All client endpoints need `Authorization: Bearer <JWT>`. In eval mode, `POST /api/eval/setup` mints user tokens.
Set `BASE=https://blinkut-flash-sale.karandadureone.workers.dev` for the live deployment, or `http://localhost:8080`
for the local reference stack (the contract is identical).

```bash
BASE=http://localhost:8080

# 1) Eval setup: seed 2 units of store "demo" product "flash-1" and mint 2 user tokens
SETUP=$(curl -sS -X POST $BASE/api/eval/setup -H 'content-type: application/json' \
  -d '{"store_id":"demo","product_id":"flash-1","stock":2,"users":2,"name":"Blinkut Flash Phone","price_cents":49900}')
TOKEN=$(echo "$SETUP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["users"][0]["token"])')

# 2) Browse the catalog read model (versioned Redis cache; x-cache: HIT/MISS)
curl -sS $BASE/api/stores/demo/products -H "authorization: Bearer $TOKEN"

# 3) Reserve one unit (atomic; 409 SOLD_OUT if none left)
RES=$(curl -sS -X POST $BASE/api/cart/reserve -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -H "Idempotency-Key: demo-res-1" \
  -d '{"store_id":"demo","product_id":"flash-1","qty":1}')
RID=$(echo "$RES" | python3 -c 'import json,sys; print(json.load(sys.stdin)["reservation_id"])')

# 4) Checkout — Idempotency-Key is required (201 first call, 200 replay, 409 IDEMPOTENCY_CONFLICT on body mismatch)
ORDER=$(curl -sS -X POST $BASE/api/checkout -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -H 'Idempotency-Key: demo-order-1' \
  -d "{\"reservation_id\":\"$RID\"}")
OID=$(echo "$ORDER" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')

# 5) mock-psp posts a signed webhook back to /api/payments/webhook; poll the order until terminal
for i in $(seq 1 30); do
  curl -sS $BASE/api/orders/$OID -H "authorization: Bearer $TOKEN" | python3 -c 'import json,sys; o=json.load(sys.stdin); print(o["status"])'
  sleep 1
done

# 6) Notifications and restock suggestions
curl -sS $BASE/api/notifications -H "authorization: Bearer $TOKEN"
curl -sS "$BASE/api/stores/demo/restock-suggestions?window_hours=24&lead_time_days=3&target_days=7" -H "authorization: Bearer $TOKEN"
```

> Note: `demo:flash-1` is listed in `WAITING_ROOM_PRODUCTS` by default, so reserving it requires
> `POST /api/waiting-room/enter` + `X-Admission-Token` unless you change `WAITING_ROOM_PRODUCTS` (eval-created
> products in other stores are never gated). Use any non-flagged `store_id`/`product_id` from `/api/eval/setup`
> for a plain reserve.

**Webhook contract** (`POST /api/payments/webhook`):

```
X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
```

- Secret: `PAYMENT_WEBHOOK_SECRET` (contract value `whsec_aiopen_r2_test`), tolerance 300s, multiple `v1=` values
  accepted, verification uses the exact raw bytes and constant-time comparison.
- Responses: `200` accepted / duplicate / ignored type, `400 PAYMENT_AMOUNT_MISMATCH` or malformed JSON,
  `401 UNAUTHORIZED`, `409 UNKNOWN_PAYMENT`, `503` transient dependency failure (PSP retries).

Full API reference: [`contracts/openapi.yaml`](contracts/openapi.yaml).

---

## Test hooks (eval mode)

Enabled when `EVAL_MODE=true` (the Compose default; set `false` to disable and return `404`).

| Hook | Purpose |
|---|---|
| `POST /api/eval/setup` `{store_id, product_id, stock, users, name?, price_cents?, currency?}` | Resets stock under a new epoch, emits `inventory.product.seeded.v1`, mints `users` JWTs, waits up to 5s for the catalog projection. Returns `{users:[{id, token}], store_id, product_id, stock, stock_version, catalog_synced}`. |
| `GET /api/eval/state?store_id=&product_id=` | Inventory counters (`on_hand`, `reserved`, `sold`, `available`, `stock_version`, `epoch`) and reservation aggregates. |
| `POST /api/waiting-room/enter` `{store_id, product_id}` | Waiting-room admission for flagged products (`WAITING_ROOM_PRODUCTS`); returns `admission_token` + `expires_at` when admitted, otherwise `position` + `retry_after_seconds`. |
| `GET/POST /internal/test/config` on mock-psp (loopback, `X-Internal-Token`) | Live-test controls: `force_outcome` (`random\|success\|failure`), `failure_rate`, `min_delay_ms`, `max_delay_ms`. |

The mock PSP also exercises failure modes on its own: with the defaults (`failure_rate=0.15`, delay 500–3000ms)
about 15% of payments fail, failed orders release stock, and late successes after cancel/fail are refunded.

### Bonus: opt-in nearest-store fulfilment

`POST /api/cart/reserve` accepts `allow_nearest_store: true`. If the requested store is sold out, another store
holding the same `product_id` with enough available stock is reserved instead; the response then includes
`requested_store_id`, `fulfilled_by_store_id` and `fulfilled_from_other_store: true` and `store_id` is the fulfilling
store (also used by the resulting order). Without opt-in the behaviour is unchanged (`409 SOLD_OUT`).

### Bonus: restock suggestions

`GET /api/stores/:storeId/restock-suggestions?window_hours=24&lead_time_days=3&target_days=7` derives velocity from
confirmed-sales events (`sales_ledger` populated by `inventory.stock.confirmed.v1`):

```
velocity_units_per_day = units_sold_in_window / (window_hours / 24)
reorder_point          = velocity_units_per_day * lead_time_days
target_level           = velocity_units_per_day * target_days
suggested_reorder_qty  = max(0, ceil(target_level - current_stock))
needs_restock          = current_stock < reorder_point (or stockout with sales)
reason                 = stockout_risk_before_lead_time | below_target_level | sufficient_stock
```

---

## Configuration

**Cloudflare Worker:** vars live in [`workers/wrangler.toml`](workers/wrangler.toml) (`EVAL_MODE`, `JWT_SECRET`,
`ADMISSION_SECRET`, `INTERNAL_TOKEN`, `PAYMENT_WEBHOOK_SECRET`, `MOCK_PSP_WEBHOOK_SECRET`, limits, PSP simulation,
`GRAFANA_TELEMETRY_*`, `GRAFANA_TELEMETRY_INTERVAL_SECONDS=60`); secrets (`GRAFANA_INGEST_TOKEN`) are set with
`wrangler secret put` and never committed.

**Reference Compose stack:** all services run from one shared image (`deploy/Dockerfile`) and are configured through
environment variables (see `deploy/docker-compose.yml`). The most important ones:

| Variable | Default (local) | Notes |
|---|---|---|
| `JWT_SECRET` | `dev-jwt-secret-change-me` | HS256 user token secret (audience `blinkut-user`) |
| `INTERNAL_TOKEN` | `dev-internal-token-change-me` | `X-Internal-Token` for `/internal/*` calls |
| `ADMISSION_SECRET` | `dev-admission-secret-change-me` | Waiting-room admission JWT secret |
| `PAYMENT_WEBHOOK_SECRET` / `MOCK_PSP_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | Must match between checkout and PSP (contract value on deployment) |
| `EVAL_MODE` | `true` | Enables eval hooks |
| `RESERVATION_TTL_SECONDS` | `30` | Reservation hold before expiry/release |
| `PAYMENT_TIMEOUT_MS` / `ORDER_SWEEP_INTERVAL_MS` | `20000` / `1000` | Saga payment timeout and sweeper cadence |
| `WAITING_ROOM_PRODUCTS` | `demo:flash-1` | Comma-separated `store:product` pairs gated by the waiting room |
| `RESERVE_*` / `INVENTORY_BULKHEAD_*` | 50 cap, 10/s user refill; 5000 cap, 3000/s global; bulkhead 32 concurrent / 2000 queued | Inventory spike protection |
| `CHECKOUT_*` | 50 cap, 10/s user; 5000 cap, 3000/s global; bulkhead 128 / 2000 | Checkout spike protection |
| `DEPENDENCY_CIRCUIT_FAILURE_THRESHOLD` / `DEPENDENCY_CIRCUIT_OPEN_MS` | `5` / `5000` | Checkout circuit breakers for inventory and mock-psp |
| `CATALOG_CACHE_TTL_SECONDS` / `CATALOG_CACHE_ENABLED` | `30` / `true` | Version-keyed catalog cache (immutable keys; TTL is only a Redis memory bound) |
| `MOCK_PSP_FORCE_OUTCOME` / `MOCK_PSP_FAILURE_RATE` / `MOCK_PSP_MIN_DELAY_MS` / `MOCK_PSP_MAX_DELAY_MS` | `random` / `0.15` / `500` / `3000` | PSP simulation |
| `DISPLAY_TIMEZONE` | `Asia/Kolkata` | Timezone used by `ops-mcp` for `HH:MM` inputs (`PROMETHEUS_URL`, `LOKI_URL`, `*_BASE_URL` configure clients) |
| `ALERT_EMAIL_TO` / `ALERT_EMAIL_FROM` / `ALERT_SMTP_USERNAME` | `karandaduretwo@gmail.com` | Alert recipient, sender and Gmail SMTP username (`ALERT_SMTP_SMARTHOST` defaults to `smtp.gmail.com:587`) |
| `ALERT_SMTP_PASSWORD` | _(empty)_ | Gmail **App Password** for the sender account; empty disables delivery (alerts route to a blackhole receiver and remain visible in Prometheus/Alertmanager) |

Production values and secrets are listed in [`deploy/.env.production.example`](deploy/.env.production.example).
See [`docs/runbook.md`](docs/runbook.md) for reset/replay/rollback procedures.

---

## Observability & AI ops

### Live Cloudflare Worker + Grafana Cloud

- **Logs:** the Durable Object logs structured JSON (`timestamp`, `service`, `level`, `msg`, `correlation_id`,
  route/order/event fields) into SQLite and pushes them incrementally to Grafana Cloud Loki
  (`{job="blinkut-worker"}`) every 60s; the alarm-driven push was verified with a probe correlation ID.
- **Metrics:** `GET /metrics` on the public Worker exposes Prometheus text (RED metrics from the persistent latency
  histogram + domain counters/gauges: reservations, transitions, webhook results, outbox backlog/lag, DLQ, cache hits,
  waiting room, rate limits, circuit breakers). The same series are pushed via OTLP to Grafana Cloud Prometheus.
- **Dashboard:** Grafana Cloud `blinkut-overview` (“Blinkut Flash Sale — Cloud Worker RED, Saga & Ops”, 31 panels),
  [`deploy/observability/grafana/dashboards/blinkut-cloud.json`](deploy/observability/grafana/dashboards/blinkut-cloud.json),
  URL `https://calmcrab1962.grafana.net/d/blinkut-overview`.
- **Alerts:** 12 Grafana Cloud alert rules (`BlinkutCheckoutErrorRateHigh`, `BlinkutCheckout5xx`,
  `BlinkutInventory5xx`, `BlinkutWebhookInvalidSignature`, `BlinkutWebhookDependencyErrors`,
  `BlinkutPspWebhookRetries`, `BlinkutRateLimitShedding`, `BlinkutReserveP95High`, `BlinkutOutboxBacklog`,
  `BlinkutOutboxLag`, `BlinkutDlqGrowth`, `BlinkutTelemetryMissing`) in
  [`deploy/observability/grafana/cloud-alert-rules.json`](deploy/observability/grafana/cloud-alert-rules.json), routed
  through notification policy → `blinkut-email` → `karandaduretwo@gmail.com`. Email delivery was verified with a real
  firing test rule ([`docs/evidence/grafana-alerting-test.txt`](docs/evidence/grafana-alerting-test.txt)).
- **AI ops MCP:** live at `POST https://blinkut-flash-sale.karandadureone.workers.dev/mcp` (same five tools:
  `diagnose_checkout_spike`, `search_logs`, `query_metrics`, `get_order_trace`, `service_health`), backed by the
  Durable Object's own logs/metrics/order data. See [`docs/ai-ops.md`](docs/ai-ops.md) and the public induced-incident
  evidence [`docs/evidence/worker-mcp-diagnosis.txt`](docs/evidence/worker-mcp-diagnosis.txt).

### Local reference stack (Compose)

- **Logs:** every service logs JSON (pino) with `service`, `level`, `time`, `correlation_id`; `X-Correlation-Id` is
  honoured at the edge, forwarded to downstream HTTP calls, and stored as the Kafka event `correlation_id` so it is
  restored in consumer logs. Promtail ships container logs to Loki with extracted labels.
- **Metrics:** `/metrics` on every service (RED metrics + domain counters/gauges listed in
  `packages/shared/src/metrics.ts`).
- **Dashboard:** `deploy/observability/grafana/dashboards/blinkut.json` is auto-provisioned with Prometheus and Loki
  data sources. Screenshot: [`docs/evidence/grafana.png`](docs/evidence/grafana.png).
- **Alerts:** 13 Prometheus rules in `deploy/observability/alert-rules.yml` (service down, checkout error rate/5xx,
  webhook signature failures, circuit breaker open, reserve p95, load shedding, outbox backlog/lag, DLQ growth) feed
  Alertmanager, which emails `karandaduretwo@gmail.com` via Gmail SMTP. Delivery is enabled when
  `ALERT_SMTP_PASSWORD` holds a Gmail App Password; without it, rules still evaluate and fire in
  Prometheus/Alertmanager but mail is routed to a blackhole. Transport is verified end-to-end with `pnpm verify:alerts`
  ([`docs/evidence/alerting-email-test.txt`](docs/evidence/alerting-email-test.txt)); a live bad-signature alert was
  also observed traversing Prometheus rule → Alertmanager
  ([`docs/evidence/alerting-live-rule.txt`](docs/evidence/alerting-live-rule.txt)).
- **AI ops MCP:** see [`docs/ai-ops.md`](docs/ai-ops.md). Example from a real induced incident
  ([`docs/evidence/ai-ops-diagnosis.txt`](docs/evidence/ai-ops-diagnosis.txt)):

```
$ pnpm ops:diagnose -- --at "02:55"
Question: why did checkout errors spike at 02:55?
Summary: Checkout errors spiked around 2026-12-27 02:55:00 Asia/Kolkata: top cause "Payment webhooks rejected:
invalid signature/timestamp" (webhook_invalid_signature) — during avg 2.2145, peak 2.2145 vs before avg 0.
Checkout error rate 0.00% → 91.72% (peak 91.72%), p95 0.105s → 0.005s.
ROOT CAUSE: Payment webhooks rejected: invalid signature/timestamp [webhook_invalid_signature] (confidence: high)
...
  - Compare PAYMENT_WEBHOOK_SECRET on checkout and mock-psp (or the external PSP); rotate/align them and redeploy.
```

---

## Evidence summary

Everything is reproducible; raw outputs are in [`docs/evidence/`](docs/evidence) and summarized in
[`docs/load-test-results.md`](docs/load-test-results.md).

### Live Cloudflare Worker + Grafana Cloud (public URL)

| Check | Result | Evidence |
|---|---|---|
| Worker smoke | PASS — order CONFIRMED, catalog synced, notification delivered once | [`docs/evidence/worker-smoke.txt`](docs/evidence/worker-smoke.txt) |
| Worker E2E (same 76-check suite) | 76 passed, 0 failed | [`docs/evidence/worker-e2e.txt`](docs/evidence/worker-e2e.txt) |
| Worker concurrent burst (100 users / 10 stock) | 10 accepted + 90 `409 SOLD_OUT`, 10/10 checkout `201`, 9 CONFIRMED / 1 PAYMENT_FAILED, 0 unsettled, 9 notifications, oversell 0 | [`docs/evidence/worker-burst.txt`](docs/evidence/worker-burst.txt), [`docs/evidence/worker-burst.json`](docs/evidence/worker-burst.json) |
| Worker zero-oversell verification | 18 products checked, 0 failed, oversell 0 | [`docs/evidence/worker-oversell-verify.txt`](docs/evidence/worker-oversell-verify.txt) |
| Worker nearest-store fulfilment | 5/5 PASS | [`docs/evidence/worker-nearest-store.txt`](docs/evidence/worker-nearest-store.txt) |
| Worker catalog replay | 78 events replayed after reset, snapshot byte-identical | [`docs/evidence/worker-replay.txt`](docs/evidence/worker-replay.txt) |
| Worker DLQ + replay | 11/11 PASS — poison → DLQ, 422 on poison replay, valid record replayed, idempotent re-replay, records retained | [`docs/evidence/worker-dlq.txt`](docs/evidence/worker-dlq.txt) |
| Worker public MCP incident diagnosis | `webhook_invalid_signature` root cause (high confidence) + all 5 tools | [`docs/evidence/worker-mcp-diagnosis.txt`](docs/evidence/worker-mcp-diagnosis.txt), [`docs/evidence/worker-mcp-diagnosis.json`](docs/evidence/worker-mcp-diagnosis.json) |
| Grafana Cloud telemetry | dashboard `blinkut-overview` (31 panels), 12 alert rules, 40 `http_requests_total` series in Prometheus, logs in Loki, alarm-driven auto-push verified by correlation ID | [`docs/evidence/worker-grafana-telemetry.txt`](docs/evidence/worker-grafana-telemetry.txt) |
| Grafana Cloud alerting | 12 rules provisioned; test rule fired and email delivered to `karandaduretwo@gmail.com` | [`docs/evidence/grafana-alerting-test.txt`](docs/evidence/grafana-alerting-test.txt) |
| Grafana Cloud plan | Cloud Free, no card; trial ends 10 Jan 2027 → Free tier | [`docs/evidence/grafana-cloud-free-plan.txt`](docs/evidence/grafana-cloud-free-plan.txt) |

### Local reference stack (Docker Compose)

| Check | Result | Evidence |
|---|---|---|
| Unit tests (`pnpm test`) | 34 passed | [`docs/evidence/unit-tests.txt`](docs/evidence/unit-tests.txt) |
| Typecheck (`pnpm typecheck`) | clean | [`docs/evidence/typecheck.txt`](docs/evidence/typecheck.txt) |
| Smoke (`pnpm smoke`) | PASS | [`docs/evidence/smoke.txt`](docs/evidence/smoke.txt) |
| E2E (`pnpm e2e`) | 76 passed, 0 failed | [`docs/evidence/e2e.txt`](docs/evidence/e2e.txt) |
| k6 catalog read | 1,000.1 req/s, p95 6.6 ms, 0 errors (20,002 requests) | [`docs/evidence/k6-catalog-read-summary.json`](docs/evidence/k6-catalog-read-summary.json) |
| k6 flash sale (300 users / 50 stock) | 50 accepted, 250 `409 SOLD_OUT`, 0 5xx, 0 oversell; 39 CONFIRMED / 11 PAYMENT_FAILED; reserve p95 579 ms | [`docs/evidence/k6-flash-sale-summary.json`](docs/evidence/k6-flash-sale-summary.json) |
| Node burst (300 users / 40 stock) | 40 accepted + 260 SOLD_OUT, oversell 0, 40 notifications, 0 unsettled | [`docs/evidence/burst-node-300u-40s.json`](docs/evidence/burst-node-300u-40s.json) |
| Zero-oversell verifier (`--all`) | 42 checked, 1 skipped (synthetic DLQ fixture), 0 failed, oversell 0 | [`docs/evidence/oversell-verify.txt`](docs/evidence/oversell-verify.txt) |
| Catalog replay (`pnpm replay:catalog`) | 530 events replayed, projection byte-identical | [`docs/evidence/catalog-replay.txt`](docs/evidence/catalog-replay.txt) |
| Chaos (`pnpm chaos`) | 19/19 checks: catalog/notification/checkout outages, convergence, no duplicates | [`docs/evidence/chaos.txt`](docs/evidence/chaos.txt) |
| DLQ + replay (`pnpm dlq:demo`) | 6/6 checks: poison → DLQ, valid record replayed, idempotent re-replay | [`docs/evidence/dlq-demo.txt`](docs/evidence/dlq-demo.txt) |
| Induced incident + MCP diagnosis (`pnpm incident:demo`) | 14/14 checks: root cause `webhook_invalid_signature`, high confidence, remediation recovers | [`docs/evidence/incident-diagnosis-run.txt`](docs/evidence/incident-diagnosis-run.txt), [`docs/evidence/ai-ops-mcp-diagnosis.json`](docs/evidence/ai-ops-mcp-diagnosis.json) |
| Email alerting transport (`pnpm verify:alerts`) | 12/12 checks: rendered Alertmanager config, SMTP AUTH, To/From/Subject/body to `karandaduretwo@gmail.com` via mock SMTP | [`docs/evidence/alerting-email-test.txt`](docs/evidence/alerting-email-test.txt) |
| Live alert rule → Alertmanager | 5 bad-signature webhooks → `BlinkutWebhookInvalidSignature` pending → firing after 30s, active in Alertmanager | [`docs/evidence/alerting-live-rule.txt`](docs/evidence/alerting-live-rule.txt) |

---

## Bonus features

| Bonus | Status | Where |
|---|---|---|
| Live Cloudflare Workers + Grafana Cloud deployment ($0, no card, stable HTTPS) | Implemented + verified public | [`docs/deploy.md`](docs/deploy.md), evidence above |
| Chaos recovery | Implemented + verified (Compose reference) | `pnpm chaos`, [`docs/evidence/chaos.txt`](docs/evidence/chaos.txt) |
| DLQ + replay tool | Implemented + verified (Compose + public Worker) | `pnpm dlq` / `pnpm dlq:demo` / `pnpm worker:dlq`, [`docs/events.md`](docs/events.md) |
| Waiting room for flash products | Implemented + verified | `POST /api/waiting-room/enter`, e2e scenario G |
| Opt-in nearest-store fulfilment | Implemented + verified | `allow_nearest_store: true`, `pnpm nearest`, e2e scenario F |
| Restock suggestions | Implemented + verified | `GET /api/stores/:id/restock-suggestions`, `pnpm restock` |
| Helm / Kubernetes chart | **Not included / unverified** — `helm` is not installed and the local minikube cluster is stopped, so a chart could not be verified. Docker Compose is the tested deployment path. | — |

---

## Known limitations

- **Live Worker topology:** one Worker + one SQLite-backed Durable Object is a single-writer design in one Cloudflare
  location. That gives strong serializable ordering (and zero oversell) but caps throughput to one DO; at 10x load the
  scaling path is sharding inventory/orders by store/product across multiple Durable Objects and using Cloudflare Queues
  for projections. The Cloudflare Workers Free plan also has daily request/CPU/DO limits (100k Worker requests/day,
  10ms CPU/request, 128MB; DO 100k requests/day, 13,000 GB-s/day, 5GB storage) that reset daily; batched telemetry
  pushes stay well within them. See [`docs/architecture.md`](docs/architecture.md) ADR-5.
- **Reference Compose stack (local):** single-node PostgreSQL, Redpanda, Redis and Prometheus (no HA/replication). At
  10x load the first bottlenecks are the single Postgres write primary (inventory row contention per hot product),
  then the single outbox relay per service, then the single VM. Scaling path: partition hot stock rows by store,
  shard relays, add read replicas for catalog, raise Kafka partitions/replication. See
  [`docs/architecture.md`](docs/architecture.md#adrs).
- Catalog projection is eventually consistent (normally < 1s; bounded by consumer health/outbox draining). The catalog
  API is the read model; reservations always validate against inventory synchronously.
- Token-bucket limits and waiting-room queues are single-instance state (Redis in Compose; Durable Object in the
  Worker), not replicated across regions.
- `mock-psp` is a deterministic simulator, not a real PSP integration; `EVAL_MODE=true` exposes eval hooks and is
  intended to stay enabled during the evaluation window.
- Email alerts from the live deployment are delivered by Grafana Cloud's native email contact point (verified); the
  Worker itself does not speak SMTP. Compose uses Alertmanager/Gmail SMTP. Grafana Cloud's unlimited trial ends
  10 Jan 2027 and automatically continues on Cloud Free (capped usage, 14-day retention, no card).
- k6 load tests were executed against the local Compose reference stack, not the public Worker; the public Worker was
  exercised with the Node burst, full 76-check E2E, oversell verifier, replay, DLQ and MCP suites (see evidence).
- Helm/K8s manifests are not shipped (see above).
- The Compose Grafana dashboard and code use local dev credentials by default; production secrets are set in
  `deploy/.env`. The Worker stores its Grafana token as a Wrangler secret (`GRAFANA_INGEST_TOKEN`).

---

## Documentation

- [`docs/architecture.md`](docs/architecture.md) — components, data model, request flows, saga state machine,
  consistency/ordering/idempotency guarantees, failure modes, ADRs, security notes, scaling.
- [`docs/events.md`](docs/events.md) — envelope, topics, schemas, projections, retries/DLQ/replay, webhook.
- [`contracts/openapi.yaml`](contracts/openapi.yaml) — OpenAPI 3.1 for all public and internal endpoints.
- [`docs/ai-ops.md`](docs/ai-ops.md) — MCP server tools, transports, client setup, CLI, diagnosis logic.
- [`docs/runbook.md`](docs/runbook.md) — operations for the live Worker and reference stack: health checks,
  DLQ/replay, catalog rebuild, chaos, incident runbook, alerts, reset eval state, rollback, backup/restore.
- [`docs/deploy.md`](docs/deploy.md) — live Cloudflare Workers + Grafana Cloud deployment (primary), plus the
  Docker Compose VM reference procedure (Caddy HTTPS, systemd, backups, hardening, cost options through 31 Jan 2027).
- [`docs/load-test-results.md`](docs/load-test-results.md) — environment, commands, local k6 results, public Worker
  burst/verification results, oversell verification.
- [`loadtest/README.md`](loadtest/README.md) — how to run the k6 scripts.

## Status & blockers

- **Live deployment:** **https://blinkut-flash-sale.karandadureone.workers.dev** — healthy (`/healthz`, `/readyz`,
  `/metrics`, `/mcp`), deployed on Cloudflare Workers Free (no credit card, stable HTTPS through 31 Jan 2027 and
  beyond while the account stays active; daily limits reset rather than pausing the project).
- **Cloudflare account:** `karandadureone@gmail.com`, workers.dev subdomain `karandadureone`. Secrets:
  `GRAFANA_INGEST_TOKEN` stored via Wrangler.
- **Grafana Cloud:** `https://calmcrab1962.grafana.net` — dashboard `blinkut-overview`, 12 alert rules, contact point
  `blinkut-email` → `karandaduretwo@gmail.com`; end-to-end firing + email verified
  ([`docs/evidence/grafana-alerting-test.txt`](docs/evidence/grafana-alerting-test.txt)). Cloud Free, no card; trial
  ends 10 Jan 2027 and falls back to Free tier limits automatically.
- **Verification:** public Worker smoke PASS, E2E 76/76, burst 100 users/10 stock PASS, oversell 0, nearest-store
  5/5, replay 5/5, DLQ 11/11, MCP diagnosis 12/12 (see evidence table). Large local k6 numbers remain the Compose
  reference evidence.
- **GitHub:** public repository **https://github.com/karandadureone/blinkut-flash-sale** (owner `karandadureone`,
  `main` branch).
- **Email alerts:** live via Grafana Cloud native email contact point to `karandaduretwo@gmail.com` (verified); the
  local Compose reference uses Alertmanager + Gmail SMTP (`pnpm verify:alerts`).
- **Blockers:** none for the evaluation window.
