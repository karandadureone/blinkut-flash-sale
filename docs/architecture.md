# Architecture

Blinkut Flash Sale is a small, production-shaped set of services for a flash sale: one hot product, many
concurrent buyers, no overselling, reliable payment settlement, and enough evidence to explain failures.

The diagram lives in the [README](../README.md#architecture).

## Principles

1. **Inventory owns stock.** Every unit is accounted for in one Postgres row with a database-level invariant;
   nothing else is allowed to decide whether a sale can happen.
2. **Reads are separated from writes (CQRS).** Catalog is a projection of inventory events and keeps serving cached
   reads during inventory or checkout incidents.
3. **Every cross-service side effect is retryable.** HTTP calls use idempotency keys; async work goes through
   transactional outboxes and idempotent consumers; webhooks are deduplicated.
4. **Fail visibly and safely.** Shed load early with `429` + `Retry-After`; fail fast when a dependency is down; never
   confirm an order whose stock cannot be secured, and refund any payment that arrives after cancellation.
5. **Operate it with evidence.** Structured logs with correlation IDs, RED + domain metrics, a provisioned dashboard,
   and an MCP server that answers "why did checkout errors spike at ...?".

## Cloudflare Workers deployment (live)

The public deployment `https://blinkut-flash-sale.karandadureone.workers.dev` is a standalone Cloudflare Worker
(`workers/`) on the Workers Free plan backed by one SQLite Durable Object (`BlinkutStore`, binding `STORE`). It
implements the identical public/internal HTTP contract, event envelope, webhook HMAC verification, saga state machine
and invariants as the Compose reference stack in a single process:

- **Worker entry (`workers/src/index.ts`)** handles `fetch` and `scheduled`/alarm wakes, dispatches every request to
  the `BlinkutStore` Durable Object, and schedules the next alarm at the earliest pending deadline (reservation
  expiry, payment timeout, PSP webhook retry, outbox work, or the 60s telemetry push, capped at 1h).
- **Single-writer state (`engine.ts`, `schema.ts`, modules):** SQLite tables for `stock`, `reservations`, `orders`,
  `payment_webhook_events`, `notifications`, `payments`, `outbox`, `dlq`, `processed_events`, `sales_ledger`,
  `request_latency_totals`, `metric_totals`, logs, idempotency, rate-limit buckets, waiting-room leases, catalog
  snapshots/cache and circuit-breaker state. A Durable Object processes one request at a time, so the same
  conditional stock updates and `CHECK`-equivalent invariants guarantee zero oversell.
- **Same domain flows, embedded dependencies:** `router.ts` → inventory/catalog/checkout/notifications/mock PSP
  modules. Checkout saga transitions still run under an in-object per-order serialization; mock PSP signs webhook
  bodies with `whsec_aiopen_r2_test` and delivers them via an internal `fetch` to the Worker's own
  `/api/payments/webhook` (exact raw body, 300s tolerance, multiple `v1=`). Outbox rows are applied by the catalog
  and notification projections with inbox/version dedupe; failures retry and land in the `dlq` table.
- **Read model:** catalog projection + version-keyed cache stored in SQLite (same `x-cache: HIT|MISS` and
  `X-Catalog-Version` headers); replay endpoints reset and reapply `inventory.events` from the outbox.
- **Observability:** structured JSON logs (persisted in the DO and pushed to Grafana Cloud Loki), `/metrics`
  Prometheus exposition built from persistent counters/histograms, OTLP metrics push to Grafana Cloud. The MCP server
  (`/mcp`) is embedded in the Worker and reads the DO's own logs, metrics and order data.
- **Eval hooks** are gated by `EVAL_MODE` exactly as in Compose; internal endpoints require `X-Internal-Token`.

The Compose architecture below remains the full reference description of the services, data model and flows; each
service maps to a module under `workers/src/` (or the single DO for storage).

## Services (Docker Compose reference)

| Service | Own DB | Host port (local) | Responsibility |
|---|---|---|---|
| `catalog` | `catalog` | 53002 | CQRS read model for products; versioned Redis cache; restock suggestions; internal snapshot + replay endpoints. |
| `inventory` | `inventory` | 53001 | Source of truth for stock; atomic reserve/claim/confirm/release; reservation TTL sweeper; rate limits, bulkhead, waiting room; eval hooks; nearest-store opt-in. |
| `checkout` | `checkout` | 53003 | Order saga; idempotent checkout API; webhook verification + settlement; timeout sweeper; refunds; order view/trace. |
| `notification` | `notifications` | 53004 | Consumes `order.events` and writes one in-app notification per `(order_id, type)`. |
| `mock-psp` | `psp` | 53006 | Simulated payment provider: intents, configurable success/failure/delay, signed webhooks with retries, cancel/refund. |
| `ops-mcp` | — | 53010 (:3010 in compose) | MCP server (stdio + Streamable HTTP) + `ops:diagnose` CLI over Prometheus, Loki and internal APIs. |

Shared code lives in `packages/shared`: Fastify server bootstrapping (JSON logging, correlation IDs, RED metrics,
health/readiness, error contract), JWT auth, webhook HMAC verification, event envelope, Kafka consumer wrapper with
retry/DLQ, outbox relay, Redis token bucket, bulkhead, circuit breaker, Postgres pool/migrations, advisory locks.
All services run from one image (`deploy/Dockerfile`) — only the start command and environment differ.

Infrastructure (all on one Docker network in the Compose deployment): PostgreSQL 16, Redis 7, Redpanda (Kafka API),
Prometheus, Alertmanager (email), Loki + Promtail, Grafana, Caddy.

## Public API

Exposed by Caddy on `:8080` locally (HTTPS on `:443` in the production override). Full spec:
[`contracts/openapi.yaml`](../contracts/openapi.yaml).

| Method & path | Owner | Auth | Notes |
|---|---|---|---|
| `GET /api/stores/:storeId/products` | catalog | Bearer JWT | Read model, Redis-cached, `x-cache: HIT\|MISS`; also `X-Catalog-Version`. |
| `GET /api/stores/:storeId/restock-suggestions` | catalog | Bearer JWT | Velocity/reorder-point suggestions from `sales_ledger`. |
| `POST /api/cart/reserve` | inventory | Bearer JWT, optional `Idempotency-Key` | `201 {reservation_id, expires_at, ...}`, `409 SOLD_OUT`, `429` + `Retry-After`; optional `X-Admission-Token` for waiting-room products; optional `allow_nearest_store`. |
| `POST /api/waiting-room/enter` | inventory | Bearer JWT | Admission token for flash products listed in `WAITING_ROOM_PRODUCTS`, or queue position + `retry_after_seconds`. |
| `POST /api/checkout` | checkout | Bearer JWT, required `Idempotency-Key` | `201` new order, `200` idempotent replay, `409` conflict/expired, `429`, `503` retryable dependency failure. |
| `POST /api/payments/webhook` | checkout | HMAC signature | `X-Signature: t=<unix>,v1=<hex>`; 300s tolerance; multiple `v1=` accepted. |
| `GET /api/orders/:id` | checkout | Bearer JWT (owner) | Order status, payment info, timeline, and trace facts. |
| `GET /api/notifications` | notification | Bearer JWT | Caller's notifications. |
| `POST /api/eval/setup`, `GET /api/eval/state` | inventory | none (gated by `EVAL_MODE`) | Test hooks: seed/reset stock + mint user tokens; read inventory counters. |
| `/internal/*` | all services | `X-Internal-Token` | Loopback-bound only; Caddy never routes `/internal`. |
| `/healthz`, `/readyz`, `/metrics` | all services | none | Liveness, readiness (DB/Redis checks), Prometheus metrics. |

Error contract (all endpoints): `{"error":{"code":"...","message":"...","correlation_id":"...","details?":[...]}}`.

## Data model

- **inventory**: `stock` (`store_id`, `product_id`, `name`, `price_cents`, `currency`, `on_hand`, `reserved`, `sold`,
  `stock_version`, `epoch`, …) with `CHECK (on_hand >= 0 AND reserved >= 0 AND sold >= 0 AND on_hand - reserved - sold >= 0)`;
  `reservations` (status `RESERVED|CONFIRMED|RELEASED|EXPIRED`, `expires_at`, optional `order_id`); `outbox`.
- **catalog**: `products` (projection per `store_id`, `product_id`, `stock`, `stock_version`, name/price/currency);
  `store_catalog_version` (monotonic read-cache version per store); `processed_events` (consumer inbox); `sales_ledger`
  (confirmed sales, unique per event).
- **checkout**: `orders` (status, payment fields, `idempotency_key` unique per user, `request_hash`, `payment_deadline`,
  `version`); `payment_webhook_events` (dedupe per webhook `event_id` + processing result); `outbox`.
- **notifications**: `notifications` (`UNIQUE (order_id, type)`), `processed_events`.
- **psp**: `payments` (intent id, order id, amount, status, captured/refund/cancel state, webhook delivery state).

Migrations are plain SQL files in `apps/<service>/migrations/` run at service startup by a small forward-only
runner with an advisory lock (`schema_migrations`).

## Request flows

### Browse (catalog read)
1. Caddy → catalog `GET /api/stores/:id/products` (JWT verified locally with shared secret; no call to inventory).
2. Catalog reads `store_catalog_version` and the product rows in one SQL statement (single MVCC snapshot), then looks
   up Redis key `catalog:store:{storeId}:v{version}`.
3. On hit, responds immediately; on miss, responds from the snapshot and fills that exact version key (TTL 30s is only
   a memory bound). A concurrent projection bump moves readers to a new key, so a slow fill can never overwrite a
   newer version. Redis failures fall back to Postgres.
4. Result: catalog reads are isolated from inventory/checkout load; measured ~1,000 req/s at p95 6.6 ms locally.

### Reserve (inventory write)
1. Caddy → inventory `POST /api/cart/reserve`. JWT auth → waiting-room check (if product gated) → per-user and global
   Redis token-bucket rate limits → bounded bulkhead (max concurrency + queue wait). Shedding returns `429` with
   `Retry-After`.
2. Idempotency (when `Idempotency-Key` is supplied) is checked against prior reservations for the same user/key.
3. In one SQL transaction: `SELECT ... FOR UPDATE` on the stock row; conditional update
   `on_hand - reserved - sold >= qty ⇒ reserved += qty, stock_version += 1`; insert `reservations` row with
   `expires_at = now() + RESERVATION_TTL_SECONDS`; insert `inventory.stock.reserved.v1` into the outbox. If the
   condition fails the transaction rolls back and returns `409 SOLD_OUT`.
4. A 1-second sweeper expires overdue `RESERVED` rows (conditional update back to `reserved -= qty`, status `EXPIRED`,
   outbox `inventory.stock.released.v1`). The outbox relay publishes committed events to `inventory.events` keyed
   `store_id:product_id`.
5. Optional `allow_nearest_store: true`: if the requested store has no stock, inventory looks up another store with
   available stock for the same `product_id` and reserves there, returning `fulfilled_by_store_id`; the order is then
   created against the fulfilling store. Without opt-in the behaviour is unchanged.

### Checkout (saga)
1. Caddy → checkout `POST /api/checkout` (JWT + required `Idempotency-Key`). Rate limits + bulkhead as above.
2. `resumeOrCreate`: if `(user_id, idempotency_key)` exists, verify the request hash and resume that order (returns
   `200`). Otherwise read reservation from inventory (must belong to user, be `RESERVED` and unexpired), insert order
   in `CREATED` (unique constraints protect concurrent identical requests), then `processCreatedOrder`:
   claim reservation at inventory (`order_id` binding) → create PSP intent with `order_id` as idempotency key →
   `PAYMENT_PENDING`. Failures at reservation claim cancel the order (`409`); PSP unavailability returns `503` so the
   client retries with the same key and resumes the same order.
3. Settlement is driven by `advanceOrder`, called from the webhook handler and the 1s timeout sweeper, always under a
   per-order Postgres session advisory lock (`order-saga`). External calls (inventory confirm/release, PSP
   cancel/refund) happen outside SQL transactions and are idempotent.
4. `POST /api/payments/webhook`: verify HMAC-SHA256 over the exact raw body with timestamp tolerance 300s before JSON
   parsing; insert into `payment_webhook_events` (`event_id` dedupe); validate payment/order/amount; call
   `advanceOrder` with the outcome. Unknown payment → `409`, amount mismatch → `400`, transient dependency failure →
   `503`. `200` for accepted, duplicate, or unsupported event types. Late success after failure/cancel transitions the
   order to `REFUND_PENDING` → `REFUNDED` via PSP refund, never `CONFIRMED`.
5. Order status and order events (`order.events`) are committed in the same transaction as the state change; the
   checkout outbox relay publishes them; notification consumes them.

State machine:

```mermaid
stateDiagram-v2
    [*] --> CREATED: POST /api/checkout (idempotency key)
    CREATED --> PAYMENT_PENDING: reservation claimed + PSP intent created
    CREATED --> CANCELLED: reservation expired/released, or timeout
    PAYMENT_PENDING --> CONFIRMED: payment succeeded + reservation confirmed
    PAYMENT_PENDING --> PAYMENT_FAILED: payment failed (reservation released)
    PAYMENT_PENDING --> CANCELLED: timeout (PSP cancel first, reservation released)
    PAYMENT_PENDING --> REFUND_PENDING: paid but reservation expired/released
    PAYMENT_FAILED --> REFUND_PENDING: late payment succeeded
    CANCELLED --> REFUND_PENDING: late payment succeeded
    REFUND_PENDING --> REFUNDED: PSP refund succeeded
    CONFIRMED --> [*]
    PAYMENT_FAILED --> [*]
    CANCELLED --> [*]
    REFUNDED --> [*]
```

### Notification
`notification` consumes `order.events` keyed `store_id:product_id`; each event inserts a notification
(`UNIQUE (order_id, type)`) and the inbox row in one transaction. At-least-once delivery and replays therefore
cannot create duplicates.

### Waiting room (flash products)
For products in `WAITING_ROOM_PRODUCTS`, `POST /api/waiting-room/enter` adds the user to a Redis sorted set and admits
batches (`WAITING_ROOM_BATCH_SIZE`, default 100) every lease interval (`WAITING_ROOM_LEASE_MS`, default 1000 ms) up to
`WAITING_ROOM_MAX_QUEUE`. Admitted users get a short-lived JWT admission token (`ADMISSION_SECRET`) to send as
`X-Admission-Token` on reserve. Reserve without a valid token returns `429` + `Retry-After` (`WAITING_ROOM_REQUIRED`).

## Consistency, ordering & idempotency

- **Inventory is strongly consistent.** The `CHECK` constraint and the conditional `UPDATE` are both enforced by
  Postgres; concurrent transactions on the same stock row serialize on the row lock, and the loser sees the updated
  counters. Overselling is therefore impossible even if all application-level protections fail.
- **Catalog is eventually consistent, normally < 1 s.** Events carry a per-product monotonic `stock_version`; the
  projection applies only newer versions and records every handled event id in `processed_events` in the same
  transaction. A replayed reset (`product.seeded.v1`) carries a newer version/epoch and wins.
- **Per-product ordering** comes from Kafka key `store_id:product_id` plus a single outbox relay that awaits each ack
  and publishes rows in insertion order. Version guards make consumers safe against duplicates and any reorder.
- **At-least-once delivery with exactly-once effects** via inbox tables, unique constraints, conditional updates, and
  idempotency keys (`orders(user_id, idempotency_key)`, PSP intent keyed by order id, reservation claim bound to one
  order).
- **Webhook dedupe** uses `payment_webhook_events.event_id` plus the order advisory lock.
- **Eventual notification** delivery after confirmation; exactly one notification per order/type.

## The hardest races

### 1. Payment confirmation vs reservation expiry
A payment webhook can arrive just as the 30s reservation TTL expires or the timeout sweeper runs.

- Both paths serialize on the per-order advisory lock, so they cannot interleave their state transitions.
- Inventory confirms only a `RESERVED`, unexpired reservation in a single conditional update
  (`UPDATE reservations SET status='CONFIRMED' ... WHERE id=$1 AND status='RESERVED' AND expires_at > now()` and
  `reserved -= qty, sold += qty` in the same transaction). Whichever of confirm/expire/release commits first wins.
- If confirm loses (`expired`/`released`) but the PSP payment captured, checkout sets `REFUND_PENDING` and refunds via
  PSP; the order never becomes `CONFIRMED` without stock.

### 2. Late webhook vs timeout sweeper
The sweeper cancels an unpaid order when `payment_deadline` passes, but the PSP may have captured milliseconds earlier
and its webhook may be in flight or delayed.

- The sweeper cancels at the PSP **first** (`POST /internal/payments/:id/cancel`). If the PSP reports `captured: true`,
  the sweeper treats the order as paid and runs the confirm path (which may still refund if the reservation expired).
- Only when the PSP confirms it is not captured does checkout release the reservation and mark `CANCELLED`.
- Any `payment.succeeded` webhook that arrives after `CANCELLED`/`PAYMENT_FAILED` triggers `REFUND_PENDING` →
  `REFUNDED`, never `CONFIRMED`. A failed webhook after success is ignored (`payment_status` is monotonic).

### 3. Duplicate requests / replays / redeliveries
- `POST /api/checkout` with the same `(user, Idempotency-Key)` and body returns the same order; different body
  returns `409 IDEMPOTENCY_CONFLICT`. The `UNIQUE (user_id, idempotency_key)` constraint resolves concurrent inserts.
- Duplicate PSP webhooks are recorded once and return `200 duplicate`.
- Duplicate Kafka deliveries are ignored through `processed_events` and unique keys; catalog replay and DLQ replay are
  safe for the same reason.

## Failure handling & isolation

| Mechanism | Where | Behaviour |
|---|---|---|
| Token buckets (Redis) | reserve, checkout | Per-user (50 capacity, 10/s refill default) and global (5000 / 3000/s) → `429` + `Retry-After`. |
| Bounded bulkhead | reserve (32 concurrent, queue 2000, wait 2s), checkout (128 / 2000 / 2.5s) | Excess waits briefly, then `429` + `Retry-After`; protects DB pools. |
| Waiting room | inventory | Batched admission for flagged flash products. |
| Circuit breakers | checkout → inventory, checkout → mock-psp | 5 consecutive retryable/transport failures open for 5s; calls fail fast with `DependencyError(CIRCUIT_OPEN)` instead of piling up; single half-open probe closes on success. Transitions are logged and counted. |
| Retries / timeouts | `serviceRequest` | Bounded timeout per call; GET-like idempotent calls retry transient failures. |
| Reservation TTL + sweeper | inventory, checkout | 30s hold; 1s sweeper releases expired holds and expires overdue orders. |
| Outbox + relay | inventory, checkout | State change and event committed atomically; relay retries until Kafka acks; lag metric exposed. |
| Consumer retry + DLQ | catalog, notification | 3 attempts then DLQ record; offset committed only after DLQ write; operator replay tool. |
| Catalog cache | catalog | Version-keyed immutable cache; stale fills unreachable; Redis failure falls back to Postgres. |
| PSP webhook retries | mock-psp | Failed deliveries retry with backoff until success or intent terminal/cancelled. |

## Observability

- **Logs:** pino JSON to stdout with `service`, `level`, `time`, `correlation_id`, `order_id`/`event_id`/`route`
  where relevant. `X-Correlation-Id` is accepted or generated at the edge, forwarded on internal HTTP calls,
  embedded in event envelopes, and restored in consumer/webhook logs. Promtail ships container logs to Loki and
  extracts labels (`service`, `level`, …).
- **Metrics (RED):** `http_requests_total{service,route,method,status}`, `http_request_duration_seconds` histogram,
  `http_errors_total{status}`; plus domain metrics: `reservations_rejected_total{reason}`,
  `reservation_expired_total`, `order_transitions_total{status,reason}`, `saga_errors_total{reason}`,
  `payment_operations_total`, `webhook_events_total{result}`, `outbox_unpublished_rows`, `outbox_publish_failures_total`,
  `consumer_events_total`, `dlq_events_total`, `catalog_cache_requests_total{result}`,
  `waiting_room_*`, `rate_limited_total{reason}`, `bulkhead_*`, `circuit_breaker_transitions_total{service,dependency,state}`,
  `db_pool_waiting_count`. Definitions: `packages/shared/src/metrics.ts`.
- **Alerts:** 13 Prometheus rules in `deploy/observability/alert-rules.yml` cover service down, checkout error
  rate/5xx, webhook invalid signatures/dependency errors, mock-psp webhook retries, circuit breaker open, reserve
  p95, load shedding, outbox backlog/lag and DLQ growth. Prometheus forwards to Alertmanager (`127.0.0.1:59093`),
  which emails `karandaduretwo@gmail.com` via Gmail SMTP when `ALERT_SMTP_PASSWORD` holds an App Password and routes
  to a `blackhole` receiver otherwise (rules still fire and remain visible). Transport is verified end-to-end by
  `pnpm verify:alerts`; see [deploy.md](deploy.md#alerts-email).
- **Dashboard:** `deploy/observability/grafana/dashboards/blinkut.json` (25 panels) auto-provisioned with Prometheus
  and Loki data sources; screenshot at `docs/evidence/grafana.png`.
- **Live Worker / Grafana Cloud:** the Worker pushes OTLP metrics and Loki JSON logs incrementally every 60s
  (`GRAFANA_TELEMETRY_INTERVAL_SECONDS=60`; manual `POST /internal/telemetry/flush`) to
  `https://calmcrab1962.grafana.net` (Prometheus `grafanacloud-prom`, Loki `grafanacloud-logs`). Dashboard
  `blinkut-overview` (31 panels, `deploy/observability/grafana/dashboards/blinkut-cloud.json`) and 12 Grafana alert
  rules (`deploy/observability/grafana/cloud-alert-rules.json`) route via notification policy `blinkut-email` →
  `karandaduretwo@gmail.com`; a test rule firing and the delivered email are recorded in
  `docs/evidence/grafana-alerting-test.txt`. Alarm-driven telemetry auto-push and live series/logs are recorded in
  `docs/evidence/worker-grafana-telemetry.txt`.
- **AI ops:** see [ai-ops.md](ai-ops.md). Live Worker MCP endpoint: `https://blinkut-flash-sale.karandadureone.workers.dev/mcp`.

## Security

- User APIs use HS256 JWTs (`aud: blinkut-user`), minted by `POST /api/eval/setup` in eval mode or externally.
  Order and notification reads enforce ownership.
- Internal endpoints require `X-Internal-Token` and bind to loopback in Compose; Caddy only routes public paths.
- Webhook verification uses constant-time HMAC comparison over raw bytes with 300s timestamp tolerance; multiple
  signatures are supported for secret rotation.
- Rate limiting is keyed by authenticated user id (falling back to IP for unauthenticated endpoints).
- `EVAL_MODE` gates `/api/eval/*`; disable it only if you no longer need test seeding.
- Production secrets are injected via `deploy/.env` (never committed); see
  [`deploy/.env.production.example`](../deploy/.env.production.example). Grafana uses non-default credentials in prod.
- PostgreSQL/Redis/Redpanda/Prometheus/Loki/service ports are published on `127.0.0.1` only; the production override
  exposes just `80/443` (Caddy with automatic TLS) — use SSH tunnels for admin access.
- **Worker:** HTTPS-only on `*.workers.dev`; the Grafana Cloud token is a Wrangler secret (`GRAFANA_INGEST_TOKEN`),
  never committed. Internal endpoints require `X-Internal-Token`; `EVAL_MODE` gates eval hooks and mock-PSP test
  hooks. Secrets in `workers/wrangler.toml` are dev/eval defaults matching the contract (rotate before using with
  real data).

## ADRs

### ADR-1: Consistency model — strong inventory, eventual read model
**Decision:** Keep stock authoritative in a single Postgres row per product with a `CHECK` invariant and conditional
updates; derive the catalog through an event-driven projection with version guards and a version-keyed cache.

**Why:** Overselling is unacceptable and must not depend on cache correctness or consumer health. Catalog traffic is
read-heavy and tolerant of sub-second staleness, so it is isolated and cached. Strong consistency everywhere would
couple browse availability to inventory and make spikes worse.

**Consequences:** Catalog may trail inventory by up to the outbox + consumer delay (typically < 1s; lag is measurable).
Clients that need transactional truth use reserve/checkout against inventory. Rebuilding the projection from the
event log is a supported operation.

### ADR-2: Serialize each order's saga with a Postgres advisory lock; make external calls idempotent
**Decision:** All state transitions for one order run under `pg_advisory_lock(('order-saga', order_id))`; PSP and
inventory operations are idempotent and executed outside SQL transactions.

**Why:** The hardest race is confirm-vs-expiry and webhook-vs-timeout. A DB lock gives a single writer per order across
webhooks, sweeper, and crash recovery without distributed locks. Idempotent external calls make retries after crashes
safe, and calling the PSP cancel before cancelling locally means a capture can never be missed. Orders never hold a
DB transaction open across network calls.

**Consequences:** Throughput is per-order serialized (fine for flash-sale orders; an order is never processed by two
workers at once). If the process dies mid-transition the sweeper/webhook retry resumes it.

### ADR-3: Redpanda (Kafka API) for the event backbone
**Decision:** Use a single-node Redpanda broker in Compose with Kafka protocol; `kafkajs` clients; explicit topics with
12 partitions and 7-day retention; auto-create disabled.

**Why:** Durable, replayable log with per-key ordering and consumer groups matches the outbox/projection/DLQ needs
and is a realistic production analogue (Kafka-compatible). It is a single container with no JVM/ZooKeeper, quick to
start locally and small enough for a cheap VM. A DB-polling or in-process queue would lose replay and decouple less
cleanly.

**Consequences:** Single broker is not highly available (acceptable for the evaluation window); retention bounds how
far back catalog can be rebuilt purely from the log (7 days; older state requires DB backups). In production, run 3
brokers / replication factor 3.

### ADR-4: What breaks at 10× load, and the path forward
At 10× the current local benchmark (≈1,000 catalog RPS, ~300-user flash bursts):

1. **Hot inventory row contention.** Every reserve for the same product serializes on one row lock. At high sustained
   RPS, lock wait grows latency, then the bulkhead/rate limiter sheds with `429`. Mitigations: shard stock into
   sub-buckets per product and sum availability, batch reservations, or serialize reservations per product through a
   single-writer queue; scale the DB vertically; move rate-limit accounting off the hot path.
2. **Single Postgres instance** shared by five databases (CPU/IO/connection limits). Mitigations: separate instances
   or move catalog/notification/psp to dedicated DBs; read replicas for catalog reads; tune pools.
3. **Single outbox relay per producer** publishing sequentially (awaiting each ack) caps event throughput. Mitigations:
   batch/pipeline publishes while preserving per-key order or parallelize by key hash, monitor `outbox_unpublished_rows`.
4. **Single Redpanda broker / 12 partitions** per topic. At higher fan-out add partitions (still keyed by
   `store_id:product_id`), replication factor 3, separate clusters per environment.
5. **Single VM, single Redis, single Prometheus/Loki.** Redis token buckets and waiting room become a shared bottleneck
   and SPOF; Prometheus scrape/query load grows with cardinality. Mitigations: managed/HA Redis, per-cell rate limits,
   scrape/recording-rule tuning, remote-write storage, multiple app replicas behind a load balancer.
6. **Checkout/PSP network calls.** PSP latency (500–3000 ms simulated) dominates checkout response only for intent
   creation; webhooks are async. More checkout replicas + circuit breakers absorb downstream slowness, but the PSP
   becomes the external limit.

### ADR-5: Live host — Cloudflare Workers Free + single SQLite Durable Object
**Decision:** Deploy the publicly reachable service as one Cloudflare Worker (Free plan) wrapping one SQLite-backed
Durable Object, with Grafana Cloud Free for telemetry/dashboard/email alerts; keep Docker Compose as the verified
local reference stack.

**Why:** Free, no credit card, stable `https://*.workers.dev` URL, and daily limits that reset rather than pause the
project. One Durable Object gives serializable single-writer semantics, making the zero-oversell invariant trivial
to preserve with the same HTTP/event/webhook contract; alarms provide timers for expiry/timeout/webhook/outbox without
continuous polling. Grafana Cloud provides managed Prometheus/Loki and native email alerting with no card.

**Consequences:** Single-writer throughput per hot product is bounded by one DO; scaling out means sharding
inventory/orders per store/product across multiple Durable Objects and moving projections to Cloudflare Queues. CPU
per request is capped (10ms Free), so work is I/O-bound/SQLite-bound and telemetry is batched (60s push). The Worker
and Compose implementations are maintained separately against the same contract; Compose remains the reference for
k6 load numbers and pod-style service boundaries.

Helm/Kubernetes manifests are intentionally **not** claimed: the local tooling (`helm` absent, minikube stopped) could
not verify them. Docker Compose is the tested reference deployment path; the container image and services are
K8s-ready (stateless services except DB/Kafka/Redis, config via environment, `/healthz`, `/readyz`, `/metrics`).
