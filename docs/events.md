# Events, Topics & Projections

All asynchronous communication in Blinkut uses one JSON envelope, written to a transactional outbox in the same SQL
transaction as the state change and published by a single relay per service. JSON Schemas live in
[`contracts/events/`](../contracts/events/).

## Envelope

```json
{
  "id": "evt_5b0f4d2e-6a6e-4f7e-8a8f-0f2a1c9d7e11",
  "type": "inventory.stock.reserved.v1",
  "occurred_at": "2026-12-27T14:33:00.123Z",
  "producer": "inventory-service",
  "correlation_id": "corr_7e6f...",
  "causation_id": "corr_7e6f...",
  "data": {}
}
```

- `id` (`evt_<uuid>`) is the global dedupe key: consumers record it in an inbox table (`processed_events`) inside the
  same transaction as the projection write.
- `correlation_id` is restored from the originating HTTP request / previous event and carried into logs, downstream HTTP
  calls and emitted events. `causation_id` carries the same correlation scope (it is always populated).
- `occurred_at` is UTC ISO-8601. API and log timestamps are UTC; only `ops-mcp` interprets `HH:MM` as IST by default.
- Schema: [`contracts/events/envelope.schema.json`](../contracts/events/envelope.schema.json).

## Topics

| Topic | Partitions | Key | Retention | Producers | Consumers (group) |
|---|---|---|---|---|---|
| `inventory.events` | 12 | `store_id:product_id` | 7 days | inventory outbox relay | catalog projection (`catalog-projection`), replay CLI |
| `order.events` | 12 | `store_id:product_id` | 7 days | checkout outbox relay | notification worker (`notification-worker`) |
| `inventory.events.dlq` | 3 | original key | 7 days | catalog consumer (after retries) | `pnpm dlq` tool |
| `order.events.dlq` | 3 | original key | 7 days | notification consumer (after retries) | `pnpm dlq` tool |

- Topic auto-creation is **disabled** on Redpanda. `pnpm init:topics` (and the `topic-init` one-shot Compose service)
  creates all four topics with the fixed partition counts and 7-day retention.
- **Ordering:** events for a stock row share the key `store_id:product_id`, so they land on one partition. The outbox
  relay publishes rows in `id` order and awaits each ack before marking it published (at-least-once, no reordering on
  the happy path). Inventory additionally stamps every stock event with a monotonic `stock_version` per row, so the
  catalog projection rejects stale/out-of-order deliveries with `stock_version <= projected`.
- **Replay safety:** `(consumer, event_id)` inbox dedupe plus version guards make handlers idempotent under duplicates
  and replays.

## Inventory events (`inventory.events`)

Common counter fields on every inventory event:
`on_hand`, `reserved`, `sold`, `available` (`= on_hand - reserved - sold`, always `>= 0`), `stock_version`, and
`product: {name, price_cents, currency}`.

| Type | When | `data` beyond common fields |
|---|---|---|
| `inventory.product.seeded.v1` | `POST /api/eval/setup` / bootstrap seeds or resets stock. Reset bumps `epoch` + `stock_version`, releases old reservations (`EVAL_RESET`) and emits this event, which always wins in projections. | `store_id`, `product_id` |
| `inventory.stock.reserved.v1` | Same transaction as `reserved += qty` and reservation insert. | `store_id`, `product_id`, `reservation_id`, `user_id`, `qty`, `expires_at`, `order_id: null` |
| `inventory.stock.confirmed.v1` | Same transaction as `reserved -= qty`, `sold += qty`, reservation `RESERVED → CONFIRMED` (only while unexpired). | `store_id`, `product_id`, `reservation_id`, `user_id`, `qty`, `expires_at`, `order_id`, `reservation_status: "CONFIRMED"` |
| `inventory.stock.released.v1` | Reservation released or expired (`reserved -= qty`). Never emitted for `CONFIRMED` reservations. | `store_id`, `product_id`, `reservation_id`, `user_id`, `qty`, `expires_at`, `order_id`, `reason` (`EXPIRED`, `PAYMENT_FAILED`, `PAYMENT_TIMEOUT`, `ORDER_CANCELLED`, `RESERVATION_EXPIRED`, `EVAL_RESET`, ...), `reservation_status: "RELEASED" \| "EXPIRED"` |

Schemas: [`inventory.product.seeded.v1`](../contracts/events/inventory.product.seeded.v1.schema.json),
[`inventory.stock.reserved.v1`](../contracts/events/inventory.stock.reserved.v1.schema.json),
[`inventory.stock.confirmed.v1`](../contracts/events/inventory.stock.confirmed.v1.schema.json),
[`inventory.stock.released.v1`](../contracts/events/inventory.stock.released.v1.schema.json).

## Order events (`order.events`)

All four order events share `data`:

`order_id`, `user_id`, `store_id`, `product_id`, `qty`, `amount_cents`, `currency`, `reservation_id`, `payment_id`,
`order_version`, `order_status`, plus optional `reason` and `refund_id`. The transaction that changes the order status
also inserts the outbox row, so `GET /api/orders/:id`'s `timeline` is derived directly from emitted events.

| Type | Order status | `reason` examples |
|---|---|---|
| `order.confirmed.v1` | `CONFIRMED` | `PAYMENT_SUCCEEDED` |
| `order.payment_failed.v1` | `PAYMENT_FAILED` | `PAYMENT_FAILED` |
| `order.cancelled.v1` | `CANCELLED` | `PAYMENT_TIMEOUT`, `RESERVATION_EXPIRED` |
| `order.refunded.v1` | `REFUNDED` | `PAYMENT_AFTER_FAILURE`, `LATE_PAYMENT_AFTER_CANCEL`, includes `refund_id` |

Schemas: [`order.confirmed.v1`](../contracts/events/order.confirmed.v1.schema.json),
[`order.payment_failed.v1`](../contracts/events/order.payment_failed.v1.schema.json),
[`order.cancelled.v1`](../contracts/events/order.cancelled.v1.schema.json),
[`order.refunded.v1`](../contracts/events/order.refunded.v1.schema.json).

## Projections & consumers

### Catalog (`catalog-projection`)

- Consumes `inventory.events`; writes `products`, increments `store_catalog_version` and records the inbox row in one
  transaction. `stock` in the projection is the event's `available`.
- Applies an event only when its `stock_version` is greater than the projected `stock_version`; stale events are
  inbox-recorded but change nothing.
- `inventory.stock.confirmed.v1` also appends to `sales_ledger (event_id UNIQUE, store_id, product_id, order_id, qty,
  occurred_at)`, which powers `GET /api/stores/:storeId/restock-suggestions`.
- Read path: version lookup in Postgres → Redis key `catalog:store:{storeId}:v{version}` (TTL 30s) → on miss a single
  MVCC-snapshot query builds the body and caches it under the version embedded in the snapshot. A stale fill lands
  under an old version key and is never read. Redis errors fall back to Postgres.
- **Rebuild / replay:** `pnpm --filter @blinkut/tools replay:catalog` snapshots the projection, calls
  `POST /internal/replay/reset`, re-reads `inventory.events` from the earliest offset with a throwaway consumer group,
  applies each event via `POST /internal/replay/apply`, and verifies the normalized snapshot is byte-identical
  (products, versions, sales ledger). See [`docs/runbook.md`](runbook.md#replay-and-dlq).

### Notifications (`notification-worker`)

- Consumes `order.events`; inserts into `notifications` with `UNIQUE (order_id, type)` and records the inbox row in the
  same transaction. Types: `ORDER_CONFIRMED`, `PAYMENT_FAILED`, `ORDER_CANCELLED`, `ORDER_REFUNDED`.
- `GET /api/notifications` lists the caller's notifications; internal `GET /internal/notifications/count?order_id=...`
  is used by tests/evidence.

## Failure handling: retries, DLQ, replay

- Consumers retry handler failures with exponential-ish backoff (`CONSUMER_RETRY_BACKOFF_MS`, default 150ms) up to
  `CONSUMER_MAX_ATTEMPTS` (default 3). The consumer does **not** commit the failing offset until the message is either
  handled or written to the DLQ.
- After exhausting attempts (or on a non-retriable parse error) the raw value plus metadata is published to the
  topic's DLQ as a [`dlq-record`](../contracts/events/dlq-record.schema.json):
  `{original_topic, original_key, original_event, consumer, error, attempts, failed_at}`, then the offset is committed.
- `pnpm dlq` lists DLQ messages (`--json` for machines). `pnpm dlq -- --replay <indexes|all>` republishes the original
  envelope to its original topic with `x-replayed-from-dlq` headers. DLQ records are retained (7 days) for audit.
- Because handlers are idempotent (inbox + version guards + unique constraints), replaying both poison and valid
  messages is safe.

## Payment webhook (synchronous, not a Kafka topic)

`POST /api/payments/webhook` uses the same envelope-ish shape (`id`, `type`, `created_at`, `data`) and is documented in
[`contracts/openapi.yaml`](../contracts/openapi.yaml) and [`payment-webhook.schema.json`](../contracts/events/payment-webhook.schema.json).
`mock-psp` produces it and signs it with `PAYMENT_WEBHOOK_SECRET` (deployment value `whsec_aiopen_r2_test`); checkout
verifies the HMAC over the raw bytes with 300s tolerance before parsing. `evt_...` is the dedupe key in
`payment_webhook_events`.

## Local inspection

```bash
# list messages currently on a topic (host Redpanda is on 127.0.0.1:59092)
docker compose -f deploy/docker-compose.yml exec redpanda \
  rpk topic consume order.events --offset start --num 5
docker compose -f deploy/docker-compose.yml exec redpanda rpk topic describe inventory.events
```
