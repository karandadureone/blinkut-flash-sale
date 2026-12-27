# Runbook

**Live production:** Cloudflare Worker at **https://blinkut-flash-sale.karandadureone.workers.dev** (Free plan, no
card) with telemetry/alerting on Grafana Cloud `https://calmcrab1962.grafana.net`. Workers-side procedures are in the
first section below. The rest of the file describes the Docker Compose **reference** stack; commands there assume the
repository root (`/opt/blinkut` on a VM, the checkout directory locally) and `deploy/docker-compose.yml` (add
`-f deploy/docker-compose.prod.yml` on a server), with defaults `PUBLIC_BASE_URL=http://localhost:8080`,
`KAFKA_BROKERS=localhost:59092`, `INTERNAL_TOKEN=dev-internal-token-change-me`,
`PROMETHEUS_URL=http://localhost:59090`, `LOKI_URL=http://localhost:53100`.

## Live Worker: health, logs, alerts & operations

```bash
BASE=https://blinkut-flash-sale.karandadureone.workers.dev
TOK=dev-internal-token-change-me
curl -fsS $BASE/healthz && echo                       # {"status":"ok","service":"edge"}
curl -fsS $BASE/readyz && echo                        # {"status":"ready","service":"edge"}
curl -fsS $BASE/metrics | head                        # Prometheus text (RED + domain)
curl -fsS -X POST $BASE/internal/telemetry/flush -H "x-internal-token: $TOK"   # push metrics/logs now
```

- **Workers-side logs & metrics in Grafana Cloud:** Prometheus datasource `grafanacloud-prom`, Loki
  `grafanacloud-logs`, dashboard `https://calmcrab1962.grafana.net/d/blinkut-overview` (UID `blinkut-overview`).
  Logs carry `{job="blinkut-worker",service,level}` and `correlation_id`. Telemetry auto-pushes every 60s via DO
  alarm; the token is the Wrangler secret `GRAFANA_INGEST_TOKEN`.
- **AI ops MCP (public):** `POST $BASE/mcp` — same five tools (`diagnose_checkout_spike`, `search_logs`,
  `query_metrics`, `get_order_trace`, `service_health`). Example:
  ```bash
  curl -sS -X POST $BASE/mcp -H 'content-type: application/json' \
    -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"diagnose_checkout_spike","arguments":{"window_seconds":120}}}'
  ```
  It diagnoses from the Durable Object's own logs/metrics/order tables (no external Prometheus/Loki needed).
- **Alerts & email:** 12 Grafana Cloud alert rules in folder `Blinkut` / group `blinkut-worker`
  (`deploy/observability/grafana/cloud-alert-rules.json`) evaluate Prometheus data and route through notification
  policy `blinkut-email` (UID `eg8kan4ablr7ke`, default receiver, `group_wait 10s`, `group_interval 1m`,
  `repeat_interval 4h`) → `karandaduretwo@gmail.com`. Check active alerts/rules with a Grafana Cloud service-account
  token (stored outside git):
  ```bash
  GT=$(cat /tmp/opencode/grafana-api-token.txt); GB=https://calmcrab1962.grafana.net
  curl -sS -H "Authorization: Bearer $GT" "$GB/api/alertmanager/grafana/api/v2/alerts" | jq .
  curl -sS -H "Authorization: Bearer $GT" "$GB/api/prometheus/grafana/api/v1/rules?type=alert" \
    | jq '.data.groups[] | select(.name=="blinkut-worker") | .rules[] | {name,state,lastEvaluation}'
  ```
  Alert delivery was verified end-to-end (real firing test rule → email received,
  `docs/evidence/grafana-alerting-test.txt`). Grafana Cloud is Cloud Free (no card); the trial ends 10 Jan 2027 and
  falls back to Free caps with 14-day retention (`docs/evidence/grafana-cloud-free-plan.txt`).
- **Deploy / rollback:** `cd workers && npx wrangler deploy` (Node >= 22.19; tested 23.11.0). Rollback with
  `npx wrangler deployments list` + `npx wrangler rollback <id>`, then re-run `pnpm smoke`. Rotate
  `GRAFANA_INGEST_TOKEN` with `npx wrangler secret put GRAFANA_INGEST_TOKEN` if ever leaked.
- **Worker DLQ / replay:**
  ```bash
  curl -sS -H "x-internal-token: $TOK" "$BASE/internal/dlq?limit=100" | jq .
  curl -sS -X POST -H "x-internal-token: $TOK" "$BASE/internal/dlq/<id>/replay"
  curl -sS -H "x-internal-token: $TOK" "$BASE/internal/outbox?topic=inventory.events&limit=2000" | jq .
  pnpm worker:replay     # reset + replay outbox, assert byte-identical snapshot
  pnpm worker:dlq        # poison → DLQ → 422; valid seed → replay → idempotent re-replay
  ```
  DLQ records are retained for audit; poison records fail replay with `422 DLQ_REPLAY_FAILED`. Eval-only seed hooks:
  `POST /internal/eval/outbox` and `POST /internal/eval/dlq` (gated by `EVAL_MODE=true`).
- **Worker data:** state lives in the `BlinkutStore` Durable Object SQLite storage (5 GB Free). Reset one product with
  `POST /api/eval/setup`; there is no full-wipe endpoint (redeploying with a new class migration or `wrangler`
  storage tooling would be required — not needed for normal operations).
- **Worker incident demo:** `pnpm worker:mcp` creates a real order, sends a 40-request invalid-signature webhook burst,
  asks `diagnose_checkout_spike` (expects `webhook_invalid_signature`, high confidence), and exercises all five MCP
  tools. No secret swap is needed since the bad signatures are sent externally.

## Compose reference: health checks

```bash
curl -fsS http://localhost:8080/healthz                                   # edge: ok
for p in 53001 53002 53003 53004 53006; do curl -fsS http://localhost:$p/readyz; echo; done
curl -fsS http://localhost:53010/healthz                                  # ops-mcp HTTP
curl -fsS http://localhost:59093/-/ready                                  # Alertmanager
docker compose -f deploy/docker-compose.yml ps                            # all Up/healthy except topic-init Exited (0)
```

Grafana: `http://localhost:8080/grafana/` (dev `admin` / `blinkut-admin`; prod from `deploy/.env`). Prometheus targets:
`http://localhost:59090/targets`, rules/alerts at `http://localhost:59090/rules` and `/alerts`. Alertmanager:
`http://localhost:59093` (loopback). Loki: `http://localhost:53100`.

## Alerts & email

Prometheus evaluates 13 rules from `deploy/observability/alert-rules.yml` and sends firing/resolved alerts to
Alertmanager, which emails `ALERT_EMAIL_TO` (default `karandaduretwo@gmail.com`) through Gmail SMTP
(`smtp.gmail.com:587`, STARTTLS). Check loaded rules, active alerts and delivery config:

```bash
curl -fsS http://localhost:59090/api/v1/rules | jq '.data.groups[] | {name, rules: (.rules | length)}'
curl -fsS http://localhost:59090/api/v1/alerts | jq '.data.alerts'
curl -fsS http://localhost:59093/api/v2/status | jq '{config: .config.original, uptime: .uptime}'
docker logs blinkut-alertmanager-1 | tail -20       # "email alerts enabled -> ..." or "email disabled ... blackhole"
```

- Real delivery requires `ALERT_SMTP_PASSWORD` in `deploy/.env` set to a Google **App Password** for
  `ALERT_SMTP_USERNAME` (`karandaduretwo@gmail.com`) — never the normal account password. Without it, Alertmanager
  routes to `blackhole`: rules still evaluate and appear in Prometheus/Alertmanager, but no email is sent.
- After editing `deploy/.env`: recreate Alertmanager (`docker compose ... up -d --force-recreate alertmanager`).
- Local transport test (no real mail; needs host port 9093 free): `pnpm verify:alerts` → expects 12/12 checks.
  Live rule path evidence: `docs/evidence/alerting-live-rule.txt` (bad webhook signatures → rule fires in 30s → Alertmanager).
- Send a test alert (with the App Password configured; expect the email within ~20s, `group_wait` is 10s):

```bash
curl -fsS -X POST http://localhost:59093/api/v2/alerts -H 'content-type: application/json' \
  -d '[{"labels":{"alertname":"BlinkutTestEmail","severity":"warning","service":"checkout"},"annotations":{"summary":"Blinkut email test","description":"Delivery check"}}]'
```

- Alert catalogue: `BlinkutServiceDown` (scrape failing 1m), `BlinkutCheckoutErrorRateHigh` (>5% for 1m with traffic),
  `BlinkutCheckout5xx`, `BlinkutInventory5xx`, `BlinkutWebhookInvalidSignature` (critical, 30s),
  `BlinkutWebhookDependencyErrors`, `BlinkutPspWebhookRetries`, `BlinkutCircuitBreakerOpen`, `BlinkutReserveP95High`,
  `BlinkutRateLimitShedding`, `BlinkutOutboxBacklog`, `BlinkutOutboxLag`, `BlinkutDlqGrowth`. Resolved notifications are
  sent too (`send_resolved: true`), grouped by `alertname`/`service`/`job`, repeated every 4h while firing.

## Start / stop / logs

```bash
pnpm compose:up                                  # build + start (local)
pnpm compose:down                                # stop (keep volumes)
docker compose -f deploy/docker-compose.yml down -v   # stop and wipe all data (next start re-seeds demo)
pnpm compose:logs                                # follow logs
docker logs -f blinkut-checkout-1                # single service
docker compose -f deploy/docker-compose.yml restart checkout
```

Order of startup in Compose: postgres/redis/redpanda healthy → `topic-init` creates topics (one-shot) → services.
If topics are missing, run `pnpm init:topics` (or restart `topic-init`).

Standard local verification loop:

```bash
pnpm typecheck && pnpm test
pnpm smoke                                       # contract smoke, writes no long-lived state
pnpm e2e                                         # 76-check integration suite (~2 min), restores PSP defaults
pnpm verify:oversell -- --all
pnpm verify:alerts                               # Alertmanager email transport (local mock SMTP; no real mail)
```

## Incidents

### "Why did checkout errors spike at HH:MM?"

```bash
pnpm ops:diagnose -- --at "20:03"                # formatted report, IST by default
pnpm ops:diagnose -- --at "20:03" --json        # machine-readable
```

Or call the MCP tool `diagnose_checkout_spike` on `http://localhost:53010/mcp` (see [ai-ops.md](ai-ops.md)). Wait a
few seconds after an incident so Prometheus records a scrape. The report ranks signals (webhook invalid signature,
dependency errors, 5xx, 429 shedding, PSP delivery errors, inventory 5xx/429, DB waiters, outbox lag, DLQ, p95) and
lists Loki log groups and sample correlation IDs. Follow up with `get_order_trace` or `search_logs`.

Common causes and actions:

| Signal | Likely cause | Action |
|---|---|---|
| `webhook_invalid_signature` | `PAYMENT_WEBHOOK_SECRET` mismatch between checkout and PSP, or clock skew > 300s | Align secrets and redeploy the affected service (`docker compose up -d --force-recreate mock-psp` after fixing env). Verify clock with `timedatectl`. PSP retries pending webhooks; check unsettled orders. |
| `webhook_dependency_errors` / `inventory_5xx` | Inventory unavailable/slow | Check `inventory` /readyz, Postgres health, circuit breaker logs. Checkout returns `503` from webhook so PSP retries. |
| `checkout_psp_errors` | mock-psp down or returning errors | Check `mock-psp` /readyz and logs; circuit breaker opens after 5 failures for 5s. |
| `checkout_429` / `inventory_429` | Load shedding, bulkhead full, waiting room not entered | Expected under extreme spikes; clients honour `Retry-After`. Check `WAITING_ROOM_PRODUCTS` and admission token. Raise capacities only after checking DB. |
| `checkout_db_waiting` | Postgres pool saturation | Check slow queries/locks, `docker stats`, lower concurrency. |
| `outbox_lag` / `dlq` | Kafka/Redpanda issue or poison event | See DLQ section and Redpanda health. |
| `checkout_p95_latency` | PSP latency or lock contention | Check PSP delay config and hot-product lock wait. |

### Circuit breakers

Checkout has one breaker per dependency (`inventory`, `mock-psp`). After `DEPENDENCY_CIRCUIT_FAILURE_THRESHOLD` (5)
retryable/transport failures it opens for `DEPENDENCY_CIRCUIT_OPEN_MS` (5000 ms): calls fail fast with
`DependencyError` code `CIRCUIT_OPEN` (checkout returns `503` or webhook `503`). A single half-open probe closes the
breaker on success. Logs: `circuit breaker state change` warnings; metric
`circuit_breaker_transitions_total{service="checkout",dependency,state}`. No manual reset is needed; fixing the
dependency restores traffic within ~5s.

### Induced incident demo (safe, self-restoring)

```bash
pnpm incident:demo
```

Recreates `mock-psp` with a wrong webhook secret, places 40 orders, verifies checkout rejects signatures, runs MCP +
CLI diagnosis, restores `mock-psp`, confirms a new order succeeds and the error rate drains. Evidence is refreshed in
`docs/evidence/incident-diagnosis-run.txt`, `ai-ops-diagnosis.txt`, `ai-ops-mcp-diagnosis.json`. Use it to test
diagnosis without manual steps.

### Target a specific service log trace

```bash
node_modules/.bin/tsx apps/ops-mcp/src/cli.ts logs --query "<correlation_id>" --start -30m
node_modules/.bin/tsx apps/ops-mcp/src/cli.ts trace --order ord_...
# or Loki directly:
curl -sG http://localhost:53100/loki/api/v1/query_range --data-urlencode 'query={service="checkout"} |= "correlation_id"' --data-urlencode 'limit=20'
```

## Replay and DLQ

### List and replay the DLQ

```bash
pnpm dlq                                         # list DLQ messages on both DLQ topics
pnpm dlq -- --json                               # machine-readable
pnpm dlq -- --replay 0                           # republish record index 0 to its original topic
pnpm dlq -- --replay all                         # republish all records
```

DLQ records wrap `{original_topic, original_key, original_event, consumer, error, attempts, failed_at}` and are kept
for audit (7-day topic retention); replay only republishes, it does not delete. Consumers dedupe by event id and
stock version, so replaying a poison event is harmless (it is rejected again unless the payload is fixed before
replay).

Demo (poison + valid record, replay, idempotent re-replay): `pnpm dlq:demo` → `docs/evidence/dlq-demo.txt`.

### Rebuild the catalog projection from the event log

```bash
pnpm replay:catalog
```

The tool snapshots catalog via `GET /internal/snapshot`, calls `POST /internal/replay/reset`, reads `inventory.events`
from the earliest offset with a throwaway consumer group, applies each event through `POST /internal/replay/apply`
(3 attempts for transient failures; schema-invalid poison events are counted and skipped), re-snapshots and compares
normalized JSON. Expect `Projection identical to pre-replay snapshot: YES`. Note that catalog serves reads during
replay from a reset projection, so run during a quiet period or accept brief read-model emptiness. For a full rebuild
after data loss, use Postgres backups if events are older than Kafka's 7-day retention.

If replay adds a synthetic DLQ-demo fixture product (present in catalog, absent in inventory), `verify:oversell --all`
reports it as `SKIP catalog-only product` rather than failing.

### Chaos test

```bash
pnpm chaos
```

Stops `catalog`, then `notification`, then `checkout` containers mid-flow (using `docker compose stop/start`) and
asserts: inventory still reserves/confirms during a catalog outage; catalog catches up after restart; exactly one
notification per confirmed order when the worker restarts; checkout outage mid-saga settles when the PSP webhook is
retried; no oversell. It always restarts services and resets PSP defaults in `finally`. Evidence:
`docs/evidence/chaos.txt`.

## Eval reset / clean state

- Reset one product: `POST /api/eval/setup` with `{store_id, product_id, stock, users}` (eval mode) bumps the stock
  epoch and `stock_version`, releases old reservations with reason `EVAL_RESET`, seeds `on_hand` and emits
  `inventory.product.seeded.v1` (wins in the catalog projection). Response includes fresh user tokens and
  `catalog_synced`.
- Verify state: `GET /api/eval/state?store_id=...&product_id=...` and `pnpm verify:oversell -- --all`.
- Full wipe (local only): `docker compose -f deploy/docker-compose.yml down -v && pnpm compose:up`. The demo product
  `demo:flash-1` is seeded on inventory startup (see `apps/inventory/src/index.ts`).
- mock-psp test controls (internal, local):
  ```bash
  curl -sS http://localhost:53006/internal/test/config -H 'x-internal-token: dev-internal-token-change-me' \
    -H 'content-type: application/json' -d '{"force_outcome":"success","failure_rate":0,"min_delay_ms":250,"max_delay_ms":400}'
  ```
  Restore defaults when finished: `{"force_outcome":"random","failure_rate":0.15,"min_delay_ms":500,"max_delay_ms":3000}`.
  `e2e` and `incident:demo` restore these automatically.

## Backup & restore

Scripts use the running `postgres` container (`pg_dumpall` across all five databases):

```bash
deploy/scripts/backup.sh /var/backups/blinkut          # writes blinkut-<UTC>.sql.gz, keeps 14 days by default
# cron: 15 3 * * * BACKUP_DIR=/var/backups/blinkut /opt/blinkut/deploy/scripts/backup.sh >> /var/log/blinkut-backup.log 2>&1

deploy/scripts/restore.sh /var/backups/blinkut/blinkut-YYYYMMDDTHHMMSSZ.sql.gz
```

`restore.sh` stops application containers, pipes the dump into `psql -v ON_ERROR_STOP=1`, restarts apps and asks you
to verify `/healthz` + `pnpm smoke`. Copy backups off the VM (e.g., `rclone`/`scp`) for real disaster recovery.
Kafka retains events 7 days; Redis cache/rate-limit state is ephemeral and not backed up.

## Rollback

- **Application:** keep the previous git commit/image available; `git checkout <previous-sha>` then
  `docker compose ... up -d --build` (prod: `systemctl restart blinkut` or the compose command). Forward-only SQL
  migrations mean rolling back code past a migration requires restoring a backup from before the upgrade.
- **Config/secret mistake:** fix `deploy/.env` and `docker compose ... up -d --force-recreate <service>` (e.g.,
  `mock-psp` after aligning `PAYMENT_WEBHOOK_SECRET`/`MOCK_PSP_WEBHOOK_SECRET`).
- **Data corruption:** `restore.sh <last-good-dump>`, then replay/verify catalog projection if needed.
- **Emergency stop:** `docker compose -f deploy/docker-compose.yml down` (or `systemctl stop blinkut` in prod), leaving
  volumes intact for recovery.

## Scaling knobs (quick reference)

| Env | Default | Effect |
|---|---|---|
| `RESERVATION_TTL_SECONDS` | 30 | Hold time before expiry/release. |
| `PAYMENT_TIMEOUT_MS` | 20000 | Deadline for payment before the sweeper cancels at PSP. |
| `ORDER_SWEEP_INTERVAL_MS` | 1000 | Sweeper cadence (reservation expiry + order timeout). |
| `RESERVE_USER_CAPACITY` / `_REFILL_PER_SEC` | 50 / 10 | Per-user reserve token bucket. |
| `RESERVE_GLOBAL_CAPACITY` / `_REFILL_PER_SEC` | 5000 / 3000 | Global reserve token bucket. |
| `BULKHEAD_MAX_CONCURRENT` / `_MAX_QUEUE` / `_WAIT_TIMEOUT_MS` | 32 / 2000 / 2000 | Inventory bulkhead. |
| `CHECKOUT_*` capacity/refill/bulkhead | 50/10, 5000/3000, 128/2000/2500 | Checkout token buckets + bulkhead. |
| `WAITING_ROOM_PRODUCTS` | `demo:flash-1` | Comma-separated `store:product` gated by waiting room. |
| `WAITING_ROOM_BATCH_SIZE` / `LEASE_MS` / `MAX_QUEUE` | 100 / 1000 / 5000 | Waiting-room admission rate/limits. |
| `DEPENDENCY_CIRCUIT_FAILURE_THRESHOLD` / `_OPEN_MS` | 5 / 5000 | Checkout circuit breakers. |
| `CATALOG_CACHE_TTL_SECONDS` | 30 | Redis memory bound for immutable version keys. |
| `CONSUMER_MAX_ATTEMPTS` / `CONSUMER_RETRY_BACKOFF_MS` | 3 / 150 | Consumer retry/DLQ threshold. |
| `MOCK_PSP_FORCE_OUTCOME` / `FAILURE_RATE` / `MIN_DELAY_MS` / `MAX_DELAY_MS` | random / 0.15 / 500 / 3000 | PSP simulation (env at container creation; runtime override via internal test config). |
| `EVAL_MODE` | true | Enables `/api/eval/*` (keep true during evaluation). |

## Security notes

- Never commit `deploy/.env`. Rotate all `change-me` secrets before exposing the VM
  (`openssl rand -hex 32`). JWT secret changes invalidate eval-minted tokens.
- Keep `EVAL_MODE=true` only while evaluation needs seeding; disable otherwise.
- Only 80/443 are public in prod; DB/Redis/Kafka/Prometheus/Loki/Grafana/service ports bind `127.0.0.1`. Use SSH
  tunnels for Grafana/ops-mcp/Prometheus access, or expose Grafana via Caddy (`/grafana/`, it enforces login).
- `ops-mcp` HTTP has no auth; it binds loopback. Do not publish it.
- Webhook: rotate signing secrets by updating both sides; 300s tolerance requires NTP-synced clocks.
- Restrict SSH to keys, disable password login; keep host packages and Docker patched. See [deploy.md](deploy.md).
