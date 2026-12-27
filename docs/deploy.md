# Deployment

**Live production deployment:** Cloudflare Workers Free + Grafana Cloud Free at
**https://blinkut-flash-sale.karandadureone.workers.dev** (no credit card anywhere; stable HTTPS through 31 Jan 2027).
The Docker Compose-on-a-VM procedure further down is the verified local/reference implementation and remains a
fallback; both implement the same API contract.

## Live deployment: Cloudflare Workers Free

| Endpoint | URL / value |
|---|---|
| Public API | `https://blinkut-flash-sale.karandadureone.workers.dev` (`/healthz`, `/readyz`, `/api/*`, `/metrics`) |
| AI ops MCP | `https://blinkut-flash-sale.karandadureone.workers.dev/mcp` |
| Internal API | same origin `/internal/*`, requires `X-Internal-Token` (default `dev-internal-token-change-me` in eval) |
| Cloudflare account | `karandadureone@gmail.com`, account ID `29ca47497793765e65a700141cef5996`, workers.dev subdomain `karandadureone` |
| Grafana Cloud | `https://calmcrab1962.grafana.net` (org `calmcrab1962`, stack `1980581`) |
| Dashboard | `https://calmcrab1962.grafana.net/d/blinkut-overview` |
| Alerts email | Grafana contact point `blinkut-email` → `karandaduretwo@gmail.com` |

### Why Cloudflare Workers

Oracle Cloud rejected the available debit card, and DigitalOcean/Hetzner/Azure/Vercel all require a card or payment;
the user has no usable card-required option. Cloudflare Workers Free needs only an email signup, exposes HTTPS on a
free `*.workers.dev` hostname, and its daily limits reset daily instead of pausing the project. Grafana Cloud Free also
requires no card.

### Architecture

- `workers/src/index.ts` is the Worker entry and alarm handler; all requests are dispatched to one SQLite-backed
  Durable Object `BlinkutStore` (binding `STORE`, class migration `new_sqlite_classes = ["BlinkutStore"]`) in
  `workers/src/engine.ts`/`schema.ts`. It holds stock/reservations, orders, webhooks, notifications, mock PSP,
  idempotency, catalog projection/cache, rate-limit buckets, circuit breakers, logs, metrics, outbox and DLQ.
- Domain modules mirror the Compose services with the same HTTP contract: `router.ts` (public + `/internal/*`),
  `inventory.ts`, `catalog.ts`, `checkout.ts`, `notifications.ts`, `psp.ts`, `ops.ts` (embedded MCP + `/metrics`),
  `dlq.ts`, `events.ts`, `telemetry.ts`, `repo.ts`, `util.ts`.
- Single-writer Durable Object transactions provide serializable inventory updates (zero oversell). Outbox rows are
  drained synchronously/through the alarm; the embedded mock PSP delivers signed webhooks through an internal fetch
  against the Worker's own `/api/payments/webhook` (raw body signed with `whsec_aiopen_r2_test`, 300s tolerance).
- Durable Object alarms wake at the earliest pending deadline (reservation expiry, payment timeout, PSP webhook retry,
  outbox flush, telemetry push; capped at 1h) — no continuous polling.
- Eval/mock-PSP test hooks (`POST /api/eval/setup`, `/internal/test/config`, `POST /internal/eval/*`) are gated by
  `EVAL_MODE=true` in `workers/wrangler.toml`.

### Deploy / update

Wrangler 4 requires Node >= 22.19; tested with Node 23.11.0.

```bash
export PATH=/home/karan/.nvm/versions/node/v23.11.0/bin:$PATH
cd workers
npx wrangler whoami            # account karandadureone@gmail.com
npx wrangler deploy            # builds + deploys Worker from wrangler.toml
```

The Grafana Cloud ingestion token is stored as a Wrangler secret (never in git):

```bash
cd workers
npx wrangler secret put GRAFANA_INGEST_TOKEN
```

Rollback: `npx wrangler deployments list`, then `npx wrangler rollback <deployment-id>` (or redeploy the previous
git commit). Verify after any deploy:

```bash
BASE=https://blinkut-flash-sale.karandadureone.workers.dev
curl -fsS $BASE/healthz && echo
curl -fsS $BASE/readyz && echo
curl -fsS $BASE/metrics | head
```

### Grafana Cloud telemetry, dashboard & alerts

The Durable Object pushes telemetry every 60 seconds (`GRAFANA_TELEMETRY_INTERVAL_SECONDS = "60"` in
`workers/wrangler.toml`) and on demand with `POST /internal/telemetry/flush` (`X-Internal-Token`):

- **OTLP metrics** → `https://otlp-gateway-prod-ap-south-1.grafana.net/otlp/v1/metrics` (basic auth user `1980581`,
  token `GRAFANA_INGEST_TOKEN`): cumulative counters/histograms from SQLite (`metric_totals`,
  `request_latency_totals`) plus outbox gauges. Series land in Prometheus datasource `grafanacloud-prom`.
- **Loki logs** → `https://logs-prod-028.grafana.net/loki/api/v1/push` (user `1938354`, same token): structured JSON
  logs labelled `{job="blinkut-worker",env="production",service,level}` and incrementally pushed using a stored cursor.
- **Dashboard:** `deploy/observability/grafana/dashboards/blinkut-cloud.json` imported as UID `blinkut-overview`
  (folder `Blinkut`, 31 panels: RED, checkout errors p95, saga transitions, webhooks, outbox lag/backlog, DLQ,
  cache, rate limit, waiting room, circuit breakers, logs).
- **Alert rules:** 12 rules in `deploy/observability/grafana/cloud-alert-rules.json` in folder `Blinkut` group
  `blinkut-worker` (`BlinkutCheckoutErrorRateHigh`, `BlinkutCheckout5xx`, `BlinkutInventory5xx`,
  `BlinkutWebhookInvalidSignature`, `BlinkutWebhookDependencyErrors`, `BlinkutPspWebhookRetries`,
  `BlinkutRateLimitShedding`, `BlinkutReserveP95High`, `BlinkutOutboxBacklog`, `BlinkutOutboxLag`,
  `BlinkutDlqGrowth`, `BlinkutTelemetryMissing`).
- **Notification policy / contact point:** default receiver `blinkut-email` (UID `eg8kan4ablr7ke`, email →
  `karandaduretwo@gmail.com`), `group_wait 10s`, `group_interval 1m`, `repeat_interval 4h`.
- **Alert verification:** a temporary `BlinkutAlertingTest` rule fired at 18:50:10Z, routed to `blinkut-email`, and
  the `[FIRING:1] BlinkutAlertingTest Blinkut (critical)` email arrived in `karandaduretwo@gmail.com`
  ([`evidence/grafana-alerting-test.txt`](evidence/grafana-alerting-test.txt)); the test rule was then deleted.
- **Plan:** Cloud Free ("Always Free ... No credit card required"). The 14-day unlimited trial ends 10 Jan 2027; no
  payment method was added, and the stack then continues on Cloud Free caps with 14-day retention
  ([`evidence/grafana-cloud-free-plan.txt`](evidence/grafana-cloud-free-plan.txt)).

Useful API checks (token from Grafana Cloud → Administration → Service accounts):

```bash
TOK=$(cat /tmp/opencode/grafana-api-token.txt)     # never commit tokens
BASE=https://calmcrab1962.grafana.net
curl -sS -H "Authorization: Bearer $TOK" "$BASE/api/dashboards/uid/blinkut-overview" | jq '.dashboard.title'
curl -sS -H "Authorization: Bearer $TOK" "$BASE/api/ruler/grafana/api/v1/rules" | jq '.Blinkut["blinkut-worker"] | length'
curl -sS -H "Authorization: Bearer $TOK" "$BASE/api/alertmanager/grafana/api/v2/alerts" | jq '[.[] | .labels.alertname]'
```

### Verify the live Worker

```bash
export PUBLIC_BASE_URL=https://blinkut-flash-sale.karandadureone.workers.dev
export OPS_MCP_URL=$PUBLIC_BASE_URL MOCK_PSP_URL=$PUBLIC_BASE_URL
pnpm smoke              # contract smoke
pnpm e2e                # 76-check suite
pnpm burst -- --users 100 --stock 10
pnpm verify:oversell -- --all
pnpm worker:replay      # outbox export → reset → apply → byte-identical snapshot
pnpm worker:dlq         # poison → DLQ → 422; valid replay; idempotent re-replay
pnpm worker:mcp         # invalid-signature burst → MCP diagnose_checkout_spike + companion tools
```

Latest public evidence is in [`docs/evidence/worker-*.txt`](evidence/) and summarized in
[`load-test-results.md`](load-test-results.md).

### Free-tier limits (reset daily, no card)

- Worker: 100,000 requests/day, 10 ms CPU/request, 128 MB memory, 50 subrequests/request.
- SQLite Durable Object: 100,000 requests/day, 13,000 GB-s/day, 5 GB storage.
- The Worker schedules alarms only for pending deadlines and telemetry every 60s; integration/verification suites
  consume a few thousand requests, so normal operation stays far below the daily caps. Limits reset daily rather
  than pausing the service.

---

## Reference deployment: Docker Compose on a VM

The tested **local/reference** deployment is Docker Compose on a single always-on Linux VM, with Caddy terminating
HTTPS on 80/443. Everything runs with `restart: unless-stopped` and is managed by a systemd unit so it comes back
after reboot. This path is not the public host (Oracle Cloud rejected the available card and paid hosts were ruled
out); it remains documented for local reproduction, portability evidence and a possible later fallback.
Helm/Kubernetes is **not** included/unverified.

### Cost options through 31 Jan 2027

The stack is one Compose project; from 27 Dec 2026 to 31 Jan 2027 is 36 days. Idle footprint measured locally with
`docker stats`: ~1.4–1.7 GB RAM total across 15 containers (plus the host), low CPU when idle. Recommended VM:
**2 vCPU, 4 GB RAM, 20+ GB disk** (2 GB may work but image builds and Postgres/Redpanda are tight).

| Option | Cost through 31 Jan 2027 | Notes |
|---|---|---|
| **Oracle Cloud Always Free** | **$0** | Credit card needed for identity verification; **not usable** (Oracle rejected the user's debit card). |
| Google Cloud free e2-micro | $0 within free tier | Billing card required; region-limited, 1 GB RAM (tight), 30 GB disk. |
| AWS / Azure free tiers | $0 only during 12-month trial, then billed | Card required; micro instances ~1 GB RAM; watch disk/egress and expiry. |
| Low-cost paid VPS (Hetzner CX22/CPX11, DigitalOcean, Vultr, Linode, Contabo, etc.) | ≈ **$4–8 prorated** for 36 days (≈$3.50–$6/mo; 2 monthly cycles ≈ $8–12) | Card/PayPal required; ruled out. |
| Domain | **$0** with `sslip.io` (`<ip-with-dashes>.sslip.io`) | Real domain optional (~$1–12/yr). Caddy gets Let's Encrypt certs for either. |
| **Cloudflare Workers Free + Grafana Cloud Free** (chosen) | **$0** | No credit card; free `*.workers.dev` HTTPS URL; daily limits reset. See the live deployment section above. |
| Tunnel (Cloudflare/ngrok free) | $0 | Not a stable production host; the Worker itself is the deployed service. |
| Local PC | electricity only | Not an always-on public URL unless you have a static IP + port forwarding + machine stays on. |

## 1. Provision the VM

1. Create an Ubuntu 22.04/24.04 LTS VM in your provider (e.g., Oracle Always Free). Use a **static/reserved public IP**.
2. Add your SSH public key (`~/.ssh/id_ed25519.pub` is already registered on GitHub as `karandadureone`; use the
   matching private key or add a new key to the VM).
3. Firewall/security list: allow inbound TCP **22** (ideally from your IP), **80**, **443** (and UDP 443 for HTTP/3,
   optional). Do **not** open 5432/6379/9092/5909x/53xxx — Compose binds them to `127.0.0.1` anyway.
4. On the VM install Docker Engine + Compose plugin and git:
   ```bash
   sudo apt-get update && sudo apt-get install -y ca-certificates curl git
   curl -fsSL https://get.docker.com | sudo sh
   sudo usermod -aG docker "$USER" && newgrp docker
   docker compose version   # needs v2.24+ for the !override tags in docker-compose.prod.yml
   ```
   Add swap on small (≤2 GB) VMs if needed (`fallocate -l 2G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile`).

## 2. Deploy the stack

```bash
# As the deploy user (e.g. ubuntu), in /opt/blinkut:
sudo mkdir -p /opt/blinkut && sudo chown "$USER":"$USER" /opt/blinkut
git clone git@github.com:karandadureone/blinkut-flash-sale.git /opt/blinkut   # or https://github.com/karandadureone/blinkut-flash-sale.git
cd /opt/blinkut
cp deploy/.env.production.example deploy/.env
```

Edit `deploy/.env`:

- `SITE_ADDRESS=<vm-public-ip-with-dashes>.sslip.io` (e.g. `203-0-113-10.sslip.io`) or your real domain.
- `ACME_EMAIL=<your email>` for Let's Encrypt expiry notices.
- Replace `JWT_SECRET`, `INTERNAL_TOKEN`, `ADMISSION_SECRET`, `GRAFANA_ADMIN_PASSWORD` with random values
  (`openssl rand -hex 32`).
- Keep `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` **and** `MOCK_PSP_WEBHOOK_SECRET=whsec_aiopen_r2_test` unless the
  evaluation contract changes; they must always match.
- Keep `EVAL_MODE=true` during the evaluation window.

Start with the production override (HTTPS Caddy on 80/443, Grafana root URL with HTTPS):

```bash
docker compose --env-file deploy/.env -f deploy/docker-compose.yml -f deploy/docker-compose.prod.yml up -d --build
docker compose --env-file deploy/.env -f deploy/docker-compose.yml -f deploy/docker-compose.prod.yml ps
curl -fsS https://$SITE_ADDRESS/healthz
```

First start builds the shared image (a few minutes), runs migrations, seeds `demo:flash-1`, creates topics, and Caddy
obtains certificates (needs DNS `sslip.io` → your IP and ports 80/443 reachable). Check `docker logs blinkut-caddy-1`.
The production override replaces Caddy's dev `:8080` mapping (and plain-HTTP config) with `80:80` and `443:443`,
mounts `Caddyfile.prod`, and serves `$SITE_ADDRESS` with automatic HTTPS. All other services remain loopback-only.

Make sure `SITE_ADDRESS` (and `ACME_EMAIL`) are passed to the Caddy container: `docker-compose.prod.yml` sets them
from the environment; `--env-file deploy/.env` makes variables available for interpolation. Verify with
`docker exec blinkut-caddy-1 env | grep -E 'SITE_ADDRESS|ACME_EMAIL'`.

## 3. Boot persistence (systemd)

```bash
sudo cp deploy/systemd/blinkut.service /etc/systemd/system/blinkut.service
sudo systemctl daemon-reload
sudo systemctl enable --now blinkut.service
systemctl status blinkut.service
```

The unit runs `docker compose --env-file /opt/blinkut/deploy/.env -f deploy/docker-compose.yml -f
deploy/docker-compose.prod.yml up -d --build --remove-orphans` at boot/start and `down` on stop. `Restart=...` is not
needed because containers use `restart: unless-stopped`; `ExecReload` re-applies builds.
If `docker` is not in systemd's PATH use `/usr/bin/docker` (edit `ExecStart/ExecStop/ExecReload` accordingly).

## 4. Verify the deployed URL

From the local workstation (raw host ports are not exposed publicly; public API and MCP checks go through the edge):

```bash
export PUBLIC_BASE_URL=https://$SITE_ADDRESS
export OPS_MCP_URL=... # MCP stays loopback on the VM; use an SSH tunnel for local tooling

# contract smoke against the public URL
pnpm smoke
# k6 small flash sale against the public URL (run wherever k6/docker is available)
docker run --rm -i --network host -e BASE_URL=https://$SITE_ADDRESS -e USERS=60 -e STOCK=10 \
  -v "$PWD/loadtest/k6:/scripts" grafana/k6:0.54.0 run /scripts/smoke.js
```

Over SSH on the VM, verify internal health and the ops tooling:

```bash
curl -fsS http://127.0.0.1:53010/healthz
curl -fsS http://127.0.0.1:53002/readyz
pnpm ops:diagnose -- --at "$(TZ=Asia/Kolkata date +%H:%M)"
pnpm verify:oversell -- --all
```

Grafana: `https://$SITE_ADDRESS/grafana/` (login from `deploy/.env`; anonymous access disabled). Prometheus/Loki/MCP
remain loopback: reach them via `ssh -L 59090:127.0.0.1:59090 -L 53100:127.0.0.1:53100 -L 53010:127.0.0.1:53010 <user>@<ip>`.
After deploying, rerun catalog-read/flash-sale k6 against the public URL and record the numbers in
[`load-test-results.md`](load-test-results.md) (the current results there are local).

## 5. Backups & operations

```bash
# manual backup
/opt/blinkut/deploy/scripts/backup.sh /var/backups/blinkut
# daily at 03:15 (crontab -e)
15 3 * * * BACKUP_DIR=/var/backups/blinkut /opt/blinkut/deploy/scripts/backup.sh >> /var/log/blinkut-backup.log 2>&1
# restore if ever needed
/opt/blinkut/deploy/scripts/restore.sh /var/backups/blinkut/blinkut-YYYYMMDDTHHMMSSZ.sql.gz
```

Copy dumps off-box periodically (e.g., `scp`, `rclone`, provider snapshots). Day-to-day procedures (DLQ, replay,
eval reset, incident diagnosis, rollback) are in [runbook.md](runbook.md).

## 6. Updates

```bash
cd /opt/blinkut && git pull --ff-only
docker compose --env-file deploy/.env -f deploy/docker-compose.yml -f deploy/docker-compose.prod.yml up -d --build
curl -fsS https://$SITE_ADDRESS/healthz && pnpm smoke
```

Roll back by checking out the previous commit and rerunning `up -d --build` (migrations are forward-only; restore a
backup if a migration must be undone). Keep the DB volumes (`pgdata`, `redpanda-data`, etc.) across rebuilds.

## Alerts (email)

Prometheus loads 13 alert rules from `deploy/observability/alert-rules.yml` and forwards firing/resolved alerts to
Alertmanager. Rules cover: a service down, checkout error rate > 5%, checkout 5xx, inventory 5xx, payment webhook
invalid signatures, webhook dependency errors, mock-psp webhook retries, circuit breaker open, reserve p95 > 1.5s,
load shedding (429s/waiting room/bulkhead), outbox backlog/lag, and DLQ growth.

Alertmanager emails them via Gmail SMTP:

| Setting | Default | Notes |
|---|---|---|
| `ALERT_EMAIL_TO` | `karandaduretwo@gmail.com` | Recipient |
| `ALERT_EMAIL_FROM` / `ALERT_SMTP_USERNAME` | `karandaduretwo@gmail.com` | Sender and SMTP login (must be the same Gmail account) |
| `ALERT_SMTP_SMARTHOST` | `smtp.gmail.com:587` | STARTTLS (`ALERT_SMTP_REQUIRE_TLS=true`) |
| `ALERT_SMTP_PASSWORD` | _(empty)_ | Gmail **App Password** — required for delivery |

To enable delivery on the VM, create a Google **App Password** for the sender account (Google Account → Security →
2-Step Verification → App passwords) and put it in `deploy/.env`:

```bash
ALERT_SMTP_PASSWORD=xxxx xxxx xxxx xxxx    # 16-char app password; do NOT use the normal account password
```

Then recreate Alertmanager:

```bash
docker compose --env-file deploy/.env -f deploy/docker-compose.yml -f deploy/docker-compose.prod.yml \
  up -d --force-recreate alertmanager
docker exec blinkut-alertmanager-1 wget -qO- http://127.0.0.1:9093/-/ready
```

The Compose entrypoint renders `/tmp/alertmanager/alertmanager.yml` from env on every start and logs
`email alerts enabled -> karandaduretwo@gmail.com via smtp.gmail.com:587`.

If `ALERT_SMTP_PASSWORD` is empty (local dev default), Alertmanager logs `email disabled` and routes to a `blackhole`
receiver: rules still evaluate and fire, alerts are visible at Prometheus `http://127.0.0.1:59090/alerts`, the
Alertmanager API/UI (`http://127.0.0.1:59093` locally; tunnel it over SSH in prod), and the Grafana dashboard, but no
mail is sent. Never commit `deploy/.env`; keep it mode `600`.

Local transport verification (no real mail is sent): `pnpm verify:alerts` launches a mock SMTP server plus the real
`prom/alertmanager` image and entrypoint, posts a test alert, and asserts SMTP AUTH and the rendered To/From/Subject/body
(evidence: [`docs/evidence/alerting-email-test.txt`](evidence/alerting-email-test.txt)). The live rule path was also
verified locally: invalid webhook signatures drove `BlinkutWebhookInvalidSignature` from pending to firing in 30s and
it arrived in Alertmanager ([`docs/evidence/alerting-live-rule.txt`](evidence/alerting-live-rule.txt)).

Once the VM is up and the App Password is set, send a real test email from the VM:

```bash
curl -fsS -X POST http://127.0.0.1:59093/api/v2/alerts -H 'content-type: application/json' \
  -d '[{"labels":{"alertname":"BlinkutTestEmail","severity":"warning","service":"checkout"},"annotations":{"summary":"Blinkut email test","description":"Delivery check from the deployed stack"}}]'
```

Check `karandaduretwo@gmail.com` (group_wait is 10s; if nothing arrives, inspect `docker logs blinkut-alertmanager-1`).

## Security hardening checklist

- [ ] Unique strong `JWT_SECRET`, `INTERNAL_TOKEN`, `ADMISSION_SECRET`, `GRAFANA_ADMIN_PASSWORD` in `deploy/.env`
      (file mode `600`); never commit it.
- [ ] `PAYMENT_WEBHOOK_SECRET` == `MOCK_PSP_WEBHOOK_SECRET`; change only with coordinated rotation.
- [ ] SSH: key-only auth (`PasswordAuthentication no`), firewall 22/80/443 only, unattended security updates.
- [ ] Confirm from outside only 22/80/443 are reachable; Grafana/MCP/Prometheus/Loki/DB ports must be loopback.
- [ ] HTTPS certificate issued for `SITE_ADDRESS`; HTTP redirects to HTTPS (Caddy automatic).
- [ ] Set `EVAL_MODE=false` only after evaluation no longer needs `/api/eval/*`.
- [ ] Backups scheduled and copied off-box; restore tested once.
- [ ] `ALERT_SMTP_PASSWORD` set to a Gmail App Password (not the account password) in `deploy/.env`; Alertmanager
      recreated and the test alert email received at `karandaduretwo@gmail.com`.
- [ ] `docker compose ... ps` healthy; Grafana dashboard shows metrics and logs; Prometheus `/rules` shows all 13
      alert rules loaded and `/alertmanagers` shows the Alertmanager target.

## Not included

- Helm charts / Kubernetes manifests: not provided because they could not be verified locally (`helm` is not
  installed and minikube was stopped). The Docker image, health endpoints, `/metrics`, and env-only config make the
  services portable to K8s later; treat Helm as unverified/absent.
