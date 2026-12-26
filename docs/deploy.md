# Deployment

The tested deployment is Docker Compose on a single always-on Linux VM, with Caddy terminating HTTPS on 80/443.
Everything runs with `restart: unless-stopped` and is managed by a systemd unit so it comes back after reboot.

> **Current status:** local build and verification are complete; the public VM has **not** been provisioned yet
> (requires the user's cloud account/VM credentials and approval of any spend). This document is the exact procedure
> to go live once a VM is available. Helm/Kubernetes is **not** included/unverified.

## Cost options through 31 Jan 2027

The stack is one Compose project; from 27 Dec 2026 to 31 Jan 2027 is 36 days. Idle footprint measured locally with
`docker stats`: ~1.4–1.7 GB RAM total across 15 containers (plus the host), low CPU when idle. Recommended VM:
**2 vCPU, 4 GB RAM, 20+ GB disk** (2 GB may work but image builds and Postgres/Redpanda are tight).

| Option | Cost through 31 Jan 2027 | Notes |
|---|---|---|
| **Oracle Cloud Always Free** (recommended for $0) | **$0** | Always Free Ampere A1 (ARM, up to 4 OCPU/24 GB) or AMD micro; 200 GB block storage; no time limit. Credit card needed for identity verification (no charge). ARM capacity can be unavailable in some regions/home regions; pick an available region or fallback. Verify current Always Free terms at signup. |
| Google Cloud free e2-micro | $0 within free tier | Region-limited, 1 GB RAM (tight), 30 GB standard disk; fine for a small trial, may need swap. |
| AWS / Azure free tiers | $0 only during 12-month trial, then billed | micro instances ~1 GB RAM; watch disk/egress and expiry. |
| Low-cost paid VPS (Hetzner CX22/CPX11, DigitalOcean, Vultr, Linode, Contabo, etc.) | ≈ **$4–8 prorated** for 36 days (≈$3.50–$6/mo; 2 monthly cycles ≈ $8–12) | Simple, predictable, usually 2 GB RAM at the low end; choose 4 GB (~$7–12/mo → ~$9–15 for the window) if possible. |
| Domain | **$0** with `sslip.io` (`<ip-with-dashes>.sslip.io`) | Real domain optional (~$1–12/yr). Caddy gets Let's Encrypt certs for either. |
| Tunnel (Cloudflare/ngrok free) | $0 | **Not used for production** per requirements; only acceptable for temporary local demos, not a stable URL. |
| Local PC | electricity only | Not an always-on public URL unless you have a static IP + port forwarding + machine stays on; not recommended for the evaluation window. |

**Recommendation:** Oracle Cloud Always Free ARM VM (or a ~$4–6/month VPS) + `sslip.io` hostname + Caddy HTTPS = **$0
to ~$6 total** through 31 Jan 2027. Use a static public IP so the hostname does not change.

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
