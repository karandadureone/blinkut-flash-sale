#!/usr/bin/env bash
# Restore a dump produced by deploy/scripts/backup.sh.
# Usage: deploy/scripts/restore.sh /var/backups/blinkut/blinkut-YYYYMMDDTHHMMSSZ.sql.gz
# Stops application containers first so no service writes while databases are dropped/recreated.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE_FILE="${COMPOSE_FILE:-$REPO_ROOT/deploy/docker-compose.yml}"
DUMP="${1:?usage: restore.sh <backup.sql.gz>}"
[ -f "$DUMP" ] || { echo "backup not found: $DUMP" >&2; exit 1; }

APPS=(caddy catalog inventory checkout mock-psp notification ops-mcp)
echo "stopping application services: ${APPS[*]}"
docker compose -f "$COMPOSE_FILE" stop "${APPS[@]}" >/dev/null

echo "restoring $DUMP into postgres..."
gunzip -c "$DUMP" | docker compose -f "$COMPOSE_FILE" exec -T postgres psql -U blinkut -d postgres -v ON_ERROR_STOP=1 >/dev/null

echo "restarting application services..."
docker compose -f "$COMPOSE_FILE" up -d "${APPS[@]}" >/dev/null
echo "restore complete. Verify with: curl -fsS http://127.0.0.1:8080/healthz && pnpm smoke"
