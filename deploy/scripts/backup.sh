#!/usr/bin/env bash
# Daily logical backup of all Blinkut databases (catalog, inventory, checkout, notifications, psp).
# Usage: deploy/scripts/backup.sh [backup_dir]
# Cron/systemd-timer example:  15 3 * * * BACKUP_DIR=/var/backups/blinkut /opt/blinkut/deploy/scripts/backup.sh >> /var/log/blinkut-backup.log 2>&1
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE_FILE="${COMPOSE_FILE:-$REPO_ROOT/deploy/docker-compose.yml}"
BACKUP_DIR="${1:-${BACKUP_DIR:-/var/backups/blinkut}}"
KEEP_DAYS="${KEEP_DAYS:-14}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT="$BACKUP_DIR/blinkut-$STAMP.sql.gz"

umask 077
mkdir -p "$BACKUP_DIR"
# -T disables the pseudo-TTY so the SQL stream can be piped; --clean --if-exists makes restores repeatable.
docker compose -f "$COMPOSE_FILE" exec -T postgres pg_dumpall -U blinkut --clean --if-exists | gzip -9 > "$OUT.tmp"
mv "$OUT.tmp" "$OUT"
# Keep the last N days of dumps.
find "$BACKUP_DIR" -maxdepth 1 -name 'blinkut-*.sql.gz' -type f -mtime +"$KEEP_DAYS" -delete
echo "backup written: $OUT ($(du -h "$OUT" | cut -f1))"
