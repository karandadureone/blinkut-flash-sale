#!/bin/sh
# Renders the Alertmanager config from environment variables and starts Alertmanager.
#
# Email delivery is enabled only when ALERT_SMTP_PASSWORD is set to a non-placeholder value.
# Without it (local dev default), alerts are routed to a "blackhole" receiver so the stack stays
# quiet and no failed SMTP attempts are logged; rules still evaluate and are visible in Prometheus.
set -eu

OUT_DIR=/tmp/alertmanager
mkdir -p "$OUT_DIR"
OUT="$OUT_DIR/alertmanager.yml"

yaml_escape() {
  printf '%s' "$1" | sed "s/'/''/g"
}

SMTP_PASSWORD="${ALERT_SMTP_PASSWORD:-}"
if [ -n "$SMTP_PASSWORD" ] && [ "$SMTP_PASSWORD" != "change-me-gmail-app-password" ]; then
  RECEIVER=email
else
  RECEIVER=blackhole
fi

ALERT_EMAIL_TO="${ALERT_EMAIL_TO:-karandaduretwo@gmail.com}"
ALERT_EMAIL_FROM="${ALERT_EMAIL_FROM:-karandaduretwo@gmail.com}"
ALERT_SMTP_SMARTHOST="${ALERT_SMTP_SMARTHOST:-smtp.gmail.com:587}"
ALERT_SMTP_USERNAME="${ALERT_SMTP_USERNAME:-karandaduretwo@gmail.com}"
ALERT_SMTP_REQUIRE_TLS="${ALERT_SMTP_REQUIRE_TLS:-true}"

cat > "$OUT" <<EOF
global:
  resolve_timeout: 5m

route:
  group_by: ['alertname', 'service', 'job']
  group_wait: 10s
  group_interval: 1m
  repeat_interval: 4h
  receiver: '${RECEIVER}'

receivers:
EOF

if [ "$RECEIVER" = "email" ]; then
  cat >> "$OUT" <<EOF
  - name: 'email'
    email_configs:
      - to: '$(yaml_escape "$ALERT_EMAIL_TO")'
        from: '$(yaml_escape "$ALERT_EMAIL_FROM")'
        smarthost: '$(yaml_escape "$ALERT_SMTP_SMARTHOST")'
        auth_username: '$(yaml_escape "$ALERT_SMTP_USERNAME")'
        auth_password: '$(yaml_escape "$SMTP_PASSWORD")'
        require_tls: ${ALERT_SMTP_REQUIRE_TLS}
        send_resolved: true
        headers:
          Subject: '[Blinkut] {{ .GroupLabels.alertname }} ({{ .Status }})'
EOF
else
  cat >> "$OUT" <<EOF
  - name: 'blackhole'
EOF
fi

if [ -n "${ALERT_SMTP_PASSWORD:-}" ] && [ "$RECEIVER" = "blackhole" ]; then
  echo "alertmanager: ALERT_SMTP_PASSWORD is still the example placeholder; email disabled, routing alerts to blackhole" >&2
elif [ "$RECEIVER" = "email" ]; then
  echo "alertmanager: email alerts enabled -> ${ALERT_EMAIL_TO} via ${ALERT_SMTP_SMARTHOST}" >&2
else
  echo "alertmanager: ALERT_SMTP_PASSWORD not set; email disabled, routing alerts to blackhole (set it in deploy/.env to enable mail to ${ALERT_EMAIL_TO})" >&2
fi

exec /bin/alertmanager \
  --config.file="$OUT" \
  --storage.path=/alertmanager \
  --web.listen-address=:9093 \
  --cluster.listen-address=
