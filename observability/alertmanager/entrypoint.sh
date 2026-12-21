#!/bin/sh
# Render Alertmanager config from env so Coolify can supply a webhook without
# editing the checked-in YAML. Falls back to the null-receiver config.
set -eu
umask 077

TEMPLATE_SRC="${ALERTMANAGER_CONFIG_TEMPLATE:-/etc/alertmanager/alertmanager.yml}"
RENDERED="${ALERTMANAGER_CONFIG_RENDERED:-/tmp/alertmanager.rendered.yml}"
TELEGRAM_RECEIVER=0

if [ -n "${ALERTMANAGER_WEBHOOK_URL:-}" ]; then
  cat >"$RENDERED" <<EOF
global:
  resolve_timeout: 5m

route:
  receiver: default
  group_by: ["alertname", "severity"]
  group_wait: 30s
  group_interval: 5m
  repeat_interval: 4h
  routes:
    - matchers:
        - severity = "critical"
      receiver: default
      repeat_interval: 1h

receivers:
  - name: default
    webhook_configs:
      - url: '${ALERTMANAGER_WEBHOOK_URL}'
        send_resolved: true

inhibit_rules:
  - source_matchers:
      - severity = "critical"
    target_matchers:
      - severity = "warning"
    equal: ["alertname"]
EOF
elif [ -n "${ALERTMANAGER_SLACK_WEBHOOK_URL:-}" ]; then
  CHANNEL="${ALERTMANAGER_SLACK_CHANNEL:-#nostrmash-alerts}"
  cat >"$RENDERED" <<EOF
global:
  resolve_timeout: 5m

route:
  receiver: default
  group_by: ["alertname", "severity"]
  group_wait: 30s
  group_interval: 5m
  repeat_interval: 4h
  routes:
    - matchers:
        - severity = "critical"
      receiver: default
      repeat_interval: 1h

receivers:
  - name: default
    slack_configs:
      - api_url: '${ALERTMANAGER_SLACK_WEBHOOK_URL}'
        channel: '${CHANNEL}'
        send_resolved: true

inhibit_rules:
  - source_matchers:
      - severity = "critical"
    target_matchers:
      - severity = "warning"
    equal: ["alertname"]
EOF
elif [ -n "${ALERTMANAGER_TELEGRAM_BOT_TOKEN:-}" ] && [ -n "${ALERTMANAGER_TELEGRAM_CHAT_ID:-}" ]; then
  TELEGRAM_RECEIVER=1
  PARSE_MODE="${ALERTMANAGER_TELEGRAM_PARSE_MODE:-HTML}"
  cat >"$RENDERED" <<EOF
global:
  resolve_timeout: 5m

route:
  receiver: default
  group_by: ["alertname", "severity"]
  group_wait: 30s
  group_interval: 5m
  repeat_interval: 4h
  routes:
    - matchers:
        - severity = "critical"
      receiver: default
      repeat_interval: 1h
    - matchers:
        - severity = "warning"
        - alertname =~ "NostrMash(FallbackLatencyHigh|FallbackFailureRatioHigh|LocalMissRatioHigh)"
      receiver: default
      group_interval: 15m

receivers:
  - name: default
    telegram_configs:
      - bot_token: '${ALERTMANAGER_TELEGRAM_BOT_TOKEN}'
        chat_id: ${ALERTMANAGER_TELEGRAM_CHAT_ID}
        parse_mode: '${PARSE_MODE}'
        send_resolved: true
        message: |-
          {{ .Status | toUpper }}{{ if eq .Status "firing" }} 🔥{{ else }} ✅{{ end }}
          <b>{{ .GroupLabels.alertname }}</b>{{ with .GroupLabels.severity }} ({{ . }}){{ end }}
          {{- with .CommonAnnotations.summary }}
          {{ . }}
          {{- end }}
          {{- range .Alerts }}
          {{- \$scope := or .Labels.entity .Labels.surface .Labels.target .Labels.loop .Labels.check .Labels.operation .Labels.binary_role }}
          {{- if or \$scope .Annotations.observed .Annotations.volume (ne .Status \$.Status) }}
          {{ .Status | toUpper }}{{ with \$scope }} · {{ . }}{{ end }}{{ with .Annotations.observed }} · {{ . }}{{ end }}{{ with .Annotations.volume }} · {{ . }}{{ end }}
          {{- end }}
          {{- if and .Annotations.summary (ne .Annotations.summary \$.CommonAnnotations.summary) }}
          {{ .Annotations.summary }}
          {{- end }}
          {{- if and .Annotations.description (ne .Annotations.description \$.CommonAnnotations.description) }}
          {{ .Annotations.description }}
          {{- end }}
          {{- end }}
          {{- with .CommonAnnotations.description }}
          {{ . }}
          {{- end }}

inhibit_rules:
  - source_matchers:
      - severity = "critical"
    target_matchers:
      - severity = "warning"
    equal: ["alertname"]
EOF
elif [ -n "${ALERTMANAGER_SMTP_TO:-}" ] && [ -n "${ALERTMANAGER_SMTP_SMARTHOST:-}" ] && [ -n "${ALERTMANAGER_SMTP_FROM:-}" ]; then
  REQUIRE_TLS="${ALERTMANAGER_SMTP_REQUIRE_TLS:-true}"
  AUTH_USER="${ALERTMANAGER_SMTP_USERNAME:-}"
  AUTH_PASS="${ALERTMANAGER_SMTP_PASSWORD:-}"
  cat >"$RENDERED" <<EOF
global:
  resolve_timeout: 5m
  smtp_smarthost: '${ALERTMANAGER_SMTP_SMARTHOST}'
  smtp_from: '${ALERTMANAGER_SMTP_FROM}'
  smtp_auth_username: '${AUTH_USER}'
  smtp_auth_password: '${AUTH_PASS}'
  smtp_require_tls: ${REQUIRE_TLS}

route:
  receiver: default
  group_by: ["alertname", "severity"]
  group_wait: 30s
  group_interval: 5m
  repeat_interval: 4h
  routes:
    - matchers:
        - severity = "critical"
      receiver: default
      repeat_interval: 1h

receivers:
  - name: default
    email_configs:
      - to: '${ALERTMANAGER_SMTP_TO}'
        send_resolved: true

inhibit_rules:
  - source_matchers:
      - severity = "critical"
    target_matchers:
      - severity = "warning"
    equal: ["alertname"]
EOF
else
  cp "$TEMPLATE_SRC" "$RENDERED"
fi

if [ "$TELEGRAM_RECEIVER" -eq 1 ]; then
  exec /bin/sh /etc/alertmanager/telegram-log-filter.sh /bin/alertmanager --config.file="$RENDERED" --storage.path=/alertmanager "$@"
fi
exec /bin/alertmanager --config.file="$RENDERED" --storage.path=/alertmanager "$@"
