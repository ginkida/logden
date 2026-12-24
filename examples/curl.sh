#!/usr/bin/env bash
# Ship logs from anything — a single command.
set -euo pipefail

: "${LOG_TOKEN:?set LOG_TOKEN}"
ENDPOINT="${ENDPOINT:-http://localhost:8080}"
AUTH=(-H "Authorization: Bearer $LOG_TOKEN" -H "Content-Type: application/json")

# Only the gateway's 204 confirms acceptance. Bound both connection setup and
# the whole request so a scheduled smoke check cannot hang indefinitely.
post() {
  local status
  status=$(curl -sS --connect-timeout 5 --max-time 10 -o /dev/null \
    -w '%{http_code}' -X POST "${ENDPOINT%/}/logs" "${AUTH[@]}" "$@")
  if [ "$status" != 204 ]; then
    echo "logden: expected HTTP 204, received $status" >&2
    return 1
  fi
}

# single log
post -d '{"project":"billing-api","level":"error","message":"Payment gateway timeout","context":{"order_id":123}}'

# batch (JSON array)
post -d '[{"project":"web","message":"login"},{"project":"web","level":"warn","message":"slow query"}]'

# NDJSON
printf '%s\n%s' \
  '{"project":"api","level":"info","message":"request"}' \
  '{"project":"api","level":"error","message":"db down"}' \
  | post --data-binary @-

# gzip
printf '{"project":"cron","message":"nightly job done"}' \
  | gzip \
  | post -H "Content-Encoding: gzip" --data-binary @-

echo "sent."
