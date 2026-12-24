#!/usr/bin/env bash
# Daily backup of the logs.logs table via native BACKUP to the 'backups' disk
# (config.d/backup.xml). Run from the repo root; add it to cron, e.g.:
#   0 4 * * *  cd /opt/logden && ./deploy/backup.sh >> /var/log/logden-backup.log 2>&1
#
# NOTE: backups live in the ch-data volume. For real DR, copy them to another
# host (rsync the volume directory or push to object storage) — see the RSYNC line below.
#
# Tunables (environment):
#   RETAIN_DAYS     how long to keep local backups (default 7). Every backup is a
#                   FULL copy of the table on the SAME disk the database lives
#                   on, and a new one is written before the oldest is removed:
#                   plan for about (N + 3) x the table size + MIN_FREE_BYTES.
#   MIN_FREE_BYTES  extra free space to leave untouched (default 2 GiB, the same
#                   threshold as the ClickHouseDiskLow alert).
set -euo pipefail
cd "$(dirname "$0")/.."

RETAIN_DAYS=${RETAIN_DAYS:-7}
MIN_FREE_BYTES=${MIN_FREE_BYTES:-2147483648}

# Reject arithmetic expressions and malformed values before any rotation. Limit
# operands to 18 decimal digits so adding the table size and reserve cannot
# overflow Bash's signed 64-bit arithmetic. Leading zeroes are not octal input.
require_uint() {
  local value=${!1}
  if [[ ! "$value" =~ ^(0|[1-9][0-9]*)$ ]] || [ "${#value}" -gt 18 ]; then
    echo "ERROR: $1 must be a non-negative decimal integer (at most 18 digits, no leading zeroes)" >&2
    exit 2
  fi
}
require_uint RETAIN_DAYS
require_uint MIN_FREE_BYTES

STAMP=$(date -u +%Y%m%d-%H%M%S)
NAME="logs-${STAMP}.zip"

ch() { docker compose exec -T clickhouse "$@"; }

# Refuse rather than fill the disk: a full disk makes ClickHouse reject inserts,
# which costs more than a missed backup. Disk is the most likely exhaustion
# vector on a small VPS (see RUNBOOK), and these backups share the data volume.
TABLE_BYTES=$(ch clickhouse-client -q \
  "SELECT ifNull(sum(bytes_on_disk), 0) FROM system.parts WHERE database='logs' AND table='logs' AND active")
require_uint TABLE_BYTES
# %.0f avoids awk implementations whose %d saturates at a 32-bit integer.
AVAIL_BYTES=$(ch df -Pk /var/lib/clickhouse | awk 'NR==2 && $4 ~ /^[0-9]+$/ {printf "%.0f", $4 * 1024}')
require_uint AVAIL_BYTES
NEED_BYTES=$(( TABLE_BYTES + MIN_FREE_BYTES ))

if [ "${AVAIL_BYTES:-0}" -lt "$NEED_BYTES" ]; then
  echo "[$(date -u)] SKIPPED ${NAME}: need ${NEED_BYTES} bytes free (table ${TABLE_BYTES:-0} + reserve ${MIN_FREE_BYTES}), have ${AVAIL_BYTES:-0}" >&2
  echo "[$(date -u)] free space up (RUNBOOK: \"Backups are skipped\"), later runs will be skipped too; existing copies were preserved" >&2
  exit 1
fi

echo "[$(date -u)] backup ${NAME} (table ${TABLE_BYTES:-0} bytes, ${AVAIL_BYTES} free, keeping ${RETAIN_DAYS}d)"
ch clickhouse-client -q "BACKUP TABLE logs.logs TO Disk('backups', '${NAME}')"

# Rotate only after a replacement is confirmed. Otherwise a failed BACKUP (or
# a failed capacity check) could erase the last recoverable copy. Exclude the
# newly created archive even if this job took longer than the retention window.
if ! ch find /var/lib/clickhouse/backups -maxdepth 1 -type f -name 'logs-*.zip' ! -name "$NAME" -mtime "+${RETAIN_DAYS}" -delete; then
  echo "[$(date -u)] WARNING: rotation failed, old backups may be piling up" >&2
fi

# DR (uncomment and set the destination):
# RSYNC_DEST="user@backup-host:/srv/logden-backups/"
# docker run --rm -v logden_ch-data:/data -v "$HOME/.ssh:/root/.ssh:ro" \
#   instrumentisto/rsync-ssh rsync -az /data/backups/ "$RSYNC_DEST"

echo "[$(date -u)] done"
