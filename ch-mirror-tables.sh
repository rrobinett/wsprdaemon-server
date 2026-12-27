#!/bin/bash
#
# ch-mirror-tables.sh - keep exact copies of small ClickHouse tables from a peer WD server.
#
# For tables that ch-sync-peers cannot reconcile by time window: lookup/state tables whose
# old rows change, or whose time column is not named `time` (ch-sync-peers' per-hour copy
# assumes `time`). For each table: copy the peer's whole table into a staging table, check
# the row count against the peer, then swap it in atomically (EXCHANGE TABLES) and drop
# the old copy. A failed or mismatched copy leaves the current table untouched, and readers
# never see an empty table. optimize_on_insert=0 keeps rows the peer has not merged yet,
# so the staged count equals the peer count exactly.
#
# Written for backing up WD30's sigmondb and fleet databases onto WD10 and WD20. The local
# tables must already exist with the peer's schema (SHOW CREATE TABLE on the peer).
#
# Usage:
#   ch-mirror-tables [--daily] [db.table ...]
#     no tables given: TABLES from the config, or DAILY_TABLES with --daily
#   ch-mirror-tables --version | --help
#
# Config: /etc/wsprdaemon/ch-mirror-tables.conf (bash syntax):
#   PEER="wd30"               host to copy from; the script refuses to copy from itself
#   TABLES="db.t1 db.t2"      mirrored by ch-mirror-tables.timer (every 15 min)
#   DAILY_TABLES="db.big"     mirrored by ch-mirror-tables-daily.timer (once a day)
#
# Credentials come from /etc/wsprdaemon/clickhouse.conf (CLICKHOUSE_ROOT_ADMIN_*), as for
# ch-sync-peers; the same admin account must exist on the peer.

set -uo pipefail
VERSION="1.0.2"
CH_CONF="/etc/wsprdaemon/clickhouse.conf"
CONF="/etc/wsprdaemon/ch-mirror-tables.conf"
LOG="/var/log/wsprdaemon/ch-mirror-tables.log"
LOCK_DIR="/run/lock"
PEER=""
TABLES=""
DAILY_TABLES=""

DAILY=0
case "${1:-}" in
    --version) echo "ch-mirror-tables ${VERSION}"; exit 0 ;;
    --help|-h) sed -n '2,/^$/p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    --daily)   DAILY=1; shift ;;
esac

source "$CH_CONF"
[[ -f "$CONF" ]] && source "$CONF"
if (( $# > 0 )); then TABLES="$*"
elif (( DAILY )); then TABLES="$DAILY_TABLES"
fi
U="${CLICKHOUSE_ROOT_ADMIN_USER:?}"
P="${CLICKHOUSE_ROOT_ADMIN_PASSWORD:?}"

log() { echo "[$(date -u '+%F %T')] $*" | tee -a "$LOG"; }
ch()  { clickhouse-client --user "$U" --password "$P" --query "$1" </dev/null 2> >(sed "s/${P//\//\\/}/<pw>/g" >&2); }

SELF=$(hostname -s | tr '[:upper:]' '[:lower:]')
if [[ -z "$TABLES" ]]; then exit 0; fi
if [[ -z "$PEER" ]]; then log "ERROR: PEER is not set in $CONF"; exit 1; fi
if [[ "${PEER,,}" == "$SELF" ]]; then log "ERROR: PEER=$PEER is this host; refusing to mirror a table onto itself"; exit 1; fi

exec 9>"${LOCK_DIR}/ch-mirror-tables-$(echo "$TABLES" | md5sum | cut -c1-8).lock"
flock -n 9 || { log "another run with the same tables is active; exiting"; exit 0; }

T0=$(date +%s); rc=0; n_ok=0
for t in $TABLES; do
    db="${t%%.*}"; tb="${t#*.}"
    [[ "$t" =~ ^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$ ]] || { log "ERROR bad table name '$t'"; rc=1; continue; }
    stage="${db}.${tb}__mirror_new"
    rem="remote('${PEER}', ${db}.${tb}, '${U}', '${P}')"
    t1=$(date +%s)
    if ! ch "DROP TABLE IF EXISTS ${stage} SYNC" || ! ch "CREATE TABLE ${stage} AS ${t}"; then
        log "ERROR $t: cannot create staging table"; rc=1; continue
    fi
    if ! ch "INSERT INTO ${stage} SELECT * FROM ${rem} SETTINGS optimize_on_insert = 0"; then
        log "ERROR $t: copy from ${PEER} failed"; ch "DROP TABLE IF EXISTS ${stage} SYNC"; rc=1; continue
    fi
    pc=$(ch "SELECT count() FROM ${rem}"); sc=$(ch "SELECT count() FROM ${stage}")
    if [[ -z "$pc" || "$pc" != "$sc" ]]; then
        log "ERROR $t: ${PEER} has ${pc:-?} rows, staged ${sc:-?}; not swapped"; ch "DROP TABLE IF EXISTS ${stage} SYNC"; rc=1; continue
    fi
    if ch "EXCHANGE TABLES ${stage} AND ${t}"; then
        ch "DROP TABLE IF EXISTS ${stage} SYNC"
        log "OK $t <- ${PEER}: ${sc} rows ($(( $(date +%s) - t1 ))s)"; n_ok=$((n_ok+1))
    else
        log "ERROR $t: EXCHANGE failed"; ch "DROP TABLE IF EXISTS ${stage} SYNC"; rc=1
    fi
done
log "=== ch-mirror-tables v${VERSION} on ${SELF}: ${n_ok} of $(wc -w <<< "$TABLES") tables mirrored from ${PEER} in $(( $(date +%s) - T0 ))s"
exit $rc
