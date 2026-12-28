#!/bin/bash
# ch-convert-pskreporter-rx-rmt.sh - turn a plain-MergeTree pskreporter.rx into
# the ReplacingMergeTree that WD20 and WD30 use.
#
# Why: WD10's pskreporter.rx was a plain MergeTree from when WD10 ran the
# pskreporter loader.  Duplicate rows (loader re-inserts, repeated copies) never
# collapsed there, so its counts ran ahead of WD30/WD20 and every copy into it had
# to be exactly right the first time.  The target schema adds a MATERIALIZED
# row_hash (hash of the full row) at the end of the sort key, so only exact
# duplicates collapse: two distinct reports with the same key both stay.
#
# Steps (each safe to re-run):
#   copy    create pskreporter.rx_rmt and fill it one month (partition) at a time
#           from rx, oldest first, skipping months that already hold rows.  The
#           months that are still being written to (any row in the last
#           RECENT_DAYS days) are left for "swap".  Runs with the sync timers on.
#   verify  for every month in rx_rmt, compare distinct rows: uniqExact(row_hash)
#           in rx_rmt against the same hash computed over rx.  Run before swap.
#   swap    stop ch-sync-peers.timer and ch-sync-peers-daily.timer and wait for a
#           running pass to finish, refuse if any INSERT into pskreporter.rx is
#           running, re-copy the recent months, verify them, EXCHANGE TABLES
#           rx <-> rx_rmt, start the timers again.  The old table is then rx_rmt.
#   status  engines, row counts and sizes of rx and rx_rmt.
#   drop    drop rx_rmt after a swap, only if it is the old plain MergeTree.
#
# Usage: ch-convert-pskreporter-rx-rmt.sh copy|verify|swap|status|drop
# Run it as root on the host whose table is converted (WD10, 2026-12-28).
# Credentials: CLICKHOUSE_ROOT_ADMIN_USER/PASSWORD from /etc/wsprdaemon/clickhouse.conf.

set -uo pipefail

VERSION="1.0.0"
CH_CONF="/etc/wsprdaemon/clickhouse.conf"
DB="pskreporter"
SRC="rx"
DST="rx_rmt"
RECENT_DAYS="${RECENT_DAYS:-35}"
TIMERS="ch-sync-peers.timer ch-sync-peers-daily.timer"
HASH_EXPR="cityHash64(time, band, mode, rx_sign, rx_lat, rx_lon, rx_loc, tx_sign, tx_lat, tx_lon, tx_loc, distance, azimuth, rx_azimuth, frequency, snr, version)"

log() { echo "[$(date -u '+%F %T')] $*"; }
die() { log "ERROR: $*"; exit 1; }

[[ -r "$CH_CONF" ]] || die "cannot read $CH_CONF (run as root)"
# shellcheck disable=SC1090
source "$CH_CONF"
CH() { clickhouse-client --user "$CLICKHOUSE_ROOT_ADMIN_USER" --password "$CLICKHOUSE_ROOT_ADMIN_PASSWORD" "$@"; }
q()  { CH -q "$1"; }

engine_of() { q "SELECT engine FROM system.tables WHERE database='$DB' AND name='$1'"; }

create_dst() {
    CH --multiquery <<SQL || die "cannot create $DB.$DST"
CREATE TABLE IF NOT EXISTS $DB.$DST
(
    \`time\` DateTime CODEC(Delta(4), ZSTD(1)),
    \`band\` Int16 CODEC(T64, ZSTD(1)),
    \`mode\` LowCardinality(String),
    \`rx_sign\` LowCardinality(String),
    \`rx_lat\` Float32 CODEC(Delta(4), ZSTD(1)),
    \`rx_lon\` Float32 CODEC(Delta(4), ZSTD(1)),
    \`rx_loc\` LowCardinality(String),
    \`tx_sign\` LowCardinality(String),
    \`tx_lat\` Float32 CODEC(Delta(4), ZSTD(1)),
    \`tx_lon\` Float32 CODEC(Delta(4), ZSTD(1)),
    \`tx_loc\` LowCardinality(String),
    \`distance\` UInt16 CODEC(T64, ZSTD(1)),
    \`azimuth\` UInt16 CODEC(T64, ZSTD(1)),
    \`rx_azimuth\` UInt16 CODEC(T64, ZSTD(1)),
    \`frequency\` UInt32 CODEC(T64, ZSTD(1)),
    \`snr\` Int8 CODEC(ZSTD(1)),
    \`version\` LowCardinality(String),
    \`row_hash\` UInt64 MATERIALIZED $HASH_EXPR
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(time)
ORDER BY (tx_loc, rx_loc, band, tx_sign, rx_sign, time, row_hash)
SETTINGS index_granularity = 8192
COMMENT 'Replica of pskreporter.rx (loader runs on WD30); kept in sync by ch-sync-peers. ReplacingMergeTree keyed on the full-row hash so only exact duplicates collapse.'
SQL
}

src_partitions()    { q "SELECT DISTINCT partition FROM system.parts WHERE database='$DB' AND table='$SRC' AND active ORDER BY partition"; }
recent_partitions() { q "SELECT DISTINCT toString(toYYYYMM(time)) FROM $DB.$SRC WHERE time >= now() - INTERVAL $RECENT_DAYS DAY ORDER BY 1"; }

copy_partition() {  # partition
    local p=$1 t0=$SECONDS
    CH --max_execution_time=0 --max_insert_threads=4 \
       -q "INSERT INTO $DB.$DST SELECT * FROM $DB.$SRC WHERE toYYYYMM(time) = $p" || die "copy of $p failed"
    log "copied $p: src=$(q "SELECT count() FROM $DB.$SRC WHERE toYYYYMM(time) = $p") dst=$(q "SELECT count() FROM $DB.$DST WHERE toYYYYMM(time) = $p") in $((SECONDS - t0))s"
}

verify_partition() {  # partition -> 0 if distinct rows match
    local p=$1 s d
    s=$(q "SELECT uniqExact($HASH_EXPR) FROM $DB.$SRC WHERE toYYYYMM(time) = $p") || return 1
    d=$(q "SELECT uniqExact(row_hash) FROM $DB.$DST WHERE toYYYYMM(time) = $p") || return 1
    if [[ "$s" == "$d" ]]; then log "verify $p: OK ($d distinct rows)"; return 0; fi
    log "verify $p: MISMATCH src=$s dst=$d"; return 1
}

check_src_is_plain() {
    local e; e=$(engine_of "$SRC")
    [[ "$e" == "MergeTree" ]] || die "$DB.$SRC is '$e', not a plain MergeTree; nothing to convert"
}

do_copy() {
    check_src_is_plain
    create_dst
    local recent p have
    recent=" $(recent_partitions | tr '\n' ' ') "
    for p in $(src_partitions); do
        case "$recent" in *" $p "*) log "skip $p (recent; copied by swap)"; continue;; esac
        have=$(q "SELECT count() FROM $DB.$DST WHERE toYYYYMM(time) = $p")
        [[ "$have" != "0" ]] && { log "skip $p (already $have rows)"; continue; }
        copy_partition "$p"
    done
    log "=== copy done; run verify, then swap"
}

do_verify() {
    [[ -n "$(engine_of "$DST")" ]] || die "$DB.$DST does not exist; run copy first"
    local recent p bad=0
    recent=" $(recent_partitions | tr '\n' ' ') "
    for p in $(src_partitions); do
        case "$recent" in *" $p "*) continue;; esac
        verify_partition "$p" || bad=$((bad + 1))
    done
    [[ $bad -eq 0 ]] || die "$bad month(s) differ; fix before swap (drop the month in $DST and re-run copy)"
    log "=== verify OK"
}

restore_timers() { systemctl start $TIMERS; log "timers started again: $TIMERS"; }

do_swap() {
    check_src_is_plain
    [[ "$(engine_of "$DST")" == "ReplacingMergeTree" ]] || die "$DB.$DST missing or not ReplacingMergeTree; run copy first"
    local p n
    for p in $(src_partitions); do
        n=$(q "SELECT count() FROM $DB.$DST WHERE toYYYYMM(time) = $p")
        [[ "$n" != "0" ]] || recent_partitions | grep -qx "$p" || die "month $p is not in $DST yet; run copy"
    done

    systemctl stop $TIMERS || die "cannot stop $TIMERS"
    trap restore_timers EXIT
    log "timers stopped; waiting for running sync passes"
    while systemctl is-active -q ch-sync-peers.service ch-sync-peers-daily.service; do sleep 10; done
    n=$(q "SELECT count() FROM system.processes WHERE query ILIKE 'INSERT INTO%$DB.$SRC%' OR query ILIKE 'INSERT INTO $SRC %'")
    [[ "$n" == "0" ]] || die "$n insert(s) into $DB.$SRC still running (a backfill?); stop them first"

    for p in $(recent_partitions); do
        q "ALTER TABLE $DB.$DST DROP PARTITION $p" || die "cannot drop $p in $DST"
        copy_partition "$p"
        verify_partition "$p" || die "recent month $p differs after copy; tables NOT swapped"
    done
    q "EXCHANGE TABLES $DB.$SRC AND $DB.$DST" || die "EXCHANGE TABLES failed; tables NOT swapped"
    log "=== swapped: $DB.$SRC is now $(engine_of "$SRC"); the old table is $DB.$DST ($(engine_of "$DST"))"
}

do_status() {
    local t
    for t in "$SRC" "$DST"; do
        q "SELECT '$t', any(engine), sum(rows), formatReadableSize(sum(bytes_on_disk)) FROM system.parts p
           JOIN system.tables s ON s.database = p.database AND s.name = p.table
           WHERE p.database='$DB' AND p.table='$t' AND p.active FORMAT TSV"
    done
}

do_drop() {
    [[ "$(engine_of "$SRC")" == "ReplacingMergeTree" ]] || die "$DB.$SRC is not converted yet; refusing to drop $DST"
    [[ "$(engine_of "$DST")" == "MergeTree" ]] || die "$DB.$DST is not the old plain MergeTree; refusing"
    q "DROP TABLE $DB.$DST" && log "dropped the old table $DB.$DST"
}

case "${1:-}" in
    copy)      do_copy ;;
    verify)    do_verify ;;
    swap)      do_swap ;;
    status)    do_status ;;
    drop)      do_drop ;;
    --version) echo "$VERSION" ;;
    *) sed -n '2,30p' "$0"; exit 1 ;;
esac
