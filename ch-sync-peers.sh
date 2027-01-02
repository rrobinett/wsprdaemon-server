#!/bin/bash
#
# ch-sync-peers.sh - Reconcile ClickHouse tables with the peer WD servers.
#
# Every WD server ingests independently (wsprnet scraper, gateway uploads, and on
# WD10 the pskreporter loader).  Outages and scraper gaps leave each host with a
# slightly different set of rows.  This script makes the tables converge:
#
#   For each table and each peer, compare the number of distinct rows per hour
#   over a lookback window.  For every hour where the counts differ, pull from the
#   peer only the rows this host does not have (matched by a hash of the row's
#   identity), using ClickHouse's remote() table function.
#
# Row identity:
#   * ReplacingMergeTree tables on the peer: hash of the peer's ORDER BY key, i.e.
#     exactly what ReplacingMergeTree dedups on.  Rows whose non-key columns differ
#     between hosts (e.g. psk.spots.ingested_at) are the same row.
#   * Other engines (pskreporter.rx on WD10 was a plain MergeTree until 2026-12-28): hash of the full
#     row, so distinct rows with equal keys are all kept.
#   * If any of the peer's key columns does not exist in the local table (WD30's
#     pskreporter.rx key ends in a MATERIALIZED row_hash that WD10's table lacks),
#     the identity falls back to a hash of the full row over the columns both
#     tables share.  Before 1.0.5 the local count then failed unnoticed, the host
#     looked empty, and the whole chunk was copied again on every run.
#
# Copies are therefore idempotent and safe to repeat; the local tables are all
# ReplacingMergeTree, so anything copied twice collapses on merge.
#
# Usage:
#   ch-sync-peers [--dry-run] [--lookback HOURS] [--since 'YYYY-MM-DD [HH:MM:SS]']
#                 [--until 'YYYY-MM-DD [HH:MM:SS]']   (end of window; default now - CUTOFF_MINUTES)
#                 [--tables db.t1,db.t2] [--peers host1,host2] [--verbose]
#   ch-sync-peers --version | --help
#
# Config: /etc/wsprdaemon/ch-sync-peers.conf (bash syntax, all optional):
#   PEERS="wd10 wd20"             default: wd10 wd20 wd30 minus this host
#   TABLES="wspr.rx ..."          default: see below
#   LOOKBACK_HOURS=48             default window for a regular run
#   CUTOFF_MINUTES=20             ignore the most recent N minutes (still arriving)
#   CHUNK_HOURS=48                process long windows in slices of this many hours
#   declare -A TABLE_PEERS; TABLE_PEERS[pskreporter.rx]="wd10"
#                                 restrict a table to specific source peers
#
# Credentials come from /etc/wsprdaemon/clickhouse.conf (CLICKHOUSE_ROOT_ADMIN_*);
# the same admin account must exist on every peer.

set -uo pipefail

VERSION="1.0.8"
CONF="/etc/wsprdaemon/ch-sync-peers.conf"
CH_CONF="/etc/wsprdaemon/clickhouse.conf"
LOG="/var/log/wsprdaemon/ch-sync-peers.log"
LOCK_DIR="/run/lock"

ALL_HOSTS="wd10 wd20 wd30"
PEERS=""
TABLES="wspr.rx wsprdaemon.spots wsprdaemon.noise psk.spots pskreporter.rx psk.reporter wsprdaemon.wsprnet_reporter psk.software"
LOOKBACK_HOURS=48
CUTOFF_MINUTES=20
CHUNK_HOURS=48           # compare/copy at most this many hours per query batch (bounds memory on big tables)
declare -A TABLE_PEERS
TABLE_PEERS[pskreporter.rx]="wd10"

# Which column carries the row's time.  Default "time"; the reporter identity
# tables are keyed on when the declaration was made, not on a spot instant.
#
# ⛔ These two tables MUST be synced.  A station declares the identity it
# merges under once, in routing.json, and it is recorded on whichever server
# ingested that tar.  The pskreporter/wsprnet forwarders run under an elector,
# so the server that POSTS is not necessarily the one that INGESTED — an
# unsynced declaration means the forwarder reports under an identity the
# operator did not choose.  They are tiny: one row per receiver per distinct
# declaration, collapsed by ReplacingMergeTree.
#
# An active station rewrites its declaration on every flush, so a live site's
# identity is always inside the lookback window.  A silent station's ages out
# — which is harmless, because it has no spots to forward either.
# ⛔ Tables whose copied rows take THIS host's ingest time.  The wsprnet
# forwarder selects `proxy_upload = 1 AND ingested_at > watermark`, so
# ingested_at means "when this host received the row".  A peer's value is
# the PEER's receipt time -- or 0 on a peer whose ingest never sets it
# (wd10) -- and a row copied with it falls below the forwarder's
# watermark forever.  Live on wd30 2026-10-30: every AC0G/B4 spot after
# 14:00Z arrived only through this copy, carried ingested_at = 1970, and
# never reached wsprnet.  psk.spots is deliberately NOT listed: its rows
# reach this host from wd10's pskreporter loader too, and stamping them
# would hand the pskreporter forwarder rows it must never re-send.
STAMP_INGESTED_AT_TABLES="wsprdaemon.spots"

# select_cols <table> <cols>: the column list for the SELECT side of a
# copy.  For a table in STAMP_INGESTED_AT_TABLES, ingested_at becomes now().
select_cols() {
    local table="$1" cols="$2"
    case " ${STAMP_INGESTED_AT_TABLES} " in
        *" ${table} "*)
            echo "$cols" | sed -E 's/(^|, )ingested_at(, |$)/\1now() AS ingested_at\2/' ;;
        *) echo "$cols" ;;
    esac
}

# shared_cols <cols> <peer cols>: the columns of the first list that the second
# has too, in the first list's order.  Both are ", "-separated.  The servers are
# upgraded one at a time, so a new column exists here before it does on a peer;
# naming it in the peer's SELECT would fail every copy of that table.
shared_cols() {
    local c out=""
    local -a names
    IFS=',' read -ra names <<< "${1// /}"
    for c in "${names[@]}"; do
        case ",${2// /}," in *",${c},"*) out+="${out:+, }${c}" ;; esac
    done
    echo "$out"
}

declare -A TABLE_TIME_COL
TABLE_TIME_COL[psk.reporter]="updated_at"
TABLE_TIME_COL[psk.software]="updated_at"
TABLE_TIME_COL[wsprdaemon.wsprnet_reporter]="updated_at"

DRY_RUN=0
VERBOSE=0
SINCE=""
UNTIL=""
OPT_TABLES=""
OPT_PEERS=""

usage() {
    sed -n '2,/^$/p' "$0" | sed 's/^# \{0,1\}//'
}

while (( $# > 0 )); do
    case "$1" in
        --dry-run)  DRY_RUN=1; shift ;;
        --verbose|-v) VERBOSE=1; shift ;;
        --lookback) LOOKBACK_HOURS="${2:?--lookback needs HOURS}"; shift 2 ;;
        --since)    SINCE="${2:?--since needs a date}"; shift 2 ;;
        --until)    UNTIL="${2:?--until needs a date}"; shift 2 ;;
        --tables)   OPT_TABLES="${2:?--tables needs a list}"; shift 2 ;;
        --peers)    OPT_PEERS="${2:?--peers needs a list}"; shift 2 ;;
        --version)  echo "ch-sync-peers.sh v${VERSION}"; exit 0 ;;
        --help|-h)  usage; exit 0 ;;
        *) echo "ERROR: unknown option $1" >&2; usage; exit 1 ;;
    esac
done

[[ -f "$CH_CONF" ]] || { echo "ERROR: $CH_CONF not found" >&2; exit 1; }
# shellcheck disable=SC1090
source "$CH_CONF"
CH_USER="${CLICKHOUSE_ROOT_ADMIN_USER:?}"
CH_PASS="${CLICKHOUSE_ROOT_ADMIN_PASSWORD:?}"
# shellcheck disable=SC1090
[[ -f "$CONF" ]] && source "$CONF"

[[ "$LOOKBACK_HOURS" =~ ^[0-9]+$ ]] || { echo "ERROR: LOOKBACK_HOURS must be an integer" >&2; exit 1; }
[[ "$CUTOFF_MINUTES" =~ ^[0-9]+$ ]] || { echo "ERROR: CUTOFF_MINUTES must be an integer" >&2; exit 1; }
[[ "$CHUNK_HOURS" =~ ^[1-9][0-9]*$ ]] || { echo "ERROR: CHUNK_HOURS must be a positive integer" >&2; exit 1; }

SELF=$(hostname | tr 'A-Z' 'a-z')
if [[ -n "$OPT_PEERS" ]]; then
    PEERS="${OPT_PEERS//,/ }"
elif [[ -z "$PEERS" ]]; then
    PEERS=""
    for h in $ALL_HOSTS; do [[ "$h" == "$SELF" ]] || PEERS+="$h "; done
fi
[[ -n "$OPT_TABLES" ]] && TABLES="${OPT_TABLES//,/ }"

mkdir -p "$(dirname "$LOG")" 2>/dev/null
log() {
    local line
    line="[$(date -u '+%Y-%m-%d %H:%M:%S')] $*"
    echo "${line//$CH_PASS/<pw>}" | tee -a "$LOG"
}
vlog() { (( VERBOSE )) && log "$@"; return 0; }

# One lock per distinct table set, so a long one-off history copy of a single
# table does not block the regular timer runs for the other tables.
# A history copy whose --until ends before the regular runs' window (older than
# LOOKBACK_HOURS) also keys the lock on its window, so copies of different past
# months of the same table can run side by side.  Their windows must not overlap.
lock_key="$TABLES"
if [[ -n "$UNTIL" ]]; then
    _until_epoch=$(date -u -d "$UNTIL" +%s 2>/dev/null) || _until_epoch=""
    if [[ -n "$_until_epoch" ]] && (( _until_epoch < $(date -u +%s) - LOOKBACK_HOURS * 3600 - CUTOFF_MINUTES * 60 )); then
        lock_key="$TABLES|$SINCE|$UNTIL"
    fi
    unset _until_epoch
fi
LOCK_FILE="${LOCK_DIR}/ch-sync-peers-$(echo "$lock_key" | md5sum | cut -c1-8).lock"
exec 9>"$LOCK_FILE" || { echo "ERROR: cannot open $LOCK_FILE" >&2; exit 1; }
if ! flock -n 9; then
    log "SKIP: another ch-sync-peers run holds $LOCK_FILE"
    exit 0
fi

# ---------------------------------------------------------------------------
ch() {  # run a query locally; stdout = result, non-zero on error (stderr masked)
    clickhouse-client --user "$CH_USER" --password "$CH_PASS" \
        --max_execution_time 0 --receive_timeout 7200 --send_timeout 7200 \
        --query "$1" </dev/null 9>&- 2> >(sed "s/$CH_PASS/<pw>/g" >&2)
}
rem() {  # remote(peer, db.table) expression with credentials
    echo "remote('$1', $2, '$CH_USER', '$CH_PASS')"
}
sql_str() { echo "${1//\'/\\\'}"; }   # escape a string for a SQL literal

# Epoch bounds of the window, all in UTC seconds (timezone independent).
NOW_EPOCH=$(date -u +%s)
CUTOFF_EPOCH=$(( NOW_EPOCH - CUTOFF_MINUTES * 60 ))
CUTOFF_EPOCH=$(( CUTOFF_EPOCH - CUTOFF_EPOCH % 60 ))
if [[ -n "$UNTIL" ]]; then
    UNTIL_EPOCH=$(date -u -d "$UNTIL" +%s 2>/dev/null) || { echo "ERROR: cannot parse --until '$UNTIL'" >&2; exit 1; }
    # Only ever earlier than the usual cutoff: rows still arriving stay out.
    (( UNTIL_EPOCH < CUTOFF_EPOCH )) && CUTOFF_EPOCH=$UNTIL_EPOCH
fi
if [[ -n "$SINCE" ]]; then
    SINCE_EPOCH=$(date -u -d "$SINCE" +%s 2>/dev/null) || { echo "ERROR: cannot parse --since '$SINCE'" >&2; exit 1; }
else
    SINCE_EPOCH=$(( CUTOFF_EPOCH - LOOKBACK_HOURS * 3600 ))
fi
SINCE_EPOCH=$(( SINCE_EPOCH - SINCE_EPOCH % 3600 ))
(( SINCE_EPOCH < CUTOFF_EPOCH )) || { echo "ERROR: empty window" >&2; exit 1; }

log "=== ch-sync-peers v${VERSION} on ${SELF}: peers=[${PEERS% }] tables=[${TABLES}] window=$(date -u -d @$SINCE_EPOCH '+%F %T')..$(date -u -d @$CUTOFF_EPOCH '+%F %T') UTC$( (( DRY_RUN )) && echo ' DRY-RUN')"

T0=$(date +%s)
TOTAL_TABLES=0; TOTAL_HOURS=0; TOTAL_COPIES=0; TOTAL_ROWS=0; TOTAL_ERRORS=0

CHUNK_SECS=$(( CHUNK_HOURS * 3600 ))
N_CHUNKS=$(( (CUTOFF_EPOCH - SINCE_EPOCH + CHUNK_SECS - 1) / CHUNK_SECS ))
CHUNK_NO=0
for (( CH_SINCE = SINCE_EPOCH; CH_SINCE < CUTOFF_EPOCH; CH_SINCE += CHUNK_SECS )); do
CH_UNTIL=$(( CH_SINCE + CHUNK_SECS )); (( CH_UNTIL > CUTOFF_EPOCH )) && CH_UNTIL=$CUTOFF_EPOCH
CHUNK_NO=$((CHUNK_NO+1))
(( N_CHUNKS > 1 )) && vlog "--- chunk ${CHUNK_NO}/${N_CHUNKS}: $(date -u -d @$CH_SINCE '+%F %H:00')..$(date -u -d @$CH_UNTIL '+%F %H:%M') UTC"
for table in $TABLES; do
    db="${table%%.*}"; tbl="${table#*.}"
    [[ "$db" != "$table" && -n "$tbl" ]] || { log "ERROR: table must be db.name, got '$table'"; TOTAL_ERRORS=$((TOTAL_ERRORS+1)); continue; }

    # Local table: engine and insertable columns.
    local_engine=$(ch "SELECT engine FROM system.tables WHERE database = '$(sql_str "$db")' AND name = '$(sql_str "$tbl")'") || { TOTAL_ERRORS=$((TOTAL_ERRORS+1)); continue; }
    if [[ -z "$local_engine" ]]; then
        vlog "SKIP $table: not present locally"; continue
    fi
    local_cols=$(ch "SELECT arrayStringConcat(groupArray(name), ', ') FROM (SELECT name FROM system.columns WHERE database = '$(sql_str "$db")' AND table = '$(sql_str "$tbl")' AND default_kind NOT IN ('ALIAS','MATERIALIZED') ORDER BY position)") || { TOTAL_ERRORS=$((TOTAL_ERRORS+1)); continue; }
    (( CHUNK_NO == 1 )) && TOTAL_TABLES=$((TOTAL_TABLES+1))

    peers_for_table="${TABLE_PEERS[$table]:-$PEERS}"
    for peer in $peers_for_table; do
        [[ "$peer" == "$SELF" ]] && continue
        case " $PEERS " in *" $peer "*) ;; *) continue ;; esac   # honour --peers / PEERS

        # Peer table: engine + sorting key -> identity expression.
        meta=$(ch "SELECT engine, sorting_key FROM $(rem "$peer" system.tables) WHERE database = '$(sql_str "$db")' AND name = '$(sql_str "$tbl")' FORMAT TSV" 2>/tmp/ch-sync-peers.err.$$) || {
            log "ERROR $table <- $peer: cannot read peer metadata: $(head -c 300 /tmp/ch-sync-peers.err.$$ | tr '\n' ' ')"
            rm -f /tmp/ch-sync-peers.err.$$; TOTAL_ERRORS=$((TOTAL_ERRORS+1)); continue
        }
        rm -f /tmp/ch-sync-peers.err.$$
        if [[ -z "$meta" ]]; then vlog "SKIP $table <- $peer: not present on peer"; continue; fi
        peer_engine="${meta%%$'\t'*}"; peer_key="${meta#*$'\t'}"
        peer_cols=$(ch "SELECT arrayStringConcat(groupArray(name), ', ') FROM $(rem "$peer" system.columns) WHERE database = '$(sql_str "$db")' AND table = '$(sql_str "$tbl")'") || { log "ERROR $table <- $peer: cannot read peer columns"; TOTAL_ERRORS=$((TOTAL_ERRORS+1)); continue; }
        cols=$(shared_cols "$local_cols" "$peer_cols")
        [[ -n "$cols" ]] || { log "ERROR $table <- $peer: no columns in common"; TOTAL_ERRORS=$((TOTAL_ERRORS+1)); continue; }
        [[ "$cols" == "$local_cols" ]] || vlog "$table <- $peer: copying only the columns the peer has"
        scols=$(select_cols "$table" "$cols")
        # Full-row identity: an explicit column list, not *, so both sides hash
        # the same columns even when one table has extra ones.  Wrapped in
        # tuple() because cityHash64(a, b, ...) is NULL when any argument is
        # NULL: before 1.0.6 every row of a table with a NULL in a Nullable
        # column hashed to NULL, uniqExact counted 0 on both sides, and the
        # table was never copied (sigmondb.arrival, 2026-12-30).
        full_ident="cityHash64(tuple(${cols}))"
        if [[ "$peer_engine" == Replacing* && -n "$peer_key" ]]; then
            # Use the peer's sorting key as written if it evaluates against the
            # local table.  Asking ClickHouse instead of splitting on commas
            # keeps keys with expressions, e.g. intDiv(delay_ns, 1000), usable.
            if ch "SELECT cityHash64(${peer_key}) FROM ${table} LIMIT 0" >/dev/null 2>&1; then
                ident="cityHash64(${peer_key})"
            else
                vlog "$table <- $peer: peer key '$peer_key' not usable locally; identity = full row"
                ident="$full_ident"
            fi
        else
            ident="$full_ident"
        fi
        tcol="${TABLE_TIME_COL[$table]:-time}"
        where_win="${tcol} >= toDateTime(${CH_SINCE}) AND ${tcol} < toDateTime(${CH_UNTIL})"
        hour_expr="toUnixTimestamp(toStartOfHour(${tcol}, 'UTC'))"

        # Capture each result first: a failed query inside `< <(...)` is invisible
        # to the loop, and an empty lc means "copy the whole chunk".
        declare -A lc=() pc=()
        if ! lres=$(ch "SELECT ${hour_expr} AS h, uniqExact(${ident}) AS c FROM ${table} WHERE ${where_win} GROUP BY h FORMAT TSV" 2>/tmp/ch-sync-peers.err.$$); then
            log "ERROR $table: local hour counts failed: $(head -c 300 /tmp/ch-sync-peers.err.$$ | tr '\n' ' ')"
            rm -f /tmp/ch-sync-peers.err.$$; TOTAL_ERRORS=$((TOTAL_ERRORS+1)); unset lc pc; continue
        fi
        if ! pres=$(ch "SELECT ${hour_expr} AS h, uniqExact(${ident}) AS c FROM $(rem "$peer" "$table") WHERE ${where_win} GROUP BY h FORMAT TSV" 2>/tmp/ch-sync-peers.err.$$); then
            log "ERROR $table <- $peer: peer hour counts failed: $(head -c 300 /tmp/ch-sync-peers.err.$$ | tr '\n' ' ')"
            rm -f /tmp/ch-sync-peers.err.$$; TOTAL_ERRORS=$((TOTAL_ERRORS+1)); unset lc pc; continue
        fi
        rm -f /tmp/ch-sync-peers.err.$$
        while IFS=$'\t' read -r h c; do [[ -n "$h" ]] && lc[$h]=$c; done <<< "$lres"
        while IFS=$'\t' read -r h c; do [[ -n "$h" ]] && pc[$h]=$c; done <<< "$pres"

        hours=$(printf '%s\n' "${!lc[@]}" "${!pc[@]}" | sort -un)
        n_hours=0; n_copy=0; n_rows=0

        # Fast path: the peer has rows in this chunk and we have none at all
        # (initial history load). One INSERT for the whole chunk instead of one
        # per hour, so the peer scans its partition once instead of CHUNK_HOURS times.
        if (( ${#lc[@]} == 0 && ${#pc[@]} > 0 )); then
            p_total=0; for h in "${!pc[@]}"; do p_total=$((p_total + pc[$h])); done
            chunk_txt="$(date -u -d @$CH_SINCE '+%F %H:00')..$(date -u -d @$CH_UNTIL '+%F %H:%M')"
            n_hours=${#pc[@]}
            if (( DRY_RUN )); then
                log "WOULD COPY $table <- $peer whole chunk $chunk_txt local=0 peer=$p_total"
                n_copy=$n_hours; n_rows=$p_total
            else
                t1=$(date +%s)
                if ch "INSERT INTO ${table} (${cols}) SELECT ${scols} FROM $(rem "$peer" "$table") WHERE ${where_win}" >/dev/null 2>/tmp/ch-sync-peers.err.$$; then
                    after=$(ch "SELECT count() FROM ${table} WHERE ${where_win}" 2>/dev/null || echo "?")
                    log "COPY $table <- $peer whole chunk $chunk_txt local=0 peer=$p_total now=$after ($(( $(date +%s) - t1 ))s)"
                    n_copy=$n_hours; [[ "$after" =~ ^[0-9]+$ ]] && n_rows=$after
                else
                    log "ERROR $table <- $peer chunk $chunk_txt copy failed: $(head -c 300 /tmp/ch-sync-peers.err.$$ | tr '\n' ' ')"
                    TOTAL_ERRORS=$((TOTAL_ERRORS+1))
                fi
                rm -f /tmp/ch-sync-peers.err.$$
            fi
            hours=""
        fi
        for h in $hours; do
            n_hours=$((n_hours+1))
            l=${lc[$h]:-0}; p=${pc[$h]:-0}
            (( p == 0 || p == l )) && continue
            h_end=$(( h + 3600 )); (( h_end > CH_UNTIL )) && h_end=$CH_UNTIL
            hour_txt=$(date -u -d @$h '+%F %H:00')
            where_hour="time >= toDateTime(${h}) AND time < toDateTime(${h_end})"
            if (( DRY_RUN )); then
                if (( p > l )); then
                    log "WOULD COPY $table <- $peer $hour_txt local=$l peer=$p"
                    n_copy=$((n_copy+1)); n_rows=$((n_rows + p - l))
                else
                    vlog "WOULD CHECK $table <- $peer $hour_txt local=$l peer=$p (counts differ, peer smaller)"
                fi
                continue
            fi
            if (( l == 0 )); then
                q="INSERT INTO ${table} (${cols}) SELECT ${scols} FROM $(rem "$peer" "$table") WHERE ${where_hour}"
            else
                q="INSERT INTO ${table} (${cols}) SELECT ${scols} FROM $(rem "$peer" "$table") WHERE ${where_hour} AND ${ident} GLOBAL NOT IN (SELECT ${ident} FROM ${table} WHERE ${where_hour})"
            fi
            t1=$(date +%s)
            if ch "$q" >/dev/null 2>/tmp/ch-sync-peers.err.$$; then
                after=$(ch "SELECT uniqExact(${ident}) FROM ${table} WHERE ${where_hour}" 2>/dev/null || echo "?")
                if [[ "$after" =~ ^[0-9]+$ ]] && (( after > l )); then
                    log "COPY $table <- $peer $hour_txt local=$l peer=$p now=$after ($(( $(date +%s) - t1 ))s)"
                    n_copy=$((n_copy+1)); n_rows=$((n_rows + after - l))
                else
                    vlog "NOOP $table <- $peer $hour_txt local=$l peer=$p: peer had nothing we lack"
                fi
            else
                log "ERROR $table <- $peer $hour_txt copy failed: $(head -c 300 /tmp/ch-sync-peers.err.$$ | tr '\n' ' ')"
                TOTAL_ERRORS=$((TOTAL_ERRORS+1))
            fi
            rm -f /tmp/ch-sync-peers.err.$$
        done
        if (( n_copy > 0 || (VERBOSE && N_CHUNKS == 1) )); then
            log "$table <- $peer: $n_hours hours compared, $n_copy hours $( (( DRY_RUN )) && echo 'would be ' )copied, ~$n_rows rows added"
        fi
        TOTAL_HOURS=$((TOTAL_HOURS + n_hours)); TOTAL_COPIES=$((TOTAL_COPIES + n_copy)); TOTAL_ROWS=$((TOTAL_ROWS + n_rows))
        unset lc pc
    done
done
done

log "=== done in $(( $(date +%s) - T0 ))s: $TOTAL_TABLES tables, $TOTAL_HOURS hour-comparisons, $TOTAL_COPIES hours copied, ~$TOTAL_ROWS rows added, $TOTAL_ERRORS errors"
(( TOTAL_ERRORS == 0 ))
