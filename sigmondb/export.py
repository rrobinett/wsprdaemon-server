"""Daily Parquet export of sigmondb_public: one file per public table per UTC day, kept for good.

Decision 2d (design 2026-11-30, section 6).  The public tables keep the last 24 hours, or a
year of HFDL history; a modeller trains on months and years, and Rodland's pipeline reads
Parquet.  So wd30 writes each day to files under a directory nginx serves, and never deletes
them.

WHAT GOES OUT.  Only what sigmondb_public already publishes: the tables in publish.ALL_TABLES,
read from sigmondb_public with the columns publish.SCHEMAS names, and nothing else.  The privacy
rules therefore stay those of publish.py (receivers as grid6 centres, aircraft rounded to 0.1
degree, no ICAO address).  The export reads as public_web, the read-only account the anonymous
HTTP endpoint uses; it holds no write grant and no password.  The fleetboard tables that share
the database (fleet_board, fleet_alarms) stay out: they are not ionospheric data.  So does
iri_indices (NOT_EXPORTED): it carries CHAIN's IRI index files verbatim for stations to read,
and a permanent archive of a third party's files is a decision of its own, not made here.
station_status_latest (NOT_EXPORTED) is a live snapshot of who is up now; an archive of it
would hold one stale copy per day and nothing a page reads.

TWO KINDS OF TABLE, TWO MEANINGS OF "DAY".
  history (heard_path_hourly, heard_listen_hourly, ionosphere_hourly): the day file holds the
    rows whose hour_utc falls in that UTC day, [D, D + 1 d).  publish rebuilds a day while the
    day holding (now - lookback) still reaches it: for the HFDL tables (lookback 6 h, hourly
    runs) its last rebuild of day D is the run at D + 1 d + 05:00.  An upload that lands
    later never reaches the public table for D, so D's public rows stop changing then.  The
    export calls D FINAL once now >= D + 1 d + the table's lag, with lag = that table's
    lookback (publish.LOOKBACK_H) + 1 h: 7 h for the HFDL tables (FINAL_LAG_H), 25 h for
    ionosphere_hourly.  The hour covers the timer's randomized delay (5 min) and the publish
    run itself (30 s, at most 15 min).  It writes only final days.
  snapshot (every other table: replaced whole each hour, no history): no row says which day
    it belongs to (receivers, transmitters, trust ...), and a rolling 24 h window (heard,
    hfdl_heard) never holds one whole UTC day.  So a snapshot day file holds the table AS IT STOOD
    AT THE DAY'S END: the first publish build after D + 1 d 00:00.  The export takes it only
    while every row's built_at_utc lies at or after D + 1 d and the run falls inside
    SNAPSHOT_WINDOW_H of the day's end; a day missed then is missing for good, and the index
    says so by leaving it out and listing it under "snapshot_missed".  An empty table has no built_at to show; it is taken only when
    another table in the same run holds a build from after midnight, which proves publish has
    run since (a Persistent catch-up at 00:01, before publish, must not file yesterday's empty
    table as today's).

THE FILES.  <dir>/<table>/<table>_YYYY-MM-DD.parquet, written to a temporary name in the same
directory and renamed into place: a reader never sees half a file, and a re-run of a day
replaces its file whole.  The temporary sits in <dir>/.incoming, hidden from nginx.  ClickHouse
writes the Parquet itself (FORMAT Parquet, zstd), so the export adds no Python dependency.
ClickHouse streams the body after a 200, and a query that dies midway appends its error and
closes cleanly; so before the rename the export checks that the file starts and ends with PAR1
and that the server's X-ClickHouse-Summary reports the row count the table held.  Rows come
sorted, so a re-run of an unchanged day gives the same bytes, on the same ClickHouse version
(the writer stamps its version into the file).

THE INDEX.  <dir>/index.json lists every file the export has finished: rows, bytes, sha256,
the built_at_utc range, the hours present (history), when it was written, its revision and
the sha256 of each earlier revision.  A reader trusts
a day only when the index lists it; a file the index does not list (an interrupted run) is not
yet part of the record.  "hours" tells a day with gaps (a day the station listened for half
of, the first day of a series) from a full one.  The index is rewritten whole, the same way.

RUNS.  sigmondb-export.timer, hourly at :30, after publish's :00-:05.  Each run writes the
snapshot of the day just ended if it is still to do, and every final history day, from the
first day the table holds, that the index does not list yet.  --from and
--to re-export final history days by hand, after a publish --history-from backfill.  A
re-export never replaces a listed file with fewer rows unless --force (publish drops days after
365, so the archive may hold rows the table no longer does), refuses days before the table's
first, and an unchanged result (same sha256) leaves the index entry as it was; a changed one
bumps its revision and keeps the earlier sha256 in its history.

TABLES BUILT BY THEIR OWN JOBS (JOB_TABLES, 2026-12-02).  iono_model_hourly, iono_driver,
iono_cell_hourly, iono_source_hourly, iono_bandclock_hourly, meteor_spot,
reach_evidence_hourly and reach_model_hourly sit in
sigmondb_public beside publish's tables, kept by UTC day the same way (publish.replace_days),
but their own jobs build them, so publish.ALL_TABLES leaves them out.  The export takes them as
history tables: rows whose time (publish.HISTORY_TIME_COLUMN, else hour_utc) falls in the day.
Each job rebuilds a day for a while after it ends; the export waits until the last rebuild
(JOB_LAG_H, from each job's own window, plus 1 h for the run itself):
  iono_cell_hourly, iono_source_hourly, iono_bandclock_hourly: iono-cells recomputes the last
    6 completed hours at :25 (and yesterday whole at 03:25), so its last touch of day D is the
    run at D + 1 d + 05:25: lag 7 h.
  reach_evidence_hourly, reach_model_hourly: view-from-here (:40) plans its hours as iono-cells
    does, so day D's last touch is the run at D + 1 d + 05:40: lag 7 h.
  reach_score_daily: view-from-here scores day D at its first run at or after 06:00 UTC of
    D + 1 d (06:40), and tries again each hour until a run succeeds: lag 10 h, the 06:40 run
    plus 1 h, with three more hourly runs (07:40, 08:40, 09:40) to retry a failed one.  Its time column is a
    Date (`day`): the day's rows are those with day = D, and "hours" counts 1.
  iono_model_hourly: iono-model covers every hour from (current hour - 48 h), so day D last
    changes in the run at D + 2 d + 23:20: lag 49 h.
  meteor_spot: publish rebuilds the previous and current UTC day (24 h), as for
    ionosphere_hourly: lag 25 h.
  iono_driver: every 10 minutes the job rewrites a day whenever a source's file still covers it
    and differs: SWPC's files hold the last 7 days (Dst shifts as Kyoto revises it), GFZ's
    nowcast the last 30 (Kp and F10.7 stay preliminary there).  So the export waits out SWPC
    (lag 8 d + 1 h) and then RE-CHECKS the day while GFZ may still change it (SETTLE_H: 31 d
    + 1 h after the day's end).
A day written before its table settles carries "final": false and "settles_utc" in the index.
Each scheduled run re-exports such days; an unchanged file (same sha256) leaves the entry
alone, a changed one bumps its revision as any re-export does, and the first run past
settles_utc marks it final.  A day not yet final may shrink (a source dropped a value), since
the archive never promised its rows; a final day may not, without --force.  For every other
table SETTLE_H equals the lag, so its days go out final, once, as before.

A TABLE THAT TURNS FROM SNAPSHOT TO HISTORY (ionosphere_hourly, 2026-12-01; SUPERSEDES_SNAPSHOT
names the only such table).  A day of that table the index lists as a snapshot (its entry has no
"hours") counts as not yet done for the history export.
Once final, the history file replaces it at the same path as the next revision, and the
entry's history keeps the snapshot's sha256, rows and written_utc with "kind": "snapshot".
The history day supersedes the snapshot: the snapshot held the 24 h before the first build
after midnight (partial first and last hours), the history file the day's whole hours from the
same source.  The two windows differ by a few minutes at each end, and late uploads only add
rows, so the history file should hold about as many rows as the snapshot or more.  It may hold
fewer for another reason: a backfill resolves rows against today's registry (publish.py, TODAY'S
TARGETS), so a station or transmitter that lost its position since drops out.  So the export
logs both counts and refuses the swap when the history file holds under SUPERSEDE_MIN_RATIO
(90 %) of the snapshot's rows, unless --force: 10 % covers the window edges (one hour in 24 is
4 %) and the hour-to-hour noise in skywave paths, while a lost station costs a larger share.

A TABLE KEPT BY MONTH (MONTH_TABLES, 2026-12-03): reach_prediction_monthly, VOACAP's and P.533's
predictions for a typical day of each month, which view-from-here-predict publishes a month
whole (publish.replace_month).  A day file would repeat the month thirty times, so it goes out
as one file per month, <dir>/<table>/<table>_YYYY-MM.parquet, listed in the index under
"months" with rows, sets (station-model pairs), the built_at_utc range, sha256 and revision.
A month's sets arrive over one or more nightly runs (02:10 UTC; each run may take 12 h) and
carry the build time of the run that made them.  So the export writes a month once its newest
set is MONTH_QUIET_H (36 h) old: the next night's run has then had its 12 h to publish more.
Each run compares every month's rows and build times with the index; a month republished, or
filled further, goes out again as the next revision, and an unchanged one is left alone.
"""
import fcntl
import hashlib
import json
import os
from datetime import datetime, timezone

from sigmondb import iono_cells, iono_model, meteor, publish

DAY_S = 86400
DRIVER_SWPC_DAYS = 8      # SWPC's 7-day files still cover day D until D + 8 d
DRIVER_GFZ_DAYS = 31      # GFZ's 30-day nowcast still covers day D until about D + 31 d
DEFAULT_DIR = "/srv/wd_data/sigmondb-export"
DEFAULT_URL = "http://127.0.0.1:8123"
DEFAULT_USER = "public_web"
DATABASE = publish.DATABASE
# History tables built by their own jobs, not by publish(): the module docstring, TABLES
# BUILT BY THEIR OWN JOBS.  Each job's window sets its lag.
JOB_TABLES = ("iono_model_hourly", "iono_driver", "iono_cell_hourly", "iono_source_hourly",
              "iono_bandclock_hourly", "meteor_spot", "reach_evidence_hourly",
              "reach_model_hourly", "reach_score_daily")
HISTORY_TABLES = publish.HISTORY_TABLES + JOB_TABLES
NOT_EXPORTED = ("iri_indices", "station_status_latest")     # the module docstring, WHAT GOES OUT
SNAPSHOT_TABLES = tuple(t for t in publish.TABLES if t not in NOT_EXPORTED)
# Monthly tables (the module docstring, A TABLE KEPT BY MONTH): one file per month.
MONTH_TABLES = tuple(publish.MONTH_PARTITION_BY)
MONTH_QUIET_H = 36
EXPORT_TABLES = SNAPSHOT_TABLES + HISTORY_TABLES + MONTH_TABLES
FINAL_LAG_H = publish.HISTORY_LOOKBACK_H + 1      # the smallest lag of any history table
_CELLS_LAG_H = iono_cells.LOOKBACK_H + 1.0
SCORE_LAG_H = 10.0      # the module docstring, reach_score_daily
JOB_LAG_H = {"iono_cell_hourly": _CELLS_LAG_H, "iono_source_hourly": _CELLS_LAG_H,
             "iono_bandclock_hourly": _CELLS_LAG_H,
             "reach_evidence_hourly": _CELLS_LAG_H, "reach_model_hourly": _CELLS_LAG_H,
             "reach_score_daily": SCORE_LAG_H,
             "iono_model_hourly": iono_model.LOOKBACK_H + 1.0,
             "meteor_spot": meteor.LOOKBACK_H + 1.0,
             "iono_driver": DRIVER_SWPC_DAYS * 24 + 1.0}
# How long after a day's end its job may still change it, where that outlasts the lag.
SETTLE_H = {"iono_driver": DRIVER_GFZ_DAYS * 24 + 1.0}
SNAPSHOT_WINDOW_H = 6
SUPERSEDES_SNAPSHOT = ("ionosphere_hourly",)
SUPERSEDE_MIN_RATIO = 0.9
INDEX = "index.json"
INDEX_VERSION = 1


def day_start(t):
    return int(t) // DAY_S * DAY_S


def day_name(d):
    return datetime.fromtimestamp(int(d), timezone.utc).strftime("%Y-%m-%d")


def is_final(d, now, lag_h=FINAL_LAG_H):
    """History day d (its start, unix) is final once now >= d + 1 d + lag_h."""
    return now >= d + DAY_S + lag_h * 3600


def table_lag_h(table, lag_h=FINAL_LAG_H):
    """The lag after which a day of history table `table` goes out: its publish lookback
    plus 1 h (JOB_LAG_H for a table its own job builds), or lag_h when that is larger (a
    by-hand --lag-h only ever adds caution)."""
    own = JOB_LAG_H.get(table)
    if own is None:
        own = publish.LOOKBACK_H.get(table, publish.HISTORY_LOOKBACK_H) + 1.0
    return max(float(lag_h), own)


def table_settle_h(table, lag_h=FINAL_LAG_H):
    """The lag after which no job changes a day of `table` again: SETTLE_H, never under the
    table's lag."""
    return max(table_lag_h(table, lag_h), SETTLE_H.get(table, 0.0))


def last_final_day(now, lag_h=FINAL_LAG_H):
    """The start of the latest final history day at `now`."""
    return day_start(now - lag_h * 3600) - DAY_S


def snapshot_day(now, window_h=SNAPSHOT_WINDOW_H):
    """The day whose end-of-day snapshot a run at `now` may take, or None outside the window."""
    today = day_start(now)
    return today - DAY_S if now < today + window_h * 3600 else None


def file_rel(table, d):
    return "%s/%s_%s.parquet" % (table, table, day_name(d))


def _cols(table):
    return ", ".join("`%s`" % c for c, _ in publish.SCHEMAS[table])


def _is_datetime(table, col):
    return dict(publish.SCHEMAS[table])[col].startswith("DateTime")


def _is_date(table, col):
    return dict(publish.SCHEMAS[table])[col] == "Date"


def _time_col(table):
    """The column that dates a history table's rows: hour_utc, or `time` (iono_driver,
    meteor_spot), or `day` (reach_score_daily, a Date)."""
    return publish.HISTORY_TIME_COLUMN.get(table, "hour_utc")


def _unix(table, expr, col):
    """expr (an aggregate of col) as unix seconds: DateTime columns through toUInt32; the
    Float64 ones of publish's own tables unchanged, so their statements stay as they were."""
    if _is_date(table, col):
        return "toUInt32(toDateTime(%s, 'UTC'))" % expr
    return "toUInt32(%s)" % expr if _is_datetime(table, col) else expr


def _day_where(d, table):
    c = _time_col(table)
    if _is_date(table, c):
        return "%s = toDate('%s')" % (c, day_name(d))
    if _is_datetime(table, c):
        return "%s >= toDateTime(%d, 'UTC') AND %s < toDateTime(%d, 'UTC')" % (
            c, int(d), c, int(d) + DAY_S)
    return "%s >= %d AND %s < %d" % (c, int(d), c, int(d) + DAY_S)


def history_sql(table, d):
    """Day d of a history table, sorted on the table's own order.  A table whose own order
    leaves ties (meteor_spot: time alone) then sorts on every column, so a re-run of an
    unchanged day gives the same bytes; publish's own tables keep the statement they had."""
    order = publish.HISTORY_ORDER[table]
    if table in JOB_TABLES:
        order = "%s, %s" % (order, _cols(table))
    return "SELECT %s FROM %s.%s WHERE %s ORDER BY %s FORMAT Parquet" % (
        _cols(table), DATABASE, table, _day_where(d, table), order)


def history_state_sql(table, d):
    """[rows, distinct hours, first time, last time, first built_at, last built_at] of day d,
    times as unix seconds."""
    c = _time_col(table)
    hours = ("uniqExact(hour_utc)" if c == "hour_utc" else
             "uniqExact(toStartOfHour(toDateTime(%s, 'UTC')))" % c if _is_date(table, c) else
             "uniqExact(toStartOfHour(%s))" % c)
    return ("SELECT count(), %s, %s, %s, %s, %s FROM %s.%s WHERE %s FORMAT TSV"
            % (hours, _unix(table, "min(%s)" % c, c), _unix(table, "max(%s)" % c, c),
               _unix(table, "min(built_at_utc)", "built_at_utc"),
               _unix(table, "max(built_at_utc)", "built_at_utc"),
               DATABASE, table, _day_where(d, table)))


def snapshot_sql(table):
    """The whole snapshot table, sorted on every column.  The state check around it
    (snapshot_state_sql) proves it held one build, the one the index records."""
    return "SELECT %s FROM %s.%s ORDER BY %s FORMAT Parquet" % (
        _cols(table), DATABASE, table, _cols(table))


def snapshot_state_sql(table):
    return ("SELECT count(), min(built_at_utc), max(built_at_utc) FROM %s.%s FORMAT TSV"
            % (DATABASE, table))


def first_day_sql(table):
    c = _time_col(table)
    return "SELECT count(), %s FROM %s.%s FORMAT TSV" % (
        _unix(table, "min(%s)" % c, c), DATABASE, table)


def _tsv(text):
    """One TSV row of numbers; ClickHouse's \\N and nan read as None."""
    out = []
    for v in text.strip().split("\t"):
        f = float(v) if v not in ("\\N", "nan", "") else None
        out.append(None if f is None or f != f else f)
    return out


def month_file_rel(table, month):
    """month: 'YYYY-MM'."""
    return "%s/%s_%s.parquet" % (table, table, month)


def months_state_sql(table):
    """Each month the table holds: [month 'YYYY-MM-DD', rows, first built_at, last built_at]."""
    return ("SELECT toString(month), count(), toUInt32(min(built_at_utc)), "
            "toUInt32(max(built_at_utc)) FROM %s.%s GROUP BY month ORDER BY month FORMAT TSV"
            % (DATABASE, table))


def month_state_sql(table, month):
    """[rows, sets (station-model pairs), first built_at, last built_at] of one month."""
    return ("SELECT count(), uniqExact(station, model), toUInt32(min(built_at_utc)), "
            "toUInt32(max(built_at_utc)) FROM %s.%s WHERE month = toDate('%s-01') FORMAT TSV"
            % (DATABASE, table, month))


def month_sql(table, month):
    """One month, sorted on the table's order (unique per row: a re-run of an unchanged month
    gives the same bytes)."""
    return "SELECT %s FROM %s.%s WHERE month = toDate('%s-01') ORDER BY %s FORMAT Parquet" % (
        _cols(table), DATABASE, table, month, publish.MONTH_ORDER[table])


# --- files ----------------------------------------------------------------------------------

INCOMING = ".incoming"    # temporaries: hidden, so nginx neither lists nor serves them
MAGIC = b"PAR1"


class _Hashing:
    def __init__(self, f):
        self.f, self.h, self.n = f, hashlib.sha256(), 0

    def write(self, b):
        self.f.write(b)
        self.h.update(b)
        self.n += len(b)


def _fsync_dir(d):
    fd = os.open(d, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_atomic(path, fill, check=None, incoming=None):
    """Write path through a temporary file, then rename it into place and fsync the directory.
    The temporary goes in `incoming` (default: path's own directory), which must lie on the
    same filesystem.  fill(fileobj) writes the bytes and returns a result; check(tmp, result),
    when given, runs before the rename and raises to abandon the file.  Returns (bytes, sha256
    hex).  On any failure the old file stays and the temporary one goes."""
    d = os.path.dirname(path)
    os.makedirs(d, mode=0o755, exist_ok=True)
    tdir = incoming or d
    os.makedirs(tdir, mode=0o700, exist_ok=True)
    tmp = os.path.join(tdir, "%s.tmp.%d" % (os.path.basename(path), os.getpid()))
    try:
        with open(tmp, "wb") as f:
            hf = _Hashing(f)
            result = fill(hf)
            f.flush()
            os.fsync(f.fileno())
        if check is not None:
            check(tmp, result)
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
        _fsync_dir(d)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise
    return hf.n, hf.h.hexdigest()


def load_index(root):
    p = os.path.join(root, INDEX)
    try:
        with open(p, encoding="utf-8") as f:
            idx = json.load(f)
    except FileNotFoundError:
        idx = {}
    idx.setdefault("version", INDEX_VERSION)
    idx.setdefault("tables", {})
    return idx


def save_index(root, idx, now):
    idx["version"] = INDEX_VERSION
    idx["updated_utc"] = _iso(now)
    idx["final_lag_h"] = FINAL_LAG_H
    idx["final_lag_h_by_table"] = {t: table_lag_h(t) for t in HISTORY_TABLES}
    idx["settle_h_by_table"] = {t: table_settle_h(t) for t in HISTORY_TABLES
                                if table_settle_h(t) > table_lag_h(t)}
    idx["about"] = ("One Parquet file per sigmondb_public table per UTC day.  history: rows whose "
                    "hour_utc (or time) falls in the day, written once the table's job stops "
                    "rebuilding the day (final_lag_h_by_table).  snapshot: the table as the "
                    "first publish build after the day's end left it.  A day is part of the "
                    "record only when listed here; revision counts its rewrites and history "
                    "keeps each earlier sha256.  A day with final false may still change: its "
                    "job may revise it until settles_utc (settle_h_by_table), and each run "
                    "re-exports it until then.  month (reach_prediction_monthly): one file "
                    "per month under \"months\", written once its newest set is "
                    "month_quiet_h old, and again as the next revision when republished.")
    idx["month_quiet_h"] = MONTH_QUIET_H
    body = (json.dumps(idx, indent=1, sort_keys=True) + "\n").encode()
    write_atomic(os.path.join(root, INDEX), lambda f: f.write(body),
                 incoming=os.path.join(root, INCOMING))


def _iso(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _table_entry(idx, table, kind):
    t = idx["tables"].setdefault(table, {})
    t["kind"] = kind
    t["columns"] = [[c, typ] for c, typ in publish.SCHEMAS[table]]
    t.setdefault("days", {})
    return t


def _days(idx, table):
    return idx["tables"].get(table, {}).get("days", {})


# --- the export -----------------------------------------------------------------------------

class StateChanged(Exception):
    """The table changed while the export read it; the run discards that file."""


class BadFile(Exception):
    """The response is not one whole Parquet file of the expected rows."""


class Refused(Exception):
    """A by-hand re-export that would lose rows the archive holds."""


def verify(tmp, result, expected_rows):
    """Raise BadFile unless tmp starts and ends with PAR1 and the server's summary reports
    exactly expected_rows result rows.  A query that dies after the status line went out
    appends its exception text and closes cleanly: only these checks catch it."""
    size = os.path.getsize(tmp)
    with open(tmp, "rb") as f:
        head = f.read(4)
        f.seek(max(size - 4, 0))
        tail = f.read(4)
    if size < 8 or head != MAGIC or tail != MAGIC:
        raise BadFile("not a whole Parquet file (%d bytes)" % size)
    summary = (result or {}).get("summary") if isinstance(result, dict) else None
    if not summary or "result_rows" not in summary:
        raise BadFile("no X-ClickHouse-Summary result_rows")
    if int(summary["result_rows"]) != int(expected_rows):
        raise BadFile("server sent %s rows, expected %d" % (summary["result_rows"],
                                                             expected_rows))


def _is_snapshot_entry(e):
    """A day entry the snapshot export wrote: the history export always records "hours"."""
    return e is not None and "hours" not in e


def _supersedes(table, e):
    """Day entry e is a snapshot that history table `table` may replace."""
    return table in SUPERSEDES_SNAPSHOT and _is_snapshot_entry(e)


def _record(idx, table, kind, d, entry):
    """Put entry in the index as day d.  The same sha256 as the listed one changes nothing;
    a different one bumps revision and keeps the old sha256 in history.  Returns the entry
    the index holds, with "changed"."""
    days = _table_entry(idx, table, kind)["days"]
    old = days.get(day_name(d))
    if old is not None and old.get("sha256") == entry["sha256"]:
        return dict(old, changed=False)
    if old is None:
        entry["revision"], entry["history"] = 1, []
    else:
        entry["revision"] = int(old.get("revision", 1)) + 1
        prior = {k: old.get(k) for k in ("sha256", "rows", "written_utc")}
        if kind == "history" and _supersedes(table, old):
            prior["kind"] = "snapshot"
        entry["history"] = list(old.get("history", [])) + [prior]
    days[day_name(d)] = entry
    return dict(entry, changed=True)


def settles_at(table, d, lag_h=FINAL_LAG_H):
    """When no job changes day d of `table` again (unix)."""
    return int(d) + DAY_S + int(table_settle_h(table, lag_h) * 3600)


def export_history_day(ch, root, idx, table, d, now, force=False, out=None):
    """Write day d of a history table; returns its index entry.  A listed day not yet final
    may shrink: the archive never promised its rows."""
    before = _tsv(ch.run(history_state_sql(table, d)))
    rows = int(before[0])
    old = _days(idx, table).get(day_name(d))
    settled = now >= settles_at(table, d)
    if _supersedes(table, old):
        snap = int(old.get("rows", 0))
        if out is not None:
            out("%s %s: history replaces the snapshot: snapshot %d rows, history %d rows"
                % (table, day_name(d), snap, rows))
        if rows < SUPERSEDE_MIN_RATIO * snap and not force:
            raise Refused("%s %s: the history day holds %d rows, under %d %% of the snapshot's "
                          "%d; --force to replace" % (table, day_name(d), rows,
                                                      round(SUPERSEDE_MIN_RATIO * 100), snap))
    elif (old is not None and old.get("final", True) and rows < int(old.get("rows", 0))
          and not force):
        raise Refused("%s %s: the archive holds %d rows, the table %d; --force to replace"
                      % (table, day_name(d), int(old["rows"]), rows))

    def check(tmp, result):
        verify(tmp, result, rows)
        if _tsv(ch.run(history_state_sql(table, d))) != before:
            raise StateChanged("%s %s changed during the export" % (table, day_name(d)))
    path = os.path.join(root, file_rel(table, d))
    n_bytes, sha = write_atomic(path, lambda f: ch.run_to(history_sql(table, d), f), check,
                                os.path.join(root, INCOMING))
    _, hours, h0, h1, b0, b1 = before
    entry = {"file": file_rel(table, d), "rows": rows, "bytes": n_bytes, "sha256": sha,
             "hours": int(hours or 0), "first_hour_utc": h0 if rows else None,
             "last_hour_utc": h1 if rows else None,
             "built_at_utc": [b0, b1] if rows else None, "final": settled,
             "written_utc": _iso(now)}
    if not settled:
        entry["settles_utc"] = _iso(settles_at(table, d))
    got = _record(idx, table, "history", d, entry)
    if settled and not got["changed"]:
        # the same bytes, now past the day's settling: the entry becomes final in place
        e = _days(idx, table)[day_name(d)]
        if not e.get("final", True):
            e["final"] = True
            e.pop("settles_utc", None)
            got = dict(e, changed=False)
    return got


def built_after(state, d):
    """A snapshot state [rows, min built_at, max built_at] holds one build from after day d."""
    rows, b0, b1 = state
    return bool(rows) and b0 == b1 and b0 >= d + DAY_S


def export_snapshot(ch, root, idx, table, d, now, build_seen=False):
    """Write the end-of-day snapshot of day d; returns its entry, or None when the table does
    not yet hold a build from after the day's end (the next run retries).  An empty table
    carries no built_at, so it counts only when build_seen: another table read in this run
    already holds a build from after the day's end, proof that publish has run since."""
    state = _tsv(ch.run(snapshot_state_sql(table)))
    rows, b0, b1 = state
    if rows and not built_after(state, d):
        return None   # an older build, or two builds at once: not this day's end
    if not rows and not build_seen:
        return None   # empty, and no sign yet that publish has run since midnight

    def check(tmp, result):
        verify(tmp, result, rows)
        if _tsv(ch.run(snapshot_state_sql(table))) != state:
            raise StateChanged("%s %s changed during the export" % (table, day_name(d)))
    path = os.path.join(root, file_rel(table, d))
    n_bytes, sha = write_atomic(path, lambda f: ch.run_to(snapshot_sql(table), f), check,
                                os.path.join(root, INCOMING))
    entry = {"file": file_rel(table, d), "rows": int(rows), "bytes": n_bytes, "sha256": sha,
             "built_at_utc": [b0, b1] if rows else None, "final": True,
             "written_utc": _iso(now)}
    return _record(idx, table, "snapshot", d, entry)


def _months(idx, table):
    return idx["tables"].get(table, {}).get("months", {})


def months_due(ch, idx, table, now):
    """The months ('YYYY-MM') to write: those whose newest set is MONTH_QUIET_H old and whose
    rows or build times differ from the index's entry (or that it lacks)."""
    if ch.run("EXISTS TABLE %s.%s" % (DATABASE, table)).strip() != "1":
        return []      # view-from-here-predict has not published it yet
    out = []
    for line in ch.run(months_state_sql(table)).splitlines():
        f = line.split("\t")
        if len(f) != 4:
            continue
        month, rows, b0, b1 = f[0][:7], int(f[1]), int(f[2]), int(f[3])
        if now < b1 + MONTH_QUIET_H * 3600:
            continue
        e = _months(idx, table).get(month)
        if e is None or (e.get("rows"), e.get("built_at_utc")) != (rows, [b0, b1]):
            out.append(month)
    return out


def export_month(ch, root, idx, table, month, now):
    """Write one month of a monthly table; returns its index entry."""
    def state():
        f = ch.run(month_state_sql(table, month)).strip().split("\t")
        return [int(x) for x in f]
    before = state()
    rows, sets, b0, b1 = before

    def check(tmp, result):
        verify(tmp, result, rows)
        if state() != before:
            raise StateChanged("%s %s changed during the export" % (table, month))
    rel = month_file_rel(table, month)
    n_bytes, sha = write_atomic(os.path.join(root, rel),
                                lambda f: ch.run_to(month_sql(table, month), f), check,
                                os.path.join(root, INCOMING))
    entry = {"file": rel, "rows": rows, "sets": sets, "bytes": n_bytes, "sha256": sha,
             "built_at_utc": [b0, b1] if rows else None, "final": True,
             "written_utc": _iso(now)}
    t = idx["tables"].setdefault(table, {})
    t["kind"] = "month"
    t["columns"] = [[c, typ] for c, typ in publish.SCHEMAS[table]]
    months = t.setdefault("months", {})
    old = months.get(month)
    if old is not None and old.get("sha256") == sha:
        old.update(rows=rows, built_at_utc=entry["built_at_utc"])
        return dict(old, changed=False)
    if old is None:
        entry["revision"], entry["history"] = 1, []
    else:
        entry["revision"] = int(old.get("revision", 1)) + 1
        entry["history"] = list(old.get("history", [])) + [
            {k: old.get(k) for k in ("sha256", "rows", "written_utc")}]
    months[month] = entry
    return dict(entry, changed=True)


class NoTable(Exception):
    """The table does not exist on the host yet (its job has not made it)."""


def _first_day(ch, table, missing_ok=True):
    """The first day a history table holds, or None (no rows; or no table yet, unless
    missing_ok is false, when NoTable says so)."""
    if ch.run("EXISTS TABLE %s.%s" % (DATABASE, table)).strip() != "1":
        if missing_ok:
            return None   # publish, or the table's own job, has not made it yet
        raise NoTable(table)
    n, first = _tsv(ch.run(first_day_sql(table)))
    return day_start(first) if n else None


def _day_of_name(name):
    return int(datetime.strptime(name, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())


def recheck_days_due(idx, table):
    """The listed history days not yet final: the table's job may have changed them since
    they went out (the module docstring, TABLES BUILT BY THEIR OWN JOBS)."""
    return [_day_of_name(k) for k, e in sorted(_days(idx, table).items())
            if not e.get("final", True) and "hours" in e]


def history_days_due(ch, idx, table, now, lag_h=FINAL_LAG_H):
    """Every final day of a history table, from the first day the table holds, that the index
    does not list yet: a day a failed run missed comes round again on the next one."""
    first = _first_day(ch, table)
    if first is None:
        return []
    done = {k for k, e in _days(idx, table).items() if not _supersedes(table, e)}
    return [d for d in range(first, last_final_day(now, table_lag_h(table, lag_h)) + DAY_S,
                             DAY_S)
            if day_name(d) not in done]


def run(ch, root, now, days=None, lag_h=FINAL_LAG_H, out=print, force=False):
    """One export run.  days=None: the snapshot due and every history day due; else exactly
    those history days (day starts), each of which must be final and must not lie before the
    table's first day.  Returns the failures as (table, day, message); a failure never stops
    the next file.  A run that finds another holding the lock logs it and returns []."""
    if lag_h < FINAL_LAG_H:
        raise ValueError("--lag-h %g is under %g h: publish may still rebuild those days"
                         % (lag_h, FINAL_LAG_H))
    if days is not None:
        early = [day_name(d) for d in days if not is_final(d, now, lag_h)]
        if early:
            raise ValueError("not final yet (lag %g h): %s" % (lag_h, " ".join(early)))
    os.makedirs(root, mode=0o755, exist_ok=True)
    with open(os.path.join(root, ".lock"), "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            out("export: another run holds %s/.lock; nothing done" % root)
            return []
        inc = os.path.join(root, INCOMING)
        if os.path.isdir(inc):   # we hold the lock: anything here is a killed run's
            for name in os.listdir(inc):
                try:
                    os.unlink(os.path.join(inc, name))
                    out("export: removed stale %s/%s" % (INCOMING, name))
                except OSError as e:
                    out("export: could not remove stale %s/%s: %s" % (INCOMING, name, e))
        idx = load_index(root)
        fails = []

        def fail(table, day, e):
            msg = ch.scrub(str(e)) if hasattr(ch, "scrub") else str(e)
            fails.append((table, day, msg))
            out("%s %s: FAILED: %s" % (table, day, msg))

        def attempt(table, d, fn, **kw):
            try:
                e = fn(ch, root, idx, table, d, now, **kw)
            except Exception as e:   # one file must not stop the others
                fail(table, day_name(d), e)
                return None
            if e is None:
                out("%s %s: no build from after the day's end yet" % (table, day_name(d)))
            else:
                out("%s %s: %d rows, %d bytes, revision %d%s" % (
                    table, day_name(d), e["rows"], e["bytes"], e["revision"],
                    "" if e["changed"] else ", unchanged"))
            return e

        if days is None:
            sd = snapshot_day(now)
            todo = [t for t in SNAPSHOT_TABLES
                    if sd is not None and day_name(sd) not in _days(idx, t)]
            seen = False
            # Every table, done ones too: a non-empty table filed on an earlier run still
            # proves publish ran, so an empty one that failed then gets its file now.
            for table in SNAPSHOT_TABLES if todo else ():
                try:
                    st = _tsv(ch.run(snapshot_state_sql(table)))
                except Exception as e:
                    if table in todo:
                        fail(table, day_name(sd), e)
                    continue
                seen = seen or built_after(st, sd)
            for table in todo:
                attempt(table, sd, export_snapshot, build_seen=seen)
            if sd is None:   # the window has closed: say once what it never got
                closed = day_start(now) - DAY_S
                missed = [t for t in SNAPSHOT_TABLES if day_name(closed) not in _days(idx, t)]
                log = idx.setdefault("snapshot_missed", {})
                if missed and day_name(closed) not in log:
                    log[day_name(closed)] = missed
                    out("snapshot %s: missed for good: %s" % (day_name(closed),
                                                             " ".join(missed)))
            for table in HISTORY_TABLES:
                try:
                    due = history_days_due(ch, idx, table, now, lag_h)
                except Exception as e:
                    fail(table, "*", e)
                    continue
                # days listed before this run and not yet final, then the new ones
                for d in recheck_days_due(idx, table) + due:
                    attempt(table, d, export_history_day, out=out)
            for table in MONTH_TABLES:
                try:
                    due = months_due(ch, idx, table, now)
                except Exception as e:
                    fail(table, "*", e)
                    continue
                for month in due:
                    try:
                        e = export_month(ch, root, idx, table, month, now)
                    except Exception as err:
                        fail(table, month, err)
                        continue
                    out("%s %s: %d rows, %d sets, %d bytes, revision %d%s" % (
                        table, month, e["rows"], e["sets"], e["bytes"], e["revision"],
                        "" if e["changed"] else ", unchanged"))
        else:
            for table in HISTORY_TABLES:
                try:
                    first = _first_day(ch, table, missing_ok=False)
                except NoTable:
                    out("%s: no such table on this host yet; nothing to export" % table)
                    continue
                except Exception as e:
                    fail(table, "*", e)
                    continue
                for d in days:
                    if not is_final(d, now, table_lag_h(table, lag_h)):
                        # not an error: a scheduled run takes the day once it is final
                        out("%s %s: not final yet for this table (lag %g h); left for a "
                            "later run" % (table, day_name(d), table_lag_h(table, lag_h)))
                        continue
                    if first is None or d < first:
                        fail(table, day_name(d), Refused(
                            "before the table's first day (%s): nothing to export"
                            % (day_name(first) if first is not None else "no rows")))
                        continue
                    attempt(table, d, export_history_day, force=force, out=out)
        save_index(root, idx, now)
        return fails
