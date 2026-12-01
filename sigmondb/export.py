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
the database (fleet_board, fleet_alarms) stay out: they are not ionospheric data.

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
"""
import fcntl
import hashlib
import json
import os
from datetime import datetime, timezone

from sigmondb import publish

DAY_S = 86400
DEFAULT_DIR = "/srv/wd_data/sigmondb-export"
DEFAULT_URL = "http://127.0.0.1:8123"
DEFAULT_USER = "public_web"
DATABASE = publish.DATABASE
HISTORY_TABLES = publish.HISTORY_TABLES
SNAPSHOT_TABLES = publish.TABLES
FINAL_LAG_H = publish.HISTORY_LOOKBACK_H + 1      # the smallest lag of any history table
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
    """The lag after which a day of history table `table` is final: its publish lookback
    plus 1 h, or lag_h when that is larger (a by-hand --lag-h only ever adds caution)."""
    return max(float(lag_h), publish.LOOKBACK_H.get(table, publish.HISTORY_LOOKBACK_H) + 1.0)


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


def _day_where(d):
    return "hour_utc >= %d AND hour_utc < %d" % (int(d), int(d) + DAY_S)


def history_sql(table, d):
    """Day d of a history table, sorted on the table's own order."""
    return "SELECT %s FROM %s.%s WHERE %s ORDER BY %s FORMAT Parquet" % (
        _cols(table), DATABASE, table, _day_where(d), publish.HISTORY_ORDER[table])


def history_state_sql(table, d):
    return ("SELECT count(), uniqExact(hour_utc), min(hour_utc), max(hour_utc), "
            "min(built_at_utc), max(built_at_utc) FROM %s.%s WHERE %s FORMAT TSV"
            % (DATABASE, table, _day_where(d)))


def snapshot_sql(table):
    """The whole snapshot table, sorted on every column.  The state check around it
    (snapshot_state_sql) proves it held one build, the one the index records."""
    return "SELECT %s FROM %s.%s ORDER BY %s FORMAT Parquet" % (
        _cols(table), DATABASE, table, _cols(table))


def snapshot_state_sql(table):
    return ("SELECT count(), min(built_at_utc), max(built_at_utc) FROM %s.%s FORMAT TSV"
            % (DATABASE, table))


def first_day_sql(table):
    return "SELECT count(), min(hour_utc) FROM %s.%s FORMAT TSV" % (DATABASE, table)


def _tsv(text):
    """One TSV row of numbers; ClickHouse's \\N and nan read as None."""
    out = []
    for v in text.strip().split("\t"):
        f = float(v) if v not in ("\\N", "nan", "") else None
        out.append(None if f is None or f != f else f)
    return out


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
    idx["about"] = ("One Parquet file per sigmondb_public table per UTC day.  history: rows whose "
                    "hour_utc falls in the day, written once final (no later upload can change "
                    "them).  snapshot: the table as the first publish build after the day's end "
                    "left it.  A day is part of the record only when listed here; revision "
                    "counts its rewrites and history keeps each earlier sha256.")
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


def export_history_day(ch, root, idx, table, d, now, force=False, out=None):
    """Write day d of a history table; returns its index entry."""
    before = _tsv(ch.run(history_state_sql(table, d)))
    rows = int(before[0])
    old = _days(idx, table).get(day_name(d))
    if _supersedes(table, old):
        snap = int(old.get("rows", 0))
        if out is not None:
            out("%s %s: history replaces the snapshot: snapshot %d rows, history %d rows"
                % (table, day_name(d), snap, rows))
        if rows < SUPERSEDE_MIN_RATIO * snap and not force:
            raise Refused("%s %s: the history day holds %d rows, under %d %% of the snapshot's "
                          "%d; --force to replace" % (table, day_name(d), rows,
                                                      round(SUPERSEDE_MIN_RATIO * 100), snap))
    elif old is not None and rows < int(old.get("rows", 0)) and not force:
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
             "built_at_utc": [b0, b1] if rows else None, "final": True,
             "written_utc": _iso(now)}
    return _record(idx, table, "history", d, entry)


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


def _first_day(ch, table):
    """The first day a history table holds, or None (no table yet, or no rows)."""
    if ch.run("EXISTS TABLE %s.%s" % (DATABASE, table)).strip() != "1":
        return None   # publish has not made it yet
    n, first = _tsv(ch.run(first_day_sql(table)))
    return day_start(first) if n else None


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
                for d in due:
                    attempt(table, d, export_history_day, out=out)
        else:
            for table in HISTORY_TABLES:
                try:
                    first = _first_day(ch, table)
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
