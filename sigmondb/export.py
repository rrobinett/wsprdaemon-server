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
  history (heard_path_hourly, heard_listen_hourly): the day file holds the rows whose hour_utc
    falls in that UTC day, [D, D + 1 d).  publish rebuilds a day while the day holding
    (now - lookback) still reaches it: its last rebuild of day D is the run at D + 1 d +
    05:00 (lookback 6 h, hourly runs).  An upload that lands later never reaches the public
    table for D, so D's public rows stop changing then.  The export calls D FINAL once
    now >= D + 1 d + FINAL_LAG_H, with FINAL_LAG_H = lookback + 1 h: the hour covers the
    timer's randomized delay (5 min) and the publish run itself (30 s, at most 15 min).  It
    writes only final days.
  snapshot (every other table: replaced whole each hour, no history): no row says which day
    it belongs to (receivers, transmitters, trust ...), and ionosphere_hourly's rolling 24 h
    window never holds one whole UTC day.  So a snapshot day file holds the table AS IT STOOD
    AT THE DAY'S END: the first publish build after D + 1 d 00:00.  The export takes it only
    while every row's built_at_utc lies at or after D + 1 d and the run falls inside
    SNAPSHOT_WINDOW_H of the day's end; a day missed then is missing for good, and the index
    says so by leaving it out.  A snapshot of ionosphere_hourly therefore spans the 24 hours
    before that build, not the calendar day.

THE FILES.  <dir>/<table>/<table>_YYYY-MM-DD.parquet, written to a temporary name in the same
directory and renamed into place: a reader never sees half a file, and a re-run of a day
replaces its file whole.  ClickHouse writes the Parquet itself (FORMAT Parquet, zstd), so the
export adds no Python dependency; rows come sorted, so a re-run of an unchanged day gives the
same bytes.

THE INDEX.  <dir>/index.json lists every file the export has finished: rows, bytes, sha256,
the built_at_utc range, the hours present (history), and when it was written.  A reader trusts
a day only when the index lists it; a file the index does not list (an interrupted run) is not
yet part of the record.  "hours" tells a day with gaps (a day the station listened for half
of, the first day of a series) from a full one.  The index is rewritten whole, the same way.

RUNS.  sigmondb-export.timer, hourly at :30, after publish's :00-:05.  Each run writes the
snapshot of the day just ended if it is still to do, and every final history day, from the
first day the table holds, that the index does not list yet.  --from and
--to re-export final history days by hand, after a publish --history-from backfill.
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
FINAL_LAG_H = publish.HISTORY_LOOKBACK_H + 1
SNAPSHOT_WINDOW_H = 6
INDEX = "index.json"
INDEX_VERSION = 1


def day_start(t):
    return int(t) // DAY_S * DAY_S


def day_name(d):
    return datetime.fromtimestamp(int(d), timezone.utc).strftime("%Y-%m-%d")


def is_final(d, now, lag_h=FINAL_LAG_H):
    """History day d (its start, unix) is final once now >= d + 1 d + lag_h."""
    return now >= d + DAY_S + lag_h * 3600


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

class _Hashing:
    def __init__(self, f):
        self.f, self.h, self.n = f, hashlib.sha256(), 0

    def write(self, b):
        self.f.write(b)
        self.h.update(b)
        self.n += len(b)


def write_atomic(path, fill, check=None):
    """Write path through a temporary file in its directory, then rename it into place.
    fill(fileobj) writes the bytes; check(), when given, runs before the rename and raises to
    abandon the file.  Returns (bytes, sha256 hex).  On any failure the old file stays and the
    temporary one goes."""
    d = os.path.dirname(path)
    os.makedirs(d, mode=0o755, exist_ok=True)
    tmp = "%s.tmp.%d" % (path, os.getpid())
    try:
        with open(tmp, "wb") as f:
            hf = _Hashing(f)
            fill(hf)
            f.flush()
            os.fsync(f.fileno())
        if check is not None:
            check()
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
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
    idx["about"] = ("One Parquet file per sigmondb_public table per UTC day.  history: rows whose "
                    "hour_utc falls in the day, written once final (no later upload can change "
                    "them).  snapshot: the table as the first publish build after the day's end "
                    "left it.  A day is part of the record only when listed here.")
    body = (json.dumps(idx, indent=1, sort_keys=True) + "\n").encode()
    write_atomic(os.path.join(root, INDEX), lambda f: f.write(body))


def _iso(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _table_entry(idx, table, kind):
    t = idx["tables"].setdefault(table, {})
    t["kind"] = kind
    t["columns"] = [[c, typ] for c, typ in publish.SCHEMAS[table]]
    t.setdefault("days", {})
    return t


# --- the export -----------------------------------------------------------------------------

class StateChanged(Exception):
    """The table changed while the export read it; the run discards that file."""


def export_history_day(ch, root, idx, table, d, now):
    """Write day d of a history table; returns its index entry."""
    before = _tsv(ch.run(history_state_sql(table, d)))

    def check():
        if _tsv(ch.run(history_state_sql(table, d))) != before:
            raise StateChanged("%s %s changed during the export" % (table, day_name(d)))
    path = os.path.join(root, file_rel(table, d))
    n_bytes, sha = write_atomic(path, lambda f: ch.run_to(history_sql(table, d), f), check)
    rows, hours, h0, h1, b0, b1 = before
    entry = {"file": file_rel(table, d), "rows": int(rows), "bytes": n_bytes, "sha256": sha,
             "hours": int(hours or 0), "first_hour_utc": h0 if rows else None,
             "last_hour_utc": h1 if rows else None,
             "built_at_utc": [b0, b1] if rows else None, "final": True,
             "written_utc": _iso(now)}
    _table_entry(idx, table, "history")["days"][day_name(d)] = entry
    return entry


def export_snapshot(ch, root, idx, table, d, now):
    """Write the end-of-day snapshot of day d; returns its entry, or None when the table does
    not yet hold a build from after the day's end (the next run retries)."""
    rows, b0, b1 = _tsv(ch.run(snapshot_state_sql(table)))
    if rows and (b0 != b1 or b0 < d + DAY_S):
        return None   # an older build, or two builds at once: not this day's end

    def check():
        if _tsv(ch.run(snapshot_state_sql(table))) != [rows, b0, b1]:
            raise StateChanged("%s %s changed during the export" % (table, day_name(d)))
    path = os.path.join(root, file_rel(table, d))
    n_bytes, sha = write_atomic(path, lambda f: ch.run_to(snapshot_sql(table), f), check)
    entry = {"file": file_rel(table, d), "rows": int(rows), "bytes": n_bytes, "sha256": sha,
             "built_at_utc": [b0, b1] if rows else None, "final": True,
             "written_utc": _iso(now)}
    _table_entry(idx, table, "snapshot")["days"][day_name(d)] = entry
    return entry


def history_days_due(ch, idx, table, now, lag_h=FINAL_LAG_H):
    """Every final day of a history table, from the first day the table holds, that the index
    does not list yet: a day a failed run missed comes round again on the next one."""
    if ch.run("EXISTS TABLE %s.%s" % (DATABASE, table)).strip() != "1":
        return []   # publish has not made it yet
    n, first = _tsv(ch.run(first_day_sql(table)))
    if not n:
        return []
    done = idx["tables"].get(table, {}).get("days", {})
    return [d for d in range(day_start(first), last_final_day(now, lag_h) + DAY_S, DAY_S)
            if day_name(d) not in done]


def run(ch, root, now, days=None, lag_h=FINAL_LAG_H, out=print):
    """One export run.  days=None: the snapshot due and every history day due; else exactly
    those history days (day starts), each of which must be final.  Returns the failures as
    (table, day, message); a failure never stops the next file."""
    os.makedirs(root, mode=0o755, exist_ok=True)
    with open(os.path.join(root, ".lock"), "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            out("export: another run holds %s/.lock" % root)
            return [("*", "*", "locked")]
        idx = load_index(root)
        fails = []

        def attempt(table, d, fn):
            try:
                e = fn(ch, root, idx, table, d, now)
            except Exception as e:   # one file must not stop the others
                msg = ch.scrub(str(e)) if hasattr(ch, "scrub") else str(e)
                fails.append((table, day_name(d), msg))
                out("%s %s: FAILED: %s" % (table, day_name(d), msg))
                return
            if e is None:
                out("%s %s: no build from after the day's end yet" % (table, day_name(d)))
            else:
                out("%s %s: %d rows, %d bytes" % (table, day_name(d), e["rows"], e["bytes"]))

        if days is None:
            sd = snapshot_day(now)
            for table in SNAPSHOT_TABLES:
                if sd is not None and day_name(sd) not in \
                        idx["tables"].get(table, {}).get("days", {}):
                    attempt(table, sd, export_snapshot)
            for table in HISTORY_TABLES:
                try:
                    due = history_days_due(ch, idx, table, now, lag_h)
                except Exception as e:
                    fails.append((table, "*", str(e)))
                    out("%s: FAILED to list days: %s" % (table, e))
                    continue
                for d in due:
                    attempt(table, d, export_history_day)
        else:
            early = [day_name(d) for d in days if not is_final(d, now, lag_h)]
            if early:
                raise ValueError("not final yet (lag %g h): %s" % (lag_h, " ".join(early)))
            for table in HISTORY_TABLES:
                for d in days:
                    attempt(table, d, export_history_day)
        save_index(root, idx, now)
        return fails
