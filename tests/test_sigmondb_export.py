"""sigmondb export: the daily Parquet files of sigmondb_public.

A fake ClickHouse answers the export's few statement shapes from in-memory tables and "writes
Parquet" as PAR1 + the selected rows as JSON + PAR1, so the tests check which rows each day
file holds, the index, the atomic rename and the schedule.  The real FORMAT Parquet output was
checked by hand on wd30 (read-only, as public_web)."""
import configparser
import fcntl
import hashlib
import json
import os
import re
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sigmondb import cli, export, publish  # noqa: E402

D = 1_796_083_200            # 2026-12-01 00:00Z
DAY = 86400
H = 3600


class FakeCh:
    """sigmondb_public on a fake host: table -> rows (dicts with hour_utc / built_at_utc)."""

    def __init__(self, tables):
        self.tables = tables
        self.sql = []
        self.on_state = None     # called on every state query; lets a test change a table
        self.mangle = None       # (body, rows) -> (body, summary): a broken response

    def scrub(self, text):
        return text

    def _rows(self, sql):
        m = re.search(r"FROM sigmondb_public\.(\w+)", sql)
        rows = self.tables[m.group(1)]
        w = re.search(r"WHERE (\w+) >= (?:toDateTime\()?(\d+)(?:, 'UTC'\))? AND \w+ < "
                      r"(?:toDateTime\()?(\d+)", sql)
        if w:
            c, lo, hi = w.group(1), int(w.group(2)), int(w.group(3))
            rows = [r for r in rows if lo <= r[c] < hi]
        return rows

    def run(self, sql, data=None):
        self.sql.append(sql)
        m = re.match(r"EXISTS TABLE sigmondb_public\.(\w+)$", sql)
        if m:
            return "1\n" if m.group(1) in self.tables else "0\n"
        if self.on_state is not None:
            self.on_state(sql)
        rows = self._rows(sql)
        tc = re.search(r"min\((\w+)\)", sql).group(1)
        if sql.startswith("SELECT count(), uniqExact("):
            if not rows:
                return "0\t0\t0\t0\t0\t0\n"
            hs = [r[tc] for r in rows]
            bs = [r["built_at_utc"] for r in rows]
            return "%d\t%d\t%r\t%r\t%r\t%r\n" % (len(rows), len({h // H for h in hs}),
                                                min(hs), max(hs), min(bs), max(bs))
        if tc != "built_at_utc" and re.match(r"SELECT count\(\), (toUInt32\()?min\(", sql):
            return "%d\t%r\n" % (len(rows), min((r[tc] for r in rows), default=0))
        if sql.startswith("SELECT count(), min(built_at_utc)"):
            bs = [r["built_at_utc"] for r in rows] or [0]
            return "%d\t%r\t%r\n" % (len(rows), min(bs), max(bs))
        raise AssertionError("unexpected statement: " + sql)

    def run_to(self, sql, f):
        self.sql.append(sql)
        assert sql.endswith("FORMAT Parquet")
        rows = self._rows(sql)
        body = b"PAR1" + json.dumps(rows, sort_keys=True).encode() + b"PAR1"
        summary = {"result_rows": str(len(rows))}
        if self.mangle is not None:
            body, summary = self.mangle(body, len(rows))
        f.write(body)
        return {"bytes": len(body), "summary": summary}


def _listen(hour, built=D + 5 * H):
    return {"hour_utc": float(hour), "rx_id": "AC0G/B4", "built_at_utc": built}


def _snap(built):
    return [{"reporter_id": "AC0G/B4", "built_at_utc": built}]


def _tables(history=None, built=D + 300.0):
    t = {name: _snap(built) for name in publish.TABLES}
    for name in publish.HISTORY_TABLES:
        t[name] = list(history or [])
    return t


def _body(root, rel):
    with open(os.path.join(root, rel), "rb") as f:
        return f.read()


def _rows_in(root, rel):
    return json.loads(_body(root, rel)[4:-4])


def _index(root):
    with open(os.path.join(root, "index.json")) as f:
        return json.load(f)


# --- days, lag, window ----------------------------------------------------------------------

def test_the_lag_is_publish_lookback_plus_an_hour_and_the_cli_agrees():
    assert export.FINAL_LAG_H == publish.HISTORY_LOOKBACK_H + 1 == 7
    a = cli.build_parser().parse_args(["export"])
    assert a.lag_h == export.FINAL_LAG_H
    assert a.dir == export.DEFAULT_DIR and a.user == export.DEFAULT_USER == "public_web"
    assert a.url == export.DEFAULT_URL


def test_a_day_is_final_only_after_publish_last_rebuilds_it():
    # publish's last rebuild of day D is the run at D + 1 d + 05:00 (6 h lookback)
    last_rebuild_until = D + DAY + 5 * H
    w = publish.history_window(last_rebuild_until + 120)
    assert D in w["days"]
    assert D not in publish.history_window(last_rebuild_until + H + 120)["days"]
    assert not export.is_final(D, D + DAY + 7 * H - 1)
    assert export.is_final(D, D + DAY + 7 * H)
    assert export.last_final_day(D + DAY + 7 * H) == D
    assert export.last_final_day(D + DAY + 7 * H - 1) == D - DAY


def test_each_history_table_waits_its_own_lookback_plus_an_hour():
    assert "ionosphere_hourly" in export.HISTORY_TABLES
    assert "ionosphere_hourly" not in export.SNAPSHOT_TABLES
    assert export.table_lag_h("heard_path_hourly") == 7
    assert export.table_lag_h("ionosphere_hourly") == publish.IONOSPHERE_LOOKBACK_H + 1 == 25
    assert export.table_lag_h("heard_path_hourly", 9) == 9     # --lag-h only adds caution
    assert export.table_lag_h("ionosphere_hourly", 9) == 25
    # publish's last rebuild of ionosphere day D is the run at D + 1 d + 23:00 (24 h lookback)
    last = D + DAY + 23 * H
    assert D in publish.history_window(last + 120, 24)["days"]
    assert D not in publish.history_window(last + H + 120, 24)["days"]


def test_an_ionosphere_day_is_written_only_25_h_after_it_ends(tmp_path):
    root = str(tmp_path)
    ch = FakeCh(_tables([_listen(D + H)]))
    export.run(ch, root, D + DAY + 7 * H)
    idx = _index(root)
    assert "2026-12-01" in export._days(idx, "heard_listen_hourly")
    assert "2026-12-01" not in export._days(idx, "ionosphere_hourly")
    assert idx["final_lag_h_by_table"]["ionosphere_hourly"] == 25
    export.run(ch, root, D + DAY + 25 * H)
    e = export._days(_index(root), "ionosphere_hourly")["2026-12-01"]
    assert e["rows"] == 1 and e["hours"] == 1 and _index(root)["tables"][
        "ionosphere_hourly"]["kind"] == "history"


def test_by_hand_a_day_not_final_for_one_table_is_left_for_later(tmp_path):
    root, lines = str(tmp_path), []
    ch = FakeCh(_tables([_listen(D + H)]))
    assert export.run(ch, root, D + DAY + 7 * H, days=[D], out=lines.append) == []
    assert any(ln.startswith("ionosphere_hourly 2026-12-01: not final yet") for ln in lines)
    assert "2026-12-01" in export._days(_index(root), "heard_path_hourly")
    assert "2026-12-01" not in export._days(_index(root), "ionosphere_hourly")


def test_a_snapshot_day_of_a_table_now_kept_as_history_is_replaced_as_revision_2(tmp_path):
    """ionosphere_hourly 2026-11-30 on wd30: written as a snapshot (revision 1, 329 rows)
    before the table kept history.  The history export supersedes it once the day is final,
    at the same path, and keeps the snapshot's sha256 in the entry's history."""
    root, d = str(tmp_path), D - DAY
    snap_rows = [{"reporter_id": "K0X", "hour_utc": float(d + k * H), "built_at_utc": D + 180.0}
                 for k in range(4)]
    ch = FakeCh(dict(_tables(), ionosphere_hourly=snap_rows))
    idx = export.load_index(root)
    snap = export.export_snapshot(ch, root, idx, "ionosphere_hourly", d, D + 30 * 60)
    export.save_index(root, idx, D + 30 * 60)
    assert snap["revision"] == 1 and "hours" not in snap
    # after the migration and backfill the table holds the day's hours: 4 rows, as many as the
    # snapshot counted (it also held a partial hour of the next day)
    hist = [_listen(d + k * H) for k in range(4)] + [_listen(D + H)]
    ch = FakeCh(_tables(hist))
    lines = []
    assert export.run(ch, root, D + 2 * H, out=lines.append) == []
    assert export._days(_index(root), "ionosphere_hourly")["2026-11-30"]["revision"] == 1
    assert export.run(ch, root, D + 25 * H, out=lines.append) == []      # final now
    e = export._days(_index(root), "ionosphere_hourly")["2026-11-30"]
    assert e["revision"] == 2 and e["rows"] == 4 and e["hours"] == 4
    assert e["file"] == snap["file"] == "ionosphere_hourly/ionosphere_hourly_2026-11-30.parquet"
    assert e["history"] == [{"sha256": snap["sha256"], "rows": 4,
                             "written_utc": snap["written_utc"], "kind": "snapshot"}]
    assert [r["hour_utc"] for r in _rows_in(root, e["file"])] == [d + k * H for k in range(4)]
    assert "ionosphere_hourly 2026-11-30: history replaces the snapshot: snapshot 4 rows, " \
           "history 4 rows" in lines
    assert _index(root)["tables"]["ionosphere_hourly"]["kind"] == "history"
    # from now on it is an ordinary history day: no rewrite, and the row guard applies
    assert export.run(ch, root, D + 26 * H) == []
    assert export._days(_index(root), "ionosphere_hourly")["2026-11-30"]["revision"] == 2
    ch.tables["ionosphere_hourly"] = ch.tables["ionosphere_hourly"][1:]
    fails = export.run(ch, root, D + 26 * H, days=[d])
    assert [(t, day) for t, day, _ in fails] == [("ionosphere_hourly", "2026-11-30")]


def _snapshot_then_history(root, table, snap_n, hist_n):
    d = D - DAY
    snap = [{"reporter_id": "K0X", "hour_utc": float(d + k * H), "built_at_utc": D + 180.0}
            for k in range(snap_n)]
    ch = FakeCh(dict(_tables(), **{table: snap}))
    idx = export.load_index(root)
    export.export_snapshot(ch, root, idx, table, d, D + 30 * 60)
    export.save_index(root, idx, D + 30 * 60)
    return FakeCh(_tables([_listen(d + k * H) for k in range(hist_n)]))


def test_a_history_day_under_90_percent_of_the_snapshot_is_refused_unless_forced(tmp_path):
    root, d = str(tmp_path), D - DAY
    ch = _snapshot_then_history(root, "ionosphere_hourly", 10, 8)       # 80 %
    lines = []
    fails = export.run(ch, root, D + 25 * H, out=lines.append)
    assert [(t, day) for t, day, _ in fails] == [("ionosphere_hourly", "2026-11-30")]
    assert "under 90 % of the snapshot's 10" in fails[0][2]
    assert "snapshot 10 rows, history 8 rows" in " ".join(lines)
    assert export._days(_index(root), "ionosphere_hourly")["2026-11-30"]["revision"] == 1
    assert export.run(ch, root, D + 26 * H, days=[d], force=True) == []
    e = export._days(_index(root), "ionosphere_hourly")["2026-11-30"]
    assert e["revision"] == 2 and e["rows"] == 8 and e["history"][0]["kind"] == "snapshot"
    root2 = str(tmp_path / "b")
    ch = _snapshot_then_history(root2, "ionosphere_hourly", 10, 9)      # 90 %: taken
    assert export.run(ch, root2, D + 25 * H) == []
    assert export._days(_index(root2), "ionosphere_hourly")["2026-11-30"]["rows"] == 9


def test_only_ionosphere_hourly_supersedes_a_snapshot():
    snap = {"rows": 3, "sha256": "x"}
    assert export._supersedes("ionosphere_hourly", snap)
    assert not export._supersedes("heard_path_hourly", snap)
    assert not export._supersedes("ionosphere_hourly", dict(snap, hours=3))
    assert export.SUPERSEDES_SNAPSHOT == ("ionosphere_hourly",)


def test_snapshot_day_is_the_day_just_ended_inside_the_window_only():
    assert export.snapshot_day(D + 30 * 60) == D - DAY
    assert export.snapshot_day(D + 6 * H - 1) == D - DAY
    assert export.snapshot_day(D + 6 * H) is None
    assert export.day_name(D) == "2026-12-01"
    assert export.file_rel("trust", D) == "trust/trust_2026-12-01.parquet"


# --- what goes out --------------------------------------------------------------------------

def test_every_statement_reads_only_published_tables_with_their_published_columns(tmp_path):
    ch = FakeCh(_tables([_listen(D - DAY + H)]))
    assert export.run(ch, str(tmp_path), D + 30 * 60) == []
    allowed = set(export.EXPORT_TABLES)
    for sql in ch.sql:
        names = re.findall(r"\b(\w+)\.(\w+)\b", re.sub(r"`[^`]*`", "", sql))
        dbs = {db for db, _ in names if not db.replace(".", "").isdigit()}
        assert dbs == {"sigmondb_public"}, sql
        assert {t for _, t in names} <= allowed, sql
        assert "*" not in sql and "fleet_" not in sql
    for sql in (s for s in ch.sql if s.endswith("FORMAT Parquet")):
        t = re.search(r"FROM sigmondb_public\.(\w+)", sql).group(1)
        cols = re.findall(r"`(\w+)`", sql.split(" FROM ")[0])
        assert cols == [c for c, _ in publish.SCHEMAS[t]]


def test_history_day_files_hold_the_rows_whose_hour_falls_in_the_day(tmp_path):
    rows = [_listen(D - DAY - H), _listen(D - DAY), _listen(D - H), _listen(D)]
    ch = FakeCh(_tables(rows))
    now = D + DAY + 7 * H        # D is final now
    export.run(ch, str(tmp_path), now)
    got = {k: [r["hour_utc"] for r in _rows_in(str(tmp_path), v["file"])]
           for k, v in _index(str(tmp_path))["tables"]["heard_listen_hourly"]["days"].items()}
    assert got == {"2026-11-29": [D - DAY - H], "2026-11-30": [D - DAY, D - H],
                   "2026-12-01": [D]}


def test_the_index_lists_rows_hours_and_a_sha256_matching_each_file(tmp_path):
    rows = [_listen(D + H), _listen(D + 3 * H), _listen(D + 3 * H)]
    root = str(tmp_path)
    export.run(FakeCh(_tables(rows)), root, D + DAY + 7 * H)
    idx = _index(root)
    e = idx["tables"]["heard_listen_hourly"]["days"]["2026-12-01"]
    body = _body(root, e["file"])
    assert e["sha256"] == hashlib.sha256(body).hexdigest() and e["bytes"] == len(body)
    assert (e["rows"], e["hours"], e["final"]) == (3, 2, True)
    assert (e["first_hour_utc"], e["last_hour_utc"]) == (D + H, D + 3 * H)
    t = idx["tables"]["heard_listen_hourly"]
    assert t["kind"] == "history"
    assert t["columns"] == [list(c) for c in publish.SCHEMAS["heard_listen_hourly"]]
    assert idx["final_lag_h"] == 7 and idx["version"] == export.INDEX_VERSION
    assert oct(os.stat(os.path.join(root, e["file"])).st_mode & 0o777) == "0o644"


def test_only_final_days_are_written_and_an_empty_final_day_gets_an_empty_file(tmp_path):
    rows = [_listen(D - 2 * DAY), _listen(D + H)]
    root = str(tmp_path)
    export.run(FakeCh(_tables(rows)), root, D + 7 * H)    # D - 1 d final, D not
    days = _index(root)["tables"]["heard_listen_hourly"]["days"]
    assert sorted(days) == ["2026-11-29", "2026-11-30"]
    assert days["2026-11-30"]["rows"] == 0 and days["2026-11-30"]["hours"] == 0
    assert _rows_in(root, days["2026-11-30"]["file"]) == []


def test_a_missing_history_table_is_not_a_failure(tmp_path):
    t = _tables()
    del t["heard_path_hourly"], t["heard_listen_hourly"]
    assert export.run(FakeCh(t), str(tmp_path), D + 30 * 60) == []
    assert "heard_listen_hourly" not in _index(str(tmp_path))["tables"]


# --- snapshots ------------------------------------------------------------------------------

def test_the_snapshot_is_the_first_build_after_the_day_ended(tmp_path):
    root = str(tmp_path)
    export.run(FakeCh(_tables(built=D + 300.0)), root, D + 30 * 60)
    e = _index(root)["tables"]["receivers"]["days"]["2026-11-30"]
    assert e["built_at_utc"] == [D + 300.0, D + 300.0] and e["rows"] == 1
    assert _index(root)["tables"]["receivers"]["kind"] == "snapshot"
    assert set(_index(root)["tables"]) >= set(export.SNAPSHOT_TABLES)


def test_a_snapshot_still_from_before_midnight_waits_for_the_next_run(tmp_path):
    root, lines = str(tmp_path), []
    ch = FakeCh(_tables(built=D - 3000.0))        # publish has not run since midnight
    assert export.run(ch, root, D + 30 * 60, out=lines.append) == []
    assert "receivers" not in _index(root)["tables"]
    assert any("no build from after the day's end yet" in s for s in lines)
    ch.tables = _tables(built=D + H + 200.0)      # the 01:00 build
    export.run(ch, root, D + H + 30 * 60)
    assert "2026-11-30" in _index(root)["tables"]["receivers"]["days"]


def test_no_snapshot_outside_the_window_and_none_taken_twice(tmp_path):
    root = str(tmp_path)
    export.run(FakeCh(_tables(built=D + 6 * H + 100.0)), root, D + 6 * H + 30 * 60)
    assert "receivers" not in _index(root)["tables"]
    ch = FakeCh(_tables(built=D + 300.0))
    export.run(ch, root, D + 30 * 60)
    n = len(ch.sql)
    export.run(ch, root, D + H + 30 * 60)
    assert not any("FORMAT Parquet" in s and "receivers" in s for s in ch.sql[n:])


def test_an_empty_snapshot_table_gets_a_file_with_no_rows(tmp_path):
    t = _tables()
    t["t3_calibration"] = []
    root = str(tmp_path)
    export.run(FakeCh(t), root, D + 30 * 60)
    e = _index(root)["tables"]["t3_calibration"]["days"]["2026-11-30"]
    assert e["rows"] == 0 and e["built_at_utc"] is None


# --- idempotence, atomicity, retry ----------------------------------------------------------

def test_a_rerun_rewrites_a_day_whole_with_the_same_bytes_and_leaves_no_temporaries(tmp_path):
    rows = [_listen(D + H), _listen(D + 2 * H)]
    root, now = str(tmp_path), D + DAY + 7 * H
    ch = FakeCh(_tables(rows))
    export.run(ch, root, now)
    first = _index(root)["tables"]["heard_listen_hourly"]["days"]["2026-12-01"]
    n = len(ch.sql)
    export.run(ch, root, now)                      # nothing due: no history file touched
    assert not any(s.endswith("FORMAT Parquet") and "hour_utc" in s for s in ch.sql[n:])
    assert export.run(ch, root, now, days=[D]) == []
    again = _index(root)["tables"]["heard_listen_hourly"]["days"]["2026-12-01"]
    assert again["sha256"] == first["sha256"] and again["rows"] == 2
    left = [f for _, _, fs in os.walk(root) for f in fs if ".tmp." in f]
    assert left == []


def test_a_by_hand_rerun_refuses_a_day_that_is_not_final(tmp_path):
    with pytest.raises(ValueError, match="2026-12-01"):
        export.run(FakeCh(_tables()), str(tmp_path), D + DAY + 6 * H, days=[D])


def test_a_failed_write_keeps_the_old_file_and_removes_the_temporary(tmp_path):
    p = str(tmp_path / "t" / "t_2026-12-01.parquet")
    export.write_atomic(p, lambda f: f.write(b"old"))

    def bad(f):
        f.write(b"half")
        raise OSError("disk full")
    with pytest.raises(OSError):
        export.write_atomic(p, bad)
    assert open(p, "rb").read() == b"old"
    assert os.listdir(os.path.dirname(p)) == ["t_2026-12-01.parquet"]


def test_a_table_that_changes_during_the_export_is_not_renamed_or_indexed(tmp_path):
    root = str(tmp_path)
    rows = [_listen(D + H)]
    ch = FakeCh(_tables(rows))
    calls = []

    def change(sql):
        if "heard_listen_hourly" in sql and "uniqExact" in sql:
            calls.append(sql)
            if len(calls) == 2:                   # between the read and the check
                ch.tables["heard_listen_hourly"].append(_listen(D + 2 * H))
    ch.on_state = change
    fails = export.run(ch, root, D + DAY + 7 * H)
    assert [(t, d) for t, d, _ in fails] == [("heard_listen_hourly", "2026-12-01")]
    assert "2026-12-01" not in _index(root)["tables"].get("heard_listen_hourly", {}).get(
        "days", {})
    assert not os.path.exists(os.path.join(root, export.file_rel("heard_listen_hourly", D)))
    ch.on_state = None
    assert export.run(ch, root, D + DAY + 8 * H) == []     # the next run fills the gap
    e = _index(root)["tables"]["heard_listen_hourly"]["days"]["2026-12-01"]
    assert e["rows"] == 2


def test_a_second_run_while_one_holds_the_lock_does_nothing(tmp_path):
    root = str(tmp_path)
    os.makedirs(root, exist_ok=True)
    with open(os.path.join(root, ".lock"), "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        lines = []
        assert export.run(FakeCh(_tables()), root, D + 30 * 60, out=lines.append) == []
        assert "another run holds" in lines[0]
    assert not os.path.exists(os.path.join(root, "index.json"))


# --- the HTTP client, the CLI, the units ----------------------------------------------------

class _Resp:
    def __init__(self, body):
        self.body = body

    def read(self, n=-1):
        b, self.body = (self.body, b"") if n < 0 else (self.body[:n], self.body[n:])
        return b

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_run_to_streams_the_body_in_chunks_and_returns_the_summary():
    sent = []

    def urlopen(req, timeout=None):
        sent.append(req)
        r = _Resp(b"PAR1" + b"x" * 10 + b"PAR1")
        r.headers = {"X-ClickHouse-Summary": '{"read_rows":"3","result_rows":"3"}'}
        return r
    ch = publish.ChHttp("http://h:8123", "public_web", "", urlopen=urlopen)
    buf = []

    class W:
        def write(self, b):
            buf.append(b)
    got = ch.run_to("SELECT 1 FORMAT Parquet", W(), chunk=5)
    assert got == {"bytes": 18, "summary": {"read_rows": "3", "result_rows": "3"}}
    assert b"".join(buf) == b"PAR1" + b"x" * 10 + b"PAR1" and len(buf) == 4
    assert sent[0].data == b"SELECT 1 FORMAT Parquet"
    assert sent[0].full_url == "http://h:8123/?wait_end_of_query=1"


def test_cli_export_wants_from_and_to_together(tmp_path, capsys):
    assert cli.main(["export", "--dir", str(tmp_path), "--from", "2026-11-30"]) == 2
    assert "go together" in capsys.readouterr().err


def test_cli_export_passes_days_lag_and_force(monkeypatch, tmp_path):
    seen = {}

    def fake_run(ch, root, now, days=None, lag_h=None, out=print, force=False):
        seen.update(root=root, days=days, lag_h=lag_h, force=force)
        return []
    monkeypatch.setattr(export, "run", fake_run)
    assert cli.main(["export", "--dir", str(tmp_path), "--from", "2026-11-29",
                     "--to", "2026-11-30", "--lag-h", "8"]) == 0
    assert seen["days"] == [D - 2 * DAY, D - DAY] and seen["lag_h"] == 8.0
    assert seen["root"] == str(tmp_path) and seen["force"] is False
    assert cli.main(["export", "--dir", str(tmp_path), "--from", "2026-11-29",
                     "--to", "2026-11-29", "--force"]) == 0 and seen["force"] is True


def test_cli_export_refuses_root(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    assert cli.main(["export", "--dir", str(tmp_path)]) == 2
    assert "root" in capsys.readouterr().err
    assert not os.listdir(str(tmp_path))


def test_a_lag_under_the_final_lag_is_refused(tmp_path, capsys):
    with pytest.raises(ValueError, match="under 7"):
        export.run(FakeCh(_tables()), str(tmp_path), D + 30 * 60, lag_h=6)
    assert cli.main(["export", "--dir", str(tmp_path), "--lag-h", "6"]) == 2


def _unit(name):
    cp = configparser.ConfigParser(strict=False, interpolation=None)
    cp.optionxform = str
    with open(os.path.join(ROOT, name)) as f:
        cp.read_file(f)
    return cp


def test_the_export_runs_hourly_at_half_past_and_never_pulls_publish():
    u = _unit("sigmondb-export.service")
    s = u["Service"]
    assert s["Type"] == "oneshot" and s["User"] == "wsprdaemon" and s["Group"] == "wsprdaemon"
    assert s["ExecStart"] == "/opt/wsprdaemon-server/venv/bin/python -m sigmondb export"
    assert s["WorkingDirectory"] == "/home/wsprdaemon/wsprdaemon-server"
    assert s["NoNewPrivileges"] == "yes" and s["SyslogIdentifier"] == "sigmondb-export"
    assert s["ProtectSystem"] == "strict" and s["ProtectHome"] == "read-only"
    assert s["PrivateTmp"] == "yes"
    assert s["ReadWritePaths"] == export.DEFAULT_DIR
    assert s["Nice"] == "10" and s["IOSchedulingClass"] == "idle"
    assert "EnvironmentFile" not in s           # no credentials: public_web has no password
    assert "sigmondb-publish.service" in u["Unit"]["After"].split()
    assert "Wants" not in u["Unit"] and "Requires" not in u["Unit"]
    t = _unit("sigmondb-export.timer")["Timer"]
    assert t["OnCalendar"] == "*-*-* *:30:00 UTC" and t["Persistent"] == "true"
    assert t["Unit"] == "sigmondb-export.service"
    pub = _unit("sigmondb-publish.service")["Unit"]
    assert "sigmondb-export.service" not in pub.get("Wants", "")


# --- review fixes: broken responses, shrinking re-exports, revisions, empty snapshots -------

_BROKEN = {
    "truncated": lambda body, n: (body[:-6], {"result_rows": str(n)}),
    "exception text": lambda body, n: (
        body[:10] + b"Code: 241. DB::Exception: Memory limit exceeded", {"result_rows": str(n)}),
    "wrong summary": lambda body, n: (body, {"result_rows": str(n - 1)}),
    "no summary": lambda body, n: (body, None),
}


@pytest.mark.parametrize("how", sorted(_BROKEN))
def test_a_broken_response_writes_no_file_and_no_index_entry(tmp_path, how):
    root = str(tmp_path)
    ch = FakeCh(_tables([_listen(D + H), _listen(D + 2 * H)]))
    ch.mangle = _BROKEN[how]
    fails = export.run(ch, root, D + DAY + 7 * H)
    assert ("heard_listen_hourly", "2026-12-01") in [(t, d) for t, d, _ in fails]
    assert "2026-12-01" not in export._days(_index(root), "heard_listen_hourly")
    assert not os.path.exists(os.path.join(root, export.file_rel("heard_listen_hourly", D)))
    assert os.listdir(os.path.join(root, export.INCOMING)) == []
    ch.mangle = None
    assert export.run(ch, root, D + DAY + 8 * H) == []     # the next run gets it whole
    assert export._days(_index(root), "heard_listen_hourly")["2026-12-01"]["rows"] == 2


def test_temporaries_live_in_a_hidden_incoming_directory(tmp_path):
    root = str(tmp_path)
    seen = []
    real = export.write_atomic

    def spy(path, fill, check=None, incoming=None):
        seen.append(incoming)
        return real(path, fill, check, incoming)
    export.write_atomic = spy
    try:
        export.run(FakeCh(_tables([_listen(D + H)])), root, D + DAY + 7 * H)
    finally:
        export.write_atomic = real
    assert seen and all(i == os.path.join(root, ".incoming") for i in seen)


def test_a_by_hand_rerun_never_shrinks_an_archived_day_without_force(tmp_path):
    root, now = str(tmp_path), D + DAY + 7 * H
    ch = FakeCh(_tables([_listen(D + H), _listen(D + 2 * H)]))
    export.run(ch, root, now)
    keep = _body(root, export.file_rel("heard_listen_hourly", D))
    ch.tables["heard_listen_hourly"] = [_listen(D + H)]    # publish's retention, or a loss
    fails = export.run(ch, root, now, days=[D])
    assert any("--force" in m for t, _, m in fails if t == "heard_listen_hourly")
    assert _body(root, export.file_rel("heard_listen_hourly", D)) == keep
    assert export.run(ch, root, now, days=[D], force=True) == []
    e = export._days(_index(root), "heard_listen_hourly")["2026-12-01"]
    assert e["rows"] == 1 and e["revision"] == 2


def test_a_by_hand_rerun_refuses_days_before_the_table_holds_any(tmp_path):
    root, now = str(tmp_path), D + DAY + 7 * H
    ch = FakeCh(_tables([_listen(D + H)]))
    fails = export.run(ch, root, now, days=[D - DAY, D])
    assert sorted({(t, d) for t, d, _ in fails}) == [
        ("heard_listen_hourly", "2026-11-30"), ("heard_path_hourly", "2026-11-30"),
        ("ionosphere_hourly", "2026-11-30")]
    assert not os.path.exists(os.path.join(root, export.file_rel("heard_listen_hourly",
                                                                 D - DAY)))
    assert "2026-12-01" in export._days(_index(root), "heard_listen_hourly")


def test_revisions_count_changes_and_an_identical_rerun_changes_nothing(tmp_path):
    root, now = str(tmp_path), D + DAY + 7 * H
    ch = FakeCh(_tables([_listen(D + H)]))
    export.run(ch, root, now)
    first = export._days(_index(root), "heard_listen_hourly")["2026-12-01"]
    assert first["revision"] == 1 and first["history"] == []
    export.run(ch, root, now + H, days=[D])
    assert export._days(_index(root), "heard_listen_hourly")["2026-12-01"] == first
    ch.tables["heard_listen_hourly"].append(_listen(D + 3 * H))   # a backfill adds a row
    export.run(ch, root, now + 2 * H, days=[D])
    e = export._days(_index(root), "heard_listen_hourly")["2026-12-01"]
    assert e["revision"] == 2 and e["rows"] == 2
    assert e["history"] == [{"sha256": first["sha256"], "rows": 1,
                             "written_utc": first["written_utc"]}]


def test_an_empty_snapshot_waits_until_another_table_shows_publish_ran_after_midnight(
        tmp_path):
    root = str(tmp_path)
    t = _tables(built=D - 3000.0)          # 00:01 catch-up: publish has not run since midnight
    t["t3_calibration"] = []
    ch = FakeCh(t)
    export.run(ch, root, D + 60)
    assert "t3_calibration" not in _index(root)["tables"]
    t2 = _tables(built=D + 300.0)          # the 00:05 build
    t2["t3_calibration"] = []
    ch.tables = t2
    export.run(ch, root, D + 30 * 60)
    e = export._days(_index(root), "t3_calibration")["2026-11-30"]
    assert e["rows"] == 0 and e["built_at_utc"] is None


def test_an_empty_table_that_failed_once_gets_its_file_once_others_are_done(tmp_path):
    root = str(tmp_path)
    t = _tables(built=D + 300.0)
    t["t3_calibration"] = []
    ch = FakeCh(t)

    def flaky(sql):
        if "t3_calibration" in sql:
            raise RuntimeError("transient")
    ch.on_state = flaky
    export.run(ch, root, D + 30 * 60)
    assert "t3_calibration" not in _index(root)["tables"]
    assert "2026-11-30" in export._days(_index(root), "trust")
    ch.on_state = None
    assert export.run(ch, root, D + H + 30 * 60) == []     # only the empty table is left
    assert export._days(_index(root), "t3_calibration")["2026-11-30"]["rows"] == 0


def test_a_closed_snapshot_window_is_logged_missed_once(tmp_path):
    root = str(tmp_path)
    t = _tables(built=D - 3000.0)          # publish never ran after midnight in the window
    ch = FakeCh(t)
    export.run(ch, root, D + 30 * 60)
    lines = []
    export.run(ch, root, D + 6 * H + 30 * 60, out=lines.append)
    hit = [x for x in lines if "missed for good" in x]
    assert len(hit) == 1 and "2026-11-30" in hit[0] and "receivers" in hit[0]
    assert set(_index(root)["snapshot_missed"]["2026-11-30"]) == set(export.SNAPSHOT_TABLES)
    lines = []
    export.run(ch, root, D + 7 * H + 30 * 60, out=lines.append)
    assert not [x for x in lines if "missed for good" in x]


def test_stale_temporaries_from_a_killed_run_are_swept(tmp_path):
    root = str(tmp_path)
    inc = os.path.join(root, export.INCOMING)
    os.makedirs(inc)
    open(os.path.join(inc, "trust_2026-11-30.parquet.tmp.999"), "wb").write(b"half")
    lines = []
    export.run(FakeCh(_tables()), root, D + 30 * 60, out=lines.append)
    assert os.listdir(inc) == []
    assert any("removed stale" in x for x in lines)


# --- the tables their own jobs build (iono_*, meteor_spot) -----------------------------------

# sigmondb_public on wd30, 2026-12-02 (system.tables, read-only as public_web), minus the
# fleetboard tables and the migration's leftover.
WD30_PUBLIC_2026_12_02 = {
    "chirp_menu", "chirp_reject_local", "chirps", "groups", "heard", "heard_listen_hourly",
    "heard_path_hourly", "hfdl_heard", "iono_bandclock_hourly", "iono_cell_hourly",
    "iono_driver", "iono_model_hourly", "iono_source_hourly", "ionosphere_hourly",
    "meteor_spot", "receivers", "reach_evidence_hourly", "reach_model_hourly",
    "reach_score_daily", "station_names", "t3_calibration", "transmitter_offsets",
    "transmitters", "trust"} | {"reach_prediction_monthly"} \
    | {"hfdl_aircraft"}                  # plan 2's final wave; the HFDL page's aircraft (12-07)
NEW = ("iono_model_hourly", "iono_driver", "iono_cell_hourly", "iono_source_hourly",
       "iono_bandclock_hourly", "meteor_spot", "reach_evidence_hourly", "reach_model_hourly",
       "reach_score_daily")


def test_every_public_table_publish_knows_goes_out_and_nothing_else():
    assert set(export.EXPORT_TABLES) == set(publish.SCHEMAS) - {"iri_indices", "station_status_latest"} \
        == WD30_PUBLIC_2026_12_02
    assert "iri_indices" in publish.TABLES and export.NOT_EXPORTED == ("iri_indices", "station_status_latest")
    assert len(export.EXPORT_TABLES) == len(set(export.EXPORT_TABLES))
    assert set(NEW) == set(export.JOB_TABLES) <= set(export.HISTORY_TABLES)
    assert not set(NEW) & set(publish.ALL_TABLES)
    for t in NEW:     # each is kept by UTC day, with an order the export can use
        assert publish.HISTORY_PARTITION_BY.get(t, publish.HISTORY_PARTITION)
        assert publish.HISTORY_ORDER[t]


def test_each_job_table_waits_until_its_job_last_rebuilds_the_day():
    from sigmondb import iono_cells, iono_model, meteor
    # iono-cells at :25: the run at D + 1 d + 05:25 still recomputes D's 23:00, 06:25 not
    hours, _ = iono_cells.plan_hours(D + DAY + 5 * H + 25 * 60)
    assert D + 23 * H in hours
    for h in range(4, 30):     # nor any later run, the 03:25 one included
        assert not [x for x in iono_cells.plan_hours(D + DAY + h * H + 25 * 60)[0]
                    if D <= x < D + DAY] or h < 6, h
    for t in ("iono_cell_hourly", "iono_source_hourly", "iono_bandclock_hourly"):
        assert export.table_lag_h(t) == 7
    # iono-model at :20 covers whole days from (current hour - 48 h)
    days = [d for d, _ in iono_model.model_window(D + 2 * DAY + 23 * H + 20 * 60)]
    assert export._day_of_name(days[0].isoformat()) == D
    days = [d for d, _ in iono_model.model_window(D + 3 * DAY + 20 * 60)]
    assert export._day_of_name(days[0].isoformat()) == D + DAY
    assert export.table_lag_h("iono_model_hourly") == 49
    # meteor_spot inside publish: the previous and current UTC day
    assert D in meteor.window(D + DAY + 23 * H + 300)["days"]
    assert D not in meteor.window(D + 2 * DAY + 300)["days"]
    assert export.table_lag_h("meteor_spot") == 25
    # iono_driver: SWPC's 7-day files, then GFZ's 30-day nowcast
    assert export.table_lag_h("iono_driver") == 8 * 24 + 1
    assert export.table_settle_h("iono_driver") == 31 * 24 + 1
    for t in export.HISTORY_TABLES:
        if t != "iono_driver":
            assert export.table_settle_h(t) == export.table_lag_h(t), t


def _cell(hour, built=None, **kw):
    r = {"hour_utc": int(hour), "source": "wspr", "cell_lat": 42.5, "cell_lon": -92.5,
         "built_at_utc": int(built if built is not None else hour + 25 * 60)}
    r.update(kw)
    return r


def _drv(t, value, built=None):
    return {"time": int(t), "measure": "dst", "value": value,
            "built_at_utc": int(built if built is not None else t + 600)}


def _with(**extra):
    t = _tables()
    t.update(extra)
    return t


def test_a_cell_day_goes_out_7_h_after_it_ends_with_its_dated_rows_only(tmp_path):
    root = str(tmp_path)
    rows = [_cell(D - H), _cell(D), _cell(D + 23 * H), _cell(D + DAY)]
    ch = FakeCh(_with(iono_cell_hourly=rows))
    export.run(ch, root, D + DAY + 7 * H - 1)
    assert "2026-12-01" not in export._days(_index(root), "iono_cell_hourly")
    export.run(ch, root, D + DAY + 7 * H)
    e = export._days(_index(root), "iono_cell_hourly")["2026-12-01"]
    assert (e["rows"], e["hours"], e["final"]) == (2, 2, True) and "settles_utc" not in e
    assert (e["first_hour_utc"], e["last_hour_utc"]) == (D, D + 23 * H)
    assert [r["hour_utc"] for r in _rows_in(root, e["file"])] == [D, D + 23 * H]
    assert e["file"] == "iono_cell_hourly/iono_cell_hourly_2026-12-01.parquet"
    assert _index(root)["final_lag_h_by_table"]["iono_cell_hourly"] == 7
    # the day before went out too, from the table's first day on
    assert export._days(_index(root), "iono_cell_hourly")["2026-11-30"]["rows"] == 1


def test_the_job_tables_statements_compare_datetimes_and_return_unix_seconds():
    s = export.history_state_sql("iono_cell_hourly", D)
    assert ("hour_utc >= toDateTime(%d, 'UTC') AND hour_utc < toDateTime(%d, 'UTC')"
            % (D, D + DAY)) in s
    assert "toUInt32(min(hour_utc))" in s and "toUInt32(max(built_at_utc))" in s
    s = export.history_state_sql("iono_model_hourly", D)    # built_at_utc is Float64 there
    assert "toUInt32(min(hour_utc))" in s and " min(built_at_utc)" in s
    s = export.history_state_sql("iono_driver", D)
    assert "uniqExact(toStartOfHour(time))" in s and "time >= toDateTime(" in s
    # publish's own tables keep the statements they had
    assert export.history_state_sql("heard_listen_hourly", D) == (
        "SELECT count(), uniqExact(hour_utc), min(hour_utc), max(hour_utc), "
        "min(built_at_utc), max(built_at_utc) FROM sigmondb_public.heard_listen_hourly "
        "WHERE hour_utc >= %d AND hour_utc < %d FORMAT TSV" % (D, D + DAY))
    assert export.history_sql("heard_listen_hourly", D).endswith(
        "ORDER BY hour_utc, rx_id, band FORMAT Parquet")
    # a job table's order breaks every tie: meteor_spot's own order is time alone
    m = export.history_sql("meteor_spot", D)
    assert m.split(" ORDER BY ")[1] == "time, %s FORMAT Parquet" % export._cols("meteor_spot")


def test_the_job_tables_statements_run_on_clickhouse():
    """The statements against chdb tables made from publish.SCHEMAS: day bounds, unix
    seconds, hours, and a whole Parquet body."""
    chdb_session = pytest.importorskip("chdb.session")
    s = chdb_session.Session()
    s.query("CREATE DATABASE IF NOT EXISTS sigmondb_public")
    for t in NEW:
        tc = export._time_col(t)
        cols = ", ".join("`%s` %s" % (c, typ) for c, typ in publish.SCHEMAS[t])
        s.query("DROP TABLE IF EXISTS sigmondb_public.%s" % t)
        s.query("CREATE TABLE sigmondb_public.%s (%s) ENGINE = MergeTree ORDER BY tuple()"
                % (t, cols))
        # three rows: the last second of the day before, two in day D (two hours), and the
        # first second of the next day
        for when in (D - 1, D, D + 3 * H + 120, D + DAY):
            s.query("INSERT INTO sigmondb_public.%s (`%s`, built_at_utc) VALUES "
                    "(toDateTime(%d, 'UTC'), %d)" % (t, tc, when, D + DAY + 7))
        got = export._tsv(str(s.query(export.history_state_sql(t, D))))
        assert got == [2, 2, D, D + 3 * H + 120, D + DAY + 7, D + DAY + 7], t
        n, first = export._tsv(str(s.query(export.first_day_sql(t)).bytes().decode()))
        assert (n, first) == (4, D - 1), t
        body = s.query(export.history_sql(t, D)).bytes()
        assert body[:4] == body[-4:] == b"PAR1", t
        pq = pytest.importorskip("pyarrow.parquet")
        import io
        tab = pq.read_table(io.BytesIO(body))
        assert tab.num_rows == 2 and tab.column_names == [c for c, _ in publish.SCHEMAS[t]]
    s.close()


def test_a_driver_day_goes_out_after_swpc_and_is_rechecked_until_gfz_lets_go(tmp_path):
    root, lines = str(tmp_path), []
    rows = [_drv(D + H, -9.0), _drv(D + 2 * H, -7.0)]
    ch = FakeCh(_with(iono_driver=rows))
    first_out = D + DAY + 193 * H
    export.run(ch, root, first_out - 1)
    assert "2026-12-01" not in export._days(_index(root), "iono_driver")
    export.run(ch, root, first_out)
    e = export._days(_index(root), "iono_driver")["2026-12-01"]
    assert e["final"] is False and e["revision"] == 1 and e["rows"] == 2
    assert e["settles_utc"] == export._iso(D + DAY + 745 * H)
    assert _index(root)["settle_h_by_table"] == {"iono_driver": 745}
    # unchanged: the next run re-checks it and leaves the entry as it was
    export.run(ch, root, first_out + H)
    assert export._days(_index(root), "iono_driver")["2026-12-01"] == e
    # GFZ revises a value: a new revision, still not final
    ch.tables["iono_driver"] = [_drv(D + H, -4.0, built=first_out + 2 * H), rows[1]]
    export.run(ch, root, first_out + 2 * H)
    e2 = export._days(_index(root), "iono_driver")["2026-12-01"]
    assert e2["revision"] == 2 and e2["final"] is False
    assert [r["value"] for r in _rows_in(root, e2["file"])] == [-4.0, -7.0]
    # a source drops a value: the day shrinks, since it was never final
    ch.tables["iono_driver"] = ch.tables["iono_driver"][:1]
    assert export.run(ch, root, first_out + 3 * H, out=lines.append) == []
    e3 = export._days(_index(root), "iono_driver")["2026-12-01"]
    assert e3["revision"] == 3 and e3["rows"] == 1
    # past settles_utc, unchanged: final in place, no new revision, and no more re-checks
    export.run(ch, root, D + DAY + 745 * H)
    e4 = export._days(_index(root), "iono_driver")["2026-12-01"]
    assert e4["final"] is True and e4["revision"] == 3 and "settles_utc" not in e4
    assert e4["sha256"] == e3["sha256"]
    ch.sql.clear()
    export.run(ch, root, D + DAY + 746 * H)
    assert not [q for q in ch.sql if "iono_driver" in q and "toDateTime(%d," % D in q]
    # once final, the row guard applies again
    ch.tables["iono_driver"] = [_drv(D - DAY, 1.0)]
    fails = export.run(ch, root, D + DAY + 746 * H, days=[D])
    assert [m for t, d, m in fails if t == "iono_driver"] == [
        "iono_driver 2026-12-01: the archive holds 1 rows, the table 0; --force to replace"]


def test_mutation_without_the_recheck_a_driver_revision_never_reaches_the_archive(
        tmp_path, monkeypatch):
    """The re-check, not the schedule, carries GFZ's revision: switch it off and the same
    run leaves revision 1 in place."""
    root = str(tmp_path)
    ch = FakeCh(_with(iono_driver=[_drv(D + H, -9.0)]))
    t0 = D + DAY + 193 * H
    export.run(ch, root, t0)
    ch.tables["iono_driver"] = [_drv(D + H, -4.0, built=t0 + H)]
    monkeypatch.setattr(export, "recheck_days_due", lambda idx, table: [])
    export.run(ch, root, t0 + H)
    assert export._days(_index(root), "iono_driver")["2026-12-01"]["revision"] == 1
    monkeypatch.undo()
    export.run(ch, root, t0 + 2 * H)
    assert export._days(_index(root), "iono_driver")["2026-12-01"]["revision"] == 2


def test_a_day_listed_this_run_is_not_rechecked_in_the_same_run(tmp_path):
    root = str(tmp_path)
    ch = FakeCh(_with(iono_driver=[_drv(D + H, -9.0)]))
    export.run(ch, root, D + DAY + 193 * H)
    parquet = [q for q in ch.sql if q.endswith("FORMAT Parquet") and "iono_driver" in q]
    assert len(parquet) == 1


def test_by_hand_a_table_its_job_has_not_made_is_logged_not_failed(tmp_path):
    root, lines = str(tmp_path), []
    t = _tables([_listen(D + H)])
    t["iono_cell_hourly"] = [_cell(D + H)]
    ch = FakeCh(t)
    assert export.run(ch, root, D + 3 * DAY, days=[D], out=lines.append) == []
    assert "meteor_spot: no such table on this host yet; nothing to export" in lines
    assert export._days(_index(root), "iono_cell_hourly")["2026-12-01"]["rows"] == 1


# --- the monthly table (reach_prediction_monthly): one file per month ------------------------

M0 = 1_796_083_200          # 2026-12-01 00:00Z


class MonthCh:
    """sigmondb_public.reach_prediction_monthly on a fake host: rows {month 'YYYY-MM-DD',
    station, model, built_at_utc}; answers the monthly export's statements."""

    def __init__(self, rows, exists=True):
        self.rows, self.exists, self.sql = rows, exists, []

    def scrub(self, t):
        return t

    def _month(self, sql):
        m = re.search(r"month = toDate\('([\d-]+)'\)", sql)
        return [r for r in self.rows if r["month"] == m.group(1)]

    def run(self, sql, data=None):
        self.sql.append(sql)
        if sql.startswith("EXISTS TABLE"):
            want = sql.endswith(".reach_prediction_monthly") and self.exists
            return "1\n" if want else "0\n"
        if "reach_prediction_monthly" not in sql:
            raise AssertionError("unexpected statement: " + sql)   # the other tables: absent
        if "GROUP BY month" in sql:
            out = {}
            for r in self.rows:
                n, b0, b1 = out.get(r["month"], (0, None, None))
                b = r["built_at_utc"]
                out[r["month"]] = (n + 1, b if b0 is None else min(b0, b),
                                   b if b1 is None else max(b1, b))
            return "".join("%s\t%d\t%d\t%d\n" % ((m,) + v) for m, v in sorted(out.items()))
        rows = self._month(sql)
        assert sql.startswith("SELECT count(), uniqExact(station, model)")
        if not rows:
            return "0\t0\t0\t0\n"
        bs = [r["built_at_utc"] for r in rows]
        return "%d\t%d\t%d\t%d\n" % (len(rows), len({(r["station"], r["model"]) for r in rows}),
                                     min(bs), max(bs))

    def run_to(self, sql, f):
        self.sql.append(sql)
        assert sql.endswith("FORMAT Parquet")
        rows = self._month(sql)
        body = b"PAR1" + json.dumps(rows, sort_keys=True).encode() + b"PAR1"
        f.write(body)
        return {"bytes": len(body), "summary": {"result_rows": str(len(rows))}}


def _mrow(month, station, built, model="voacap"):
    return {"month": month, "station": station, "model": model, "built_at_utc": built}


def _only_months(monkeypatch):
    """Run the export over the monthly table alone (the others: absent tables)."""
    monkeypatch.setattr(export, "SNAPSHOT_TABLES", ())
    monkeypatch.setattr(export, "HISTORY_TABLES", ())


def test_the_monthly_table_goes_out_as_one_file_per_month():
    assert export.MONTH_TABLES == ("reach_prediction_monthly",)
    assert "reach_prediction_monthly" in export.EXPORT_TABLES
    assert "reach_prediction_monthly" not in export.HISTORY_TABLES
    assert export.month_file_rel("reach_prediction_monthly", "2026-12") == (
        "reach_prediction_monthly/reach_prediction_monthly_2026-12.parquet")
    q = export.month_sql("reach_prediction_monthly", "2026-12")
    assert "WHERE month = toDate('2026-12-01')" in q
    assert q.endswith("ORDER BY %s FORMAT Parquet" % publish.MONTH_ORDER[
        "reach_prediction_monthly"])
    assert export._cols("reach_prediction_monthly") in q


def test_a_month_goes_out_once_its_newest_set_is_36_h_old(tmp_path, monkeypatch):
    _only_months(monkeypatch)
    root = str(tmp_path)
    b = M0 + 2 * H
    ch = MonthCh([_mrow("2026-12-01", "T1", b), _mrow("2026-12-01", "T2", b)])
    export.run(ch, root, b + 36 * H - 1)
    assert "reach_prediction_monthly" not in _index(root)["tables"]      # still filling
    lines = []
    assert export.run(ch, root, b + 36 * H, out=lines.append) == []
    e = _index(root)["tables"]["reach_prediction_monthly"]["months"]["2026-12"]
    assert (e["rows"], e["sets"], e["revision"], e["built_at_utc"]) == (2, 2, 1, [b, b])
    assert e["file"] == "reach_prediction_monthly/reach_prediction_monthly_2026-12.parquet"
    assert [r["station"] for r in _rows_in(root, e["file"])] == ["T1", "T2"]
    assert any("reach_prediction_monthly 2026-12: 2 rows" in ln for ln in lines)
    # unchanged: never written again
    n = len(ch.sql)
    export.run(ch, root, b + 40 * H)
    assert not [q for q in ch.sql[n:] if q.endswith("FORMAT Parquet")]


def test_a_republished_month_goes_out_again_as_the_next_revision(tmp_path, monkeypatch):
    _only_months(monkeypatch)
    root = str(tmp_path)
    b = M0 + 2 * H
    ch = MonthCh([_mrow("2026-12-01", "T1", b), _mrow("2026-11-01", "T1", b - 30 * 86400)])
    export.run(ch, root, b + 36 * H)
    months = _index(root)["tables"]["reach_prediction_monthly"]["months"]
    assert sorted(months) == ["2026-11", "2026-12"]
    first = months["2026-12"]["sha256"]
    ch.rows = [_mrow("2026-12-01", "T1", b + 86400), _mrow("2026-12-01", "T2", b + 86400),
               _mrow("2026-11-01", "T1", b - 30 * 86400)]
    export.run(ch, root, b + 86400 + 35 * H)
    assert _index(root)["tables"]["reach_prediction_monthly"]["months"]["2026-12"][
        "revision"] == 1                                   # the new build still settling
    export.run(ch, root, b + 86400 + 36 * H)
    e = _index(root)["tables"]["reach_prediction_monthly"]["months"]["2026-12"]
    assert (e["revision"], e["rows"], e["sets"]) == (2, 2, 2)
    assert e["history"][0]["sha256"] == first
    assert _index(root)["tables"]["reach_prediction_monthly"]["months"]["2026-11"][
        "revision"] == 1


def test_no_monthly_table_yet_is_not_a_failure(tmp_path, monkeypatch):
    _only_months(monkeypatch)
    ch = MonthCh([], exists=False)
    assert export.run(ch, str(tmp_path), M0 + 40 * H) == []
    assert [q for q in ch.sql if not q.startswith("EXISTS")] == []
