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

    def scrub(self, text):
        return text

    def _rows(self, sql):
        m = re.search(r"FROM sigmondb_public\.(\w+)", sql)
        rows = self.tables[m.group(1)]
        w = re.search(r"hour_utc >= (\d+) AND hour_utc < (\d+)", sql)
        if w:
            lo, hi = int(w.group(1)), int(w.group(2))
            rows = [r for r in rows if lo <= r["hour_utc"] < hi]
        return rows

    def run(self, sql, data=None):
        self.sql.append(sql)
        m = re.match(r"EXISTS TABLE sigmondb_public\.(\w+)$", sql)
        if m:
            return "1\n" if m.group(1) in self.tables else "0\n"
        if self.on_state is not None:
            self.on_state(sql)
        rows = self._rows(sql)
        if sql.startswith("SELECT count(), uniqExact(hour_utc)"):
            if not rows:
                return "0\t0\t0\t0\t0\t0\n"
            hs = [r["hour_utc"] for r in rows]
            bs = [r["built_at_utc"] for r in rows]
            return "%d\t%d\t%r\t%r\t%r\t%r\n" % (len(rows), len(set(hs)), min(hs), max(hs),
                                                min(bs), max(bs))
        if sql.startswith("SELECT count(), min(hour_utc)"):
            return "%d\t%r\n" % (len(rows), min((r["hour_utc"] for r in rows), default=0))
        if sql.startswith("SELECT count(), min(built_at_utc)"):
            bs = [r["built_at_utc"] for r in rows] or [0]
            return "%d\t%r\t%r\n" % (len(rows), min(bs), max(bs))
        raise AssertionError("unexpected statement: " + sql)

    def run_to(self, sql, f):
        self.sql.append(sql)
        assert sql.endswith("FORMAT Parquet")
        body = b"PAR1" + json.dumps(self._rows(sql), sort_keys=True).encode() + b"PAR1"
        f.write(body)
        return len(body)


def _listen(hour, built=D + 5 * H):
    return {"hour_utc": float(hour), "rx_id": "AC0G/B4", "built_at_utc": built}


def _snap(built):
    return [{"reporter_id": "AC0G/B4", "built_at_utc": built}]


def _tables(history=None, built=D + 300.0):
    t = {name: _snap(built) for name in publish.TABLES}
    t["heard_path_hourly"] = list(history or [])
    t["heard_listen_hourly"] = list(history or [])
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
    allowed = set(publish.ALL_TABLES)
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
    assert set(_index(root)["tables"]) >= set(publish.TABLES)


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
        assert export.run(FakeCh(_tables()), root, D + 30 * 60) == [("*", "*", "locked")]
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


def test_run_to_streams_the_body_in_chunks():
    sent = []

    def urlopen(req, timeout=None):
        sent.append(req)
        return _Resp(b"PAR1" + b"x" * 10 + b"PAR1")
    ch = publish.ChHttp("http://h:8123", "public_web", "", urlopen=urlopen)
    buf = []

    class W:
        def write(self, b):
            buf.append(b)
    assert ch.run_to("SELECT 1 FORMAT Parquet", W(), chunk=5) == 18
    assert b"".join(buf) == b"PAR1" + b"x" * 10 + b"PAR1" and len(buf) == 4
    assert sent[0].data == b"SELECT 1 FORMAT Parquet"


def test_cli_export_wants_from_and_to_together(tmp_path, capsys):
    assert cli.main(["export", "--dir", str(tmp_path), "--from", "2026-11-30"]) == 2
    assert "go together" in capsys.readouterr().err


def test_cli_export_passes_days_and_lag(monkeypatch, tmp_path):
    seen = {}

    def fake_run(ch, root, now, days=None, lag_h=None, out=print):
        seen.update(root=root, days=days, lag_h=lag_h, user=ch._auth)
        return []
    monkeypatch.setattr(export, "run", fake_run)
    assert cli.main(["export", "--dir", str(tmp_path), "--from", "2026-11-29",
                     "--to", "2026-11-30", "--lag-h", "8"]) == 0
    assert seen["days"] == [D - 2 * DAY, D - DAY] and seen["lag_h"] == 8.0
    assert seen["root"] == str(tmp_path)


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
    assert s["NoNewPrivileges"] == "true" and s["SyslogIdentifier"] == "sigmondb-export"
    assert s["Nice"] == "10" and s["IOSchedulingClass"] == "idle"
    assert "EnvironmentFile" not in s           # no credentials: public_web has no password
    assert "sigmondb-publish.service" in u["Unit"]["After"].split()
    assert "Wants" not in u["Unit"] and "Requires" not in u["Unit"]
    t = _unit("sigmondb-export.timer")["Timer"]
    assert t["OnCalendar"] == "*-*-* *:30:00 UTC" and t["Persistent"] == "true"
    assert t["Unit"] == "sigmondb-export.service"
    pub = _unit("sigmondb-publish.service")["Unit"]
    assert "sigmondb-export.service" not in pub.get("Wants", "")
