"""sigmondb iono-driver: space-weather drivers into sigmondb_public.iono_driver.

The sources are trimmed copies of the real files (tests/fixtures/iono_driver/, fetched
2026-12-01).  The run goes against a fake public host that keeps rows by UTC-day partition;
the SQL runs in embedded ClickHouse (chdb) when it is installed, else those tests skip."""
import json
import os
import re
import sys
from datetime import datetime, timezone

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sigmondb import cli, iono_driver, publish  # noqa: E402
from sigmondb.iono_driver import DriverError  # noqa: E402

H = 3600
D = 86400
DEC01 = 1_796_083_200            # 2026-12-01 00:00Z
NOW = DEC01 + 15 * H             # 2026-12-01 15:00Z, after the fixtures' last samples
PASSWORD = "s3cret-Pa55word"
FIX = os.path.join(ROOT, "tests", "fixtures", "iono_driver")


def _fix(name):
    return open(os.path.join(FIX, name)).read()


TEXTS = {"gfz": _fix("gfz_nowcast.txt"), "xrays": _fix("xrays.json"),
         "flares": _fix("flares.json"), "dst": _fix("dst.json")}


def _t(s):
    return int(datetime.strptime(s, "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc).timestamp())


class FakeHost:
    """A public host that keeps iono_driver by UTC-day partition and answers the run's
    stored-rows reads from its rows."""

    def __init__(self):
        self.tables, self.log, self.fail_on = {}, [], None

    def run(self, sql, data=None):
        s = " ".join(sql.split())
        self.log.append(s)
        if self.fail_on and self.fail_on in s:
            raise publish.PublishError("HTTP 500 boom for u:%s" % PASSWORD)
        db = r"sigmondb_public\."
        if s.startswith("/* iono_driver:stored */"):
            where = re.search(r" WHERE (.*) FORMAT JSONEachRow$", s).group(1)
            terms = []
            for part in re.findall(r"\(([^()]*(?:\([^()]*\)[^()]*)*)\)", where):
                m = re.match(r"(?:measure = '(\w+)' AND )?time >= toDateTime\((\d+)\) AND "
                             r"time < toDateTime\((\d+)\)$", part)
                assert m, part
                terms.append((m.group(1), int(m.group(2)), int(m.group(3))))
            out = ""
            for r in self.rows():
                if any((m is None or r["measure"] == m) and a <= r["time"] < b
                       for m, a, b in terms):
                    out += json.dumps(r) + "\n"
            return out
        m = re.match(r"CREATE TABLE (IF NOT EXISTS )?%s(\w+) \(.*\) ENGINE = MergeTree "
                     r"PARTITION BY toDate\(time\) ORDER BY \(measure, time\)$" % db, s)
        if m:
            if m.group(2) in self.tables:
                assert m.group(1), "TABLE_ALREADY_EXISTS"
            else:
                self.tables[m.group(2)] = {}
            return ""
        m = re.match(r"DROP TABLE (IF EXISTS )?%s(\w+)$" % db, s)
        if m:
            self.tables.pop(m.group(2), None)
            return ""
        m = re.match(r"INSERT INTO %s(\w+) FORMAT JSONEachRow$" % db, s)
        if m:
            for ln in data.splitlines():
                r = json.loads(ln)
                self.tables[m.group(1)].setdefault(publish.partition_id(r["time"]),
                                                   []).append(r)
            return ""
        m = re.match(r"SELECT DISTINCT _partition_id FROM %s(\w+) FORMAT TSV$" % db, s)
        if m:
            return "".join(p + "\n" for p, rows in self.tables.get(m.group(1), {}).items()
                           if rows)
        m = re.match(r"ALTER TABLE %s(\w+) REPLACE PARTITION ID '(\d{8})' FROM %s(\w+)$"
                     % (db, db), s)
        if m:
            self.tables[m.group(1)][m.group(2)] = list(self.tables[m.group(3)][m.group(2)])
            return ""
        m = re.match(r"ALTER TABLE %s(\w+) DROP PARTITION ID '(\d{8})'$" % db, s)
        if m:
            self.tables[m.group(1)].pop(m.group(2), None)
            return ""
        m = re.match(r"EXISTS TABLE %s(\w+)$" % db, s)
        if m:
            return "1\n" if m.group(1) in self.tables else "0\n"
        m = re.match(r"SELECT DISTINCT _partition_id FROM %s(\w+) WHERE time < (\d+) "
                     r"FORMAT TSV$" % db, s)
        if m:
            cut = int(m.group(2))
            return "".join(p + "\n" for p, rows in self.tables[m.group(1)].items()
                           if any(r["time"] < cut for r in rows))
        raise AssertionError("fake does not know: %s" % s)

    def rows(self):
        return [r for rows in self.tables.get("iono_driver", {}).values() for r in rows]

    def get(self, measure, t):
        hits = [r for r in self.rows() if r["measure"] == measure and r["time"] == t]
        assert len(hits) <= 1
        return hits[0] if hits else None

    def count(self, measure):
        return sum(1 for r in self.rows() if r["measure"] == measure)

    def writes(self):
        return [s for s in self.log if s.startswith(("INSERT", "ALTER", "CREATE", "DROP"))]

    def replaced(self):
        return sorted(re.search(r"ID '(\d{8})'", s).group(1) for s in self.log
                      if "REPLACE PARTITION" in s)


class _Scrubbed:
    def __init__(self, host, password):
        self.host, self.password = host, password

    def run(self, sql, data=None):
        return self.host.run(sql, data)

    def scrub(self, text):
        return text.replace(self.password, "***")


def _run(hosts, now=NOW, texts=None, **kw):
    """One run against `hosts` ({name: FakeHost}); (source fails, host fails, lines)."""
    lines = []
    real = publish.ChHttp
    publish.ChHttp = lambda base, user, password, timeout=30.0, urlopen=None: _Scrubbed(
        hosts[base], password)
    try:
        sf, hf = iono_driver.run(list(hosts), "u", PASSWORD, now=now,
                                 texts=dict(TEXTS, **(texts or {})), out=lines.append, **kw)
    finally:
        publish.ChHttp = real
    return sf, hf, lines


# --- the contract -----------------------------------------------------------------------------

def test_schema_is_the_pages_contract_and_stays_out_of_publish_and_export():
    assert iono_driver.SCHEMA == [
        ("time", "DateTime('UTC')"), ("measure", "LowCardinality(String)"),
        ("value", "Float64"), ("label", "String"), ("provisional", "UInt8"),
        ("source", "LowCardinality(String)"), ("built_at_utc", "DateTime('UTC')")]
    assert "iono_driver" not in publish.ALL_TABLES
    sql = publish._history_create_sql("iono_driver", "iono_driver", iono_driver.SCHEMA)
    assert "PARTITION BY toDate(time) ORDER BY (measure, time)" in sql
    assert set(iono_driver.MEASURES) == {m for ms in iono_driver.SOURCE_MEASURES.values()
                                         for m in ms}


# --- parsing each source ------------------------------------------------------------------

def test_gfz_gives_f107_daily_and_kp_ap_3_hourly_nowcast_provisional():
    f = iono_driver.parse_gfz(TEXTS["gfz"])
    by = {(r["measure"], r["time"]): r for r in f.rows}
    nov28 = _t("2026-11-28T00:00")
    assert by[("f107", nov28)]["value"] == 100.6
    assert by[("kp", nov28)]["value"] == 4.0 and by[("ap", nov28)]["value"] == 27.0
    assert by[("kp", nov28 + 21 * H)]["value"] == 3.333
    # 2026-12-01: no F10.7 yet, five Kp/ap intervals, three missing
    assert ("f107", DEC01) not in by
    assert sorted(t for m, t in by if m == "kp" and t >= DEC01) == [
        DEC01 + 3 * H * i for i in range(5)]
    assert f.skipped == 1 + 3 + 3
    assert {r["provisional"] for r in f.rows} == {1}            # D=0 throughout
    assert {r["source"] for r in f.rows} == {"GFZ"} and {r["label"] for r in f.rows} == {""}
    assert f.coverage["kp"] == (_t("2026-11-28T00:00"), DEC01 + D)


def test_gfz_definitive_day_is_not_provisional():
    text = TEXTS["gfz"].replace("100.6     97.9 0", "100.6     97.9 2")
    by = {(r["measure"], r["time"]): r for r in iono_driver.parse_gfz(text).rows}
    nov28 = _t("2026-11-28T00:00")
    assert by[("kp", nov28)]["provisional"] == 0 and by[("f107", nov28)]["provisional"] == 0
    assert by[("kp", nov28 + D)]["provisional"] == 1


def test_xrays_two_bands_one_minute_zero_flux_skipped():
    f = iono_driver.parse_xrays(TEXTS["xrays"])
    by = {(r["measure"], r["time"]): r for r in f.rows}
    t = _t("2026-11-30T23:57")
    assert by[("xray_long", t)]["value"] > by[("xray_short", t)]["value"] > 0
    assert ("xray_long", _t("2026-11-24T15:25")) not in by          # flux 0.0 in the file
    assert f.skipped == 2
    assert {r["provisional"] for r in f.rows} == {0}           # the record we keep
    assert {r["source"] for r in f.rows} == {"SWPC GOES"}
    assert f.coverage["xray_long"] == (_t("2026-11-24T15:25"), _t("2026-12-01T14:46") + 60)
    assert len(f.rows) == 2 * 6 + 2   # 23:57..00:02 both bands, and the last minute


def test_flares_carry_their_class_at_the_peak_time():
    f = iono_driver.parse_flares(TEXTS["flares"], now=NOW)
    assert [(r["time"], r["label"]) for r in f.rows][:3] == [
        (_t("2026-11-25T02:31"), "B2.0"), (_t("2026-11-25T02:52"), "B6.4"),
        (_t("2026-11-25T04:33"), "B2.2")]
    r = f.rows[0]
    assert r["measure"] == "flare" and r["value"] == pytest.approx(2.0766513841863343e-07)
    assert r["provisional"] == 0 and r["source"] == "SWPC GOES"
    assert f.coverage["flare"] == (_t("2026-11-25T02:24"), NOW + 1)
    # an empty answer covers nothing: no stored flare is dropped on it
    assert iono_driver.parse_flares("[]", now=NOW).coverage == {}


def test_dst_hourly_real_time_and_both_json_shapes():
    f = iono_driver.parse_dst(TEXTS["dst"])
    by = {r["time"]: r for r in f.rows}
    assert by[_t("2026-12-01T14:00")]["value"] == -1.0
    assert {r["provisional"] for r in f.rows} == {1}           # real-time: Kyoto revises it
    assert {r["source"] for r in f.rows} == {"SWPC Kyoto Dst"}
    assert f.coverage["dst"] == (_t("2026-11-30T20:00"), _t("2026-12-01T15:00"))
    table = json.dumps([["time_tag", "dst"], ["2026-12-01 13:00:00", "3"],
                        ["2026-12-01 14:00:00", None]])
    g = iono_driver.parse_dst(table)
    assert [(r["time"], r["value"]) for r in g.rows] == [(_t("2026-12-01T13:00"), 3.0)]


def test_a_value_out_of_range_or_a_bad_file_refuses_the_source():
    with pytest.raises(DriverError, match="outside"):
        iono_driver.parse_dst(json.dumps([{"time_tag": "2026-12-01T00:00:00", "dst": 5000}]))
    with pytest.raises(DriverError, match="not JSON"):
        iono_driver.parse_xrays("<html>503</html>")
    with pytest.raises(DriverError, match="no data rows"):
        iono_driver.parse_gfz("# only a header\n")
    with pytest.raises(DriverError, match="class"):
        iono_driver.parse_flares(json.dumps([{"begin_time": "2026-12-01T00:00:00Z",
                                              "max_time": "2026-12-01T00:05:00Z",
                                              "max_class": "Q9", "max_xrlong": 1e-6}]))


# --- the run ------------------------------------------------------------------------------

def test_first_run_writes_every_covered_day_whole():
    host = FakeHost()
    sf, hf, lines = _run({"h": host})
    assert sf == [] and hf == []
    assert host.count("xray_long") == 7 and host.count("xray_short") == 7
    assert host.count("flare") == 4 and host.count("dst") == 19
    assert host.count("f107") == 3 and host.count("kp") == 29 and host.count("ap") == 29
    # the files span 2026-11-24..12-01, but 11-24, 11-26 and 11-27 hold no row of theirs
    assert host.replaced() == ["20261125", "20261128", "20261129", "20261130", "20261201"]
    assert {r["built_at_utc"] for r in host.rows()} == {NOW}
    assert host.get("flare", _t("2026-11-30T18:11"))["label"] == "B5.3"
    assert all(r["label"] == "" for r in host.rows() if r["measure"] != "flare")
    assert "PASSWORD" not in " ".join(lines)


def test_a_second_run_with_the_same_files_writes_nothing():
    host = FakeHost()
    _run({"h": host})
    n = len(host.writes())
    sf, hf, lines = _run({"h": host}, now=NOW + 600)
    assert len(host.writes()) == n and any("up to date" in ln for ln in lines)


def test_a_revised_value_rewrites_only_its_day_and_wins():
    host = FakeHost()
    _run({"h": host})
    host.log.clear()
    dst = json.loads(TEXTS["dst"])
    for e in dst:
        if e["time_tag"] == "2026-11-30T21:00:00":
            e["dst"] = -42
    _run({"h": host}, texts={"dst": json.dumps(dst)})
    assert host.replaced() == ["20261130"]
    assert host.get("dst", _t("2026-11-30T21:00"))["value"] == -42.0
    # the day's other measures came back whole, with their first built_at
    assert host.get("xray_long", _t("2026-11-30T23:58"))["built_at_utc"] == NOW
    assert host.count("xray_long") == 7 and host.count("kp") == 29


def test_one_source_failing_still_writes_the_others_and_keeps_its_rows():
    host = FakeHost()
    _run({"h": host})
    gfz = TEXTS["gfz"].replace("102.2     99.4 0", "103.3     99.4 0")    # 11-30 revised
    sf, hf, lines = _run({"h": host}, texts={"gfz": gfz,
                                             "xrays": DriverError("xrays fetch failed: 503")})
    assert [s for s, _ in sf] == ["xrays"] and hf == []
    assert any("xrays: FAILED" in ln and "stored rows are kept" in ln for ln in lines)
    assert host.get("f107", _t("2026-11-30T00:00"))["value"] == 103.3
    # 11-30 was rewritten, and its X-ray rows survived the failed fetch
    assert host.count("xray_long") == 7 and host.get("xray_short", _t("2026-11-30T23:59"))


def test_first_run_with_a_failed_source_writes_the_rest():
    host = FakeHost()
    sf, hf, _ = _run({"h": host}, texts={"gfz": "<html>gone</html>"})
    assert [s for s, _ in sf] == ["gfz"] and hf == []
    assert host.count("kp") == 0 and host.count("xray_long") == 7 and host.count("dst") == 19


def test_every_source_failing_writes_nothing():
    host = FakeHost()
    bad = {s: DriverError("%s down" % s) for s in iono_driver.SOURCES}
    with pytest.raises(DriverError, match="every source failed"):
        _run({"h": host}, texts=bad)
    assert host.writes() == []


def test_the_sliding_window_keeps_stored_rows_before_the_files_first_sample():
    host = FakeHost()
    _run({"h": host})
    host.log.clear()
    xr = [e for e in json.loads(TEXTS["xrays"]) if e["time_tag"] >= "2026-12-01T00:00"]
    xr.append(dict(xr[-1], time_tag="2026-12-01T14:47:00Z"))
    sf, hf, _ = _run({"h": host}, now=NOW + 600, texts={"xrays": json.dumps(xr)})
    # 2026-11-30's minutes, outside the new file's span, are still there
    assert host.get("xray_long", _t("2026-11-30T23:57"))
    assert host.get("xray_long", _t("2026-12-01T14:47"))
    assert host.replaced() == ["20261201"]


def test_a_sample_gone_from_inside_the_span_goes():
    host = FakeHost()
    _run({"h": host})
    xr = [e for e in json.loads(TEXTS["xrays"]) if e["time_tag"] != "2026-12-01T00:01:00Z"]
    _run({"h": host}, texts={"xrays": json.dumps(xr)})
    assert host.get("xray_long", DEC01 + 60) is None
    assert host.get("xray_long", DEC01 + 120)


def test_no_partial_day_when_the_kept_rows_cannot_be_read():
    host = FakeHost()
    _run({"h": host})
    before = sorted(json.dumps(r, sort_keys=True) for r in host.rows())
    host.log.clear()
    dst = json.loads(TEXTS["dst"])
    dst[0]["dst"] = 77
    host.fail_on = "/* iono_driver:stored */ SELECT toUInt32(time) AS time, measure, value, " \
                   "label, provisional, source, toUInt32(built_at_utc) AS built_at_utc FROM " \
                   "sigmondb_public.iono_driver WHERE (time >= "
    sf, hf, lines = _run({"h": host}, texts={"dst": json.dumps(dst)})
    assert len(hf) == 1 and PASSWORD not in hf[0][1] and "***" in hf[0][1]
    assert host.writes() == []
    assert sorted(json.dumps(r, sort_keys=True) for r in host.rows()) == before


def test_one_host_failing_does_not_stop_the_next():
    bad, good = FakeHost(), FakeHost()
    bad.fail_on = "INSERT INTO"
    sf, hf, lines = _run({"a": bad, "b": good})
    assert [h for h, _ in hf] == ["a"] and good.count("dst") == 19
    assert bad.rows() == []


def test_force_rewrites_every_covered_day():
    host = FakeHost()
    _run({"h": host})
    host.log.clear()
    _run({"h": host}, force=True)
    touched = sorted(re.search(r"ID '(\d{8})'", s).group(1) for s in host.log
                     if "PARTITION ID" in s)
    assert touched == ["202611%02d" % d for d in range(24, 31)] + ["20261201"]


def test_dry_run_reads_and_writes_nothing():
    host = FakeHost()
    sf, hf, lines = _run({"h": host}, dry_run=True)
    assert host.writes() == [] and any("dry run, would replace 5 day(s)" in ln for ln in lines)


def test_retention_drops_days_older_than_the_limit():
    host = FakeHost()
    _run({"h": host})
    old = DEC01 - 400 * D
    host.tables["iono_driver"]["20251027"] = [dict(host.rows()[0], time=old)]
    dst = json.loads(TEXTS["dst"])
    dst[-1]["dst"] = 9
    _run({"h": host}, texts={"dst": json.dumps(dst)})
    assert "20251027" not in host.tables["iono_driver"]


# --- the verb -------------------------------------------------------------------------------

def _env(monkeypatch, tmp_path):
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    for k, v in (("CH_PUB_USER", "u"), ("CH_PUB_PASSWORD", PASSWORD), ("CH_PUB_HOSTS", "h")):
        monkeypatch.setenv(k, v)


def _fetch_fixtures(monkeypatch, broken=()):
    def fake(source, url=None, timeout=60.0, urlopen=None):
        if source in broken:
            raise DriverError("%s fetch failed (x): OSError: unreachable" % source)
        return TEXTS[source]
    monkeypatch.setattr(iono_driver, "fetch", fake)


def test_cli_needs_the_publisher_environment_unless_dry_run(monkeypatch, tmp_path, capsys):
    for k in ("CH_PUB_USER", "CH_PUB_PASSWORD", "CH_PUB_HOSTS"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    assert cli.main(["iono-driver"]) == 2
    assert "CH_PUB_USER" in capsys.readouterr().err
    _fetch_fixtures(monkeypatch)
    assert cli.main(["iono-driver", "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "fetch and parse only" in out and "xray_long 7" in out


def test_cli_exit_codes(monkeypatch, tmp_path, capsys):
    _env(monkeypatch, tmp_path)
    host = FakeHost()
    monkeypatch.setattr(publish, "ChHttp", lambda *a, **k: _Scrubbed(host, PASSWORD))
    _fetch_fixtures(monkeypatch, broken=("gfz",))
    assert cli.main(["iono-driver"]) == 0               # a source down: the rest written
    err = capsys.readouterr().err
    assert "1 of 4 source(s) FAILED: gfz" in err and host.count("dst") == 19
    _fetch_fixtures(monkeypatch, broken=iono_driver.SOURCES)
    assert cli.main(["iono-driver"]) == 1               # nothing could be written
    assert "every source failed" in capsys.readouterr().err
    _fetch_fixtures(monkeypatch)
    host.fail_on = "EXISTS TABLE"
    assert cli.main(["iono-driver"]) == 1               # the only host failed
    assert PASSWORD not in capsys.readouterr().err


def test_cli_held_lock_skips(monkeypatch, tmp_path, capsys):
    _env(monkeypatch, tmp_path)
    held = cli._try_lock(cli.chirp_state_lock_dir(), cli.IONO_DRIVER_LOCK_NAME)
    try:
        assert cli.main(["iono-driver"]) == 0
        assert "skipped" in capsys.readouterr().out
    finally:
        os.close(held)


def test_cli_passes_urls_and_options(monkeypatch, tmp_path):
    _env(monkeypatch, tmp_path)
    seen, urls = {}, {}

    def fake_run(hosts, user, password, fetchers=None, **kw):
        seen.update(kw, hosts=hosts)
        for s, f in fetchers.items():
            f()
        return [], []

    def fake_fetch(source, url=None, timeout=60.0, urlopen=None):
        urls[source] = (url, timeout)
        return ""
    monkeypatch.setattr(iono_driver, "run", fake_run)
    monkeypatch.setattr(iono_driver, "fetch", fake_fetch)
    assert cli.main(["iono-driver", "--dry-run", "--dst-url", "http://x/dst", "--timeout",
                     "9"]) == 0
    assert seen["hosts"] == ["h"] and seen["dry_run"] and seen["retention_days"] == 365
    assert urls["dst"] == ("http://x/dst", 9.0) and urls["gfz"] == (None, 9.0)


def test_units_run_from_the_publisher_venv_every_10_minutes():
    svc = open(os.path.join(ROOT, "sigmondb-iono-driver.service")).read()
    tmr = open(os.path.join(ROOT, "sigmondb-iono-driver.timer")).read()
    assert "ExecStart=/opt/wsprdaemon-server/venv/bin/python -m sigmondb iono-driver" in svc
    assert "EnvironmentFile=/home/wsprdaemon/.config/sigmondb-public.env" in svc
    assert "ReadWritePaths=/home/wsprdaemon/.local/state/sigmondb" in svc
    assert "OnCalendar=*-*-* *:05/10:00 UTC" in tmr


def test_the_job_imports_only_the_stdlib():
    import ast
    std = set(sys.stdlib_module_names)
    for name in ("iono_driver.py", "iono_model.py", "publish.py"):
        tree = ast.parse(open(os.path.join(ROOT, "sigmondb", name)).read())
        for node in tree.body:     # module level only: iono_model imports PyIRI lazily
            if isinstance(node, ast.Import):
                mods = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                mods = [node.module or ""]
            else:
                continue
            for m in mods:
                assert m.split(".")[0] in std | {"sigmondb"}, (name, m)


def test_public_web_may_read_the_table():
    sql = re.sub(r"--[^\n]*", "", open(os.path.join(ROOT, "sigmondb", "sql",
                                                    "public_web_grants.sql")).read())
    granted = re.findall(r"GRANT SELECT ON (\S+) TO public_web;", sql)
    assert iono_driver.DATABASE == "sigmondb_public"
    assert any(g in ("sigmondb_public.*", "sigmondb_public.iono_driver") for g in granted)
    assert not re.search(r"REVOKE SELECT ON sigmondb_public", sql)


# --- the SQL, in embedded ClickHouse ------------------------------------------------------

class _ChdbCh:
    def __init__(self, s):
        self.s = s

    def run(self, sql, data=None):
        if data is not None:
            sql = sql + " " + data
        if sql.lstrip().startswith(("SELECT", "/*", "EXISTS")):
            fmt = "JSONEachRow" if "FORMAT JSONEachRow" in sql else "TSV"
            return str(self.s.query(sql, fmt))
        self.s.query(sql)
        return ""

    def scrub(self, text):
        return text


def test_chdb_table_skip_revision_and_the_pages_queries():
    chdb_session = pytest.importorskip("chdb.session")
    s = chdb_session.Session()
    s.query("CREATE DATABASE IF NOT EXISTS sigmondb_public")
    s.query("DROP TABLE IF EXISTS sigmondb_public.iono_driver")
    ch = _ChdbCh(s)
    real = publish.ChHttp
    publish.ChHttp = lambda *a, **k: ch
    q = lambda sql: str(s.query(sql, "TSV")).strip()   # noqa: E731
    try:
        lines = []
        sf, hf = iono_driver.run(["h"], "u", "p", now=NOW, texts=TEXTS, out=lines.append)
        assert sf == [] and hf == [], lines
        assert q("SELECT count() FROM sigmondb_public.iono_driver") == str(7 + 7 + 4 + 19 + 3
                                                                           + 29 + 29)
        assert q("SELECT count() FROM (SELECT DISTINCT _partition_id FROM "
                 "sigmondb_public.iono_driver)") == "5"
        assert q("SELECT partition_key, sorting_key FROM system.tables WHERE database = "
                 "'sigmondb_public' AND name = 'iono_driver'") == "toDate(time)\tmeasure, time"
        # read back exactly: a second run finds every day unchanged
        lines = []
        iono_driver.run(["h"], "u", "p", now=NOW + 600, texts=TEXTS, out=lines.append)
        assert any("up to date" in ln for ln in lines), lines
        # a revision rewrites its day, the revised value wins, the rest stays
        dst = json.loads(TEXTS["dst"])
        dst[-1]["dst"] = -55
        iono_driver.run(["h"], "u", "p", now=NOW + 1200, texts=dict(TEXTS, dst=json.dumps(dst)),
                        out=lambda x: None)
    finally:
        publish.ChHttp = real
    assert q("SELECT value FROM sigmondb_public.iono_driver WHERE measure = 'dst' AND "
             "time = %d" % (DEC01 + 14 * H)) == "-55"
    assert q("SELECT count() FROM sigmondb_public.iono_driver WHERE measure = 'dst'") == "19"
    assert q("SELECT count() FROM sigmondb_public.iono_driver WHERE toDate(time) = "
             "'2026-12-01'") == str(4 + 4 + 15 + 5 + 5)
    # the page's two queries
    a, b = DEC01 - 2 * D, DEC01 + D
    rows = json.loads(str(s.query(
        "SELECT toUInt32(time) AS t, measure, value, label, provisional FROM "
        "sigmondb_public.iono_driver WHERE time >= %d AND time < %d AND measure IN "
        "('f107','kp','dst','flare') ORDER BY measure, t FORMAT JSONCompact" % (a, b),
        "JSONCompact")))["data"]
    ms = [r[1] for r in rows]
    assert ms == sorted(ms) and set(ms) == {"f107", "kp", "dst", "flare"}
    flare = [r for r in rows if r[1] == "flare"]
    assert flare == [[_t("2026-11-30T18:11"), "flare", pytest.approx(5.396977940108627e-07),
                      "B5.3", 0]]
    f107 = [r for r in rows if r[1] == "f107"]
    assert f107 == [[_t("2026-11-29T00:00"), "f107", 101.9, "", 1],
                    [_t("2026-11-30T00:00"), "f107", 102.2, "", 1]]
    x = json.loads(str(s.query(
        "SELECT toUInt32(toStartOfInterval(time, INTERVAL 5 MINUTE)) AS t, measure, "
        "max(value) AS value FROM sigmondb_public.iono_driver WHERE time >= %d AND time < %d "
        "AND measure IN ('xray_long','xray_short') GROUP BY t, measure ORDER BY measure, t "
        "FORMAT JSONCompact" % (a, b), "JSONCompact")))["data"]
    assert [r[:2] for r in x] == [
        [_t("2026-11-30T23:55"), "xray_long"], [DEC01, "xray_long"],
        [_t("2026-12-01T14:45"), "xray_long"],
        [_t("2026-11-30T23:55"), "xray_short"], [DEC01, "xray_short"],
        [_t("2026-12-01T14:45"), "xray_short"]]
    # retention on the DateTime column: a day 400 days back goes
    s.query("INSERT INTO sigmondb_public.iono_driver VALUES (%d, 'kp', 1, '', 0, 'GFZ', 0)"
            % (DEC01 - 400 * D))
    publish.replace_days(ch, "iono_driver", [], [], now=NOW, schema=iono_driver.SCHEMA)
    assert q("SELECT count() FROM sigmondb_public.iono_driver WHERE time < %d"
             % (DEC01 - 300 * D)) == "0"


def test_dst_time_is_the_start_of_the_hour_it_averages():
    """Kyoto's real-time page, 2026-12-01 15:00 UT, day 1, columns 1, 2 and 14 (the hours
    ending 01, 02 and 14 UT) read -4, -7 and 3 nT; SWPC tags those values 00:00, 01:00 and
    13:00, the hours' starts, and the table keeps the tag."""
    kyoto_col = {1: -4, 2: -7, 14: 3}
    by = {r["time"]: r["value"] for r in iono_driver.parse_dst(TEXTS["dst"]).rows}
    for col, v in kyoto_col.items():
        assert by[DEC01 + (col - 1) * H] == v


def test_only_dst_and_non_definitive_gfz_rows_read_provisional():
    host = FakeHost()
    _run({"h": host})
    prov = {}
    for r in host.rows():
        prov.setdefault(r["measure"], set()).add(r["provisional"])
    assert prov == {"xray_long": {0}, "xray_short": {0}, "flare": {0}, "dst": {1},
                    "f107": {1}, "kp": {1}, "ap": {1}}
