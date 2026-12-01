"""sigmondb publish: meteor_spot, PSK Reporter's meteor-scatter spots (sigmondb/meteor.py).

The builder runs on synthetic query rows.  The source query, replace_days and the page's
query run in embedded ClickHouse (chdb) when it is installed, against a pskreporter.rx made
like wd30's (SHOW CREATE TABLE, 2026-12-01); without chdb those tests skip."""
import json
import math
import os
import re
import sys
from datetime import datetime, timezone

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sigmondb import cli, meteor, publish  # noqa: E402

DAY = 1_796_083_200          # 2026-12-01 00:00Z
H = 3600
D = 86400
NOW = DAY + 5 * H + 120      # 05:02Z, the timer's minute
CALLS = ("K0TX", "W9RX", "DL1ABC", "G4XYZ")


def _spot(**kw):
    s = dict(t=DAY + 600, mode="MSK144", band="50", freq_hz=50260000, tx_lat=40.0,
             tx_lon=-95.0, rx_lat=42.0, rx_lon=-85.0, distance_km=900, snr=3, located=1)
    s.update(kw)
    return s


def _vector_midpoint(lat1, lon1, lat2, lon2):
    """An independent reference: the normalised sum of the two unit vectors."""
    v = [0.0, 0.0, 0.0]
    for la, lo in ((lat1, lon1), (lat2, lon2)):
        p, l = math.radians(la), math.radians(lo)
        v[0] += math.cos(p) * math.cos(l)
        v[1] += math.cos(p) * math.sin(l)
        v[2] += math.sin(p)
    return (math.degrees(math.atan2(v[2], math.hypot(v[0], v[1]))),
            math.degrees(math.atan2(v[1], v[0])))


# --- the builder --------------------------------------------------------------------------

@pytest.mark.parametrize("ends,want", [
    ((0.0, 0.0, 0.0, 90.0), (0.0, 45.0)),
    ((0.0, 170.0, 0.0, -170.0), (0.0, -180.0)),        # across 180: lon 180 reads -180
    ((10.0, 179.0, 10.0, -179.0), (10.0, -180.0)),
    ((0.0, 179.97, 0.0, 179.95), (0.0, -180.0)),      # 179.96 rounds to 180: reads -180
    ((50.0, 175.0, 50.0, -165.0), None),                # midpoint lon -175, east of the line
    ((52.0, -1.0, 40.0, 9.0), None),                    # a 6 m path, England to Sardinia
    ((40.0, -100.0, 45.0, -80.0), None),
])
def test_midpoint_on_known_pairs(ends, want):
    lat, lon = meteor.midpoint(*ends)
    if want is None:
        rl, ro = _vector_midpoint(*ends)
        want = (round(rl, 1), round(ro, 1))
    assert (lat, lon) == pytest.approx(want, abs=0.051)
    assert -180.0 <= lon < 180.0 and lat == round(lat, 1) and lon == round(lon, 1)


def test_midpoint_across_180_lies_on_the_short_side():
    lat, lon = meteor.midpoint(50.0, 175.0, 50.0, -165.0)
    assert lon == pytest.approx(-175.0, abs=0.05) and lat > 50.0


def test_distance_cut_keeps_2400_km_and_counts_what_it_drops():
    rows, dropped = meteor.build_rows(
        [_spot(distance_km=2400), _spot(distance_km=2401), _spot(distance_km=7501),
         _spot(distance_km=300), _spot(distance_km=299), _spot(distance_km=23),
         _spot(distance_km=0, located=0, tx_lat=0.0, tx_lon=0.0),
         _spot(band="-1", freq_hz=0)], NOW)
    assert [r["distance_km"] for r in rows] == [2400, 300]
    assert dropped == {"no_locator": 1, "no_freq": 1, "too_near": 2, "too_far": 2}


def test_rows_carry_the_contract_columns_and_no_callsign_or_end():
    names = [c for c, _ in publish.SCHEMAS["meteor_spot"]]
    assert names == ["time", "mode", "band", "freq_hz", "mid_lat", "mid_lon", "distance_km",
                     "snr", "source", "built_at_utc"]
    assert dict(publish.SCHEMAS["meteor_spot"]) == {
        "time": "DateTime('UTC')", "mode": "LowCardinality(String)",
        "band": "LowCardinality(String)", "freq_hz": "UInt32", "mid_lat": "Float32",
        "mid_lon": "Float32", "distance_km": "UInt16", "snr": "Int16",
        "source": "LowCardinality(String)", "built_at_utc": "DateTime('UTC')"}
    rows, _ = meteor.build_rows([_spot()], NOW)
    assert list(rows[0]) == names
    assert rows[0] == {"time": DAY + 600, "mode": "MSK144", "band": "50",
                       "freq_hz": 50260000, "mid_lat": rows[0]["mid_lat"],
                       "mid_lon": rows[0]["mid_lon"], "distance_km": 900, "snr": 3,
                       "source": "pskreporter", "built_at_utc": NOW}
    # the query reads callsigns only as the dedupe key; none comes back out
    select = meteor.QUERY.split(" FROM ")[0]
    assert "sign" not in select and "_loc AS" not in select
    assert set(meteor.COLUMNS) == {"t", "mode", "band", "freq_hz", "tx_lat", "tx_lon",
                                   "rx_lat", "rx_lon", "distance_km", "snr", "located"}


def test_the_query_filters_on_time_first_and_reads_only_the_meteor_modes():
    q = meteor.QUERY
    where = q.split(" WHERE ")[1]
    assert where.startswith("time >= toDateTime({since:UInt32}) AND "
                            "time < toDateTime({until:UInt32}) AND mode IN ")
    assert "mode IN ('MSK144', 'FSK441', 'JT6M', 'JTMS', 'FSK315')" in q
    assert meteor.MODES == ("MSK144", "FSK441", "JT6M", "JTMS", "FSK315")
    assert "Q65" not in q and "FT8" not in q and "ISCAT" not in q and "FINAL" not in q


def test_window_rebuilds_the_previous_and_current_utc_day():
    w = meteor.window(NOW)
    assert w["since"] == DAY - D and w["until"] == DAY + 5 * H
    assert w["days"] == [DAY - D, DAY]
    assert meteor.window(DAY + 120)["days"] == [DAY - D]       # 00:02Z: today holds no hour
    assert meteor.window(NOW, since=DAY - 11 * D)["days"][0] == DAY - 11 * D


def test_public_web_may_read_the_table():
    sql = re.sub(r"--[^\n]*", "", open(os.path.join(ROOT, "sigmondb", "sql",
                                                    "public_web_grants.sql")).read())
    granted = re.findall(r"GRANT SELECT ON (\S+) TO public_web;", sql)
    assert meteor.DATABASE == "sigmondb_public"
    assert any(g in ("sigmondb_public.*", "sigmondb_public.meteor_spot") for g in granted)
    assert not re.search(r"REVOKE SELECT ON sigmondb_public", sql)


def test_meteor_spot_stays_out_of_publish_and_the_export():
    # it dates rows by `time`; publish() and export.py read hour_utc for their history tables
    assert "meteor_spot" not in publish.ALL_TABLES
    assert publish.HISTORY_TIME_COLUMN["meteor_spot"] == "time"
    ddl = publish._history_create_sql("meteor_spot", "meteor_spot", meteor.SCHEMA)
    assert "PARTITION BY toDate(time) ORDER BY (time)" in ddl


# --- the run, against a fake host -----------------------------------------------------------

class _Client:
    def __init__(self, rows=(), fail=False):
        self.rows, self.fail, self.calls = list(rows), fail, []

    def query(self, sql, parameters=None):
        self.calls.append((sql, parameters))
        if self.fail:
            raise OSError("connection refused")
        return type("R", (), {"result_rows": [tuple(r[c] for c in meteor.COLUMNS)
                                              for r in self.rows]})()


class _Host:
    """Keeps statements; answers the two partition reads empty."""

    def __init__(self, fail_on=None):
        self.log, self.fail_on = [], fail_on

    def run(self, sql, data=None):
        self.log.append((sql, data))
        if self.fail_on and self.fail_on in sql:
            raise publish.PublishError("HTTP 500 boom")
        if "_partition_id" in sql and "__stage" in sql:
            return "".join("%s\n" % publish.partition_id(json.loads(ln)["time"])
                           for _, d in self.log if d for ln in d.splitlines())
        return ""

    def scrub(self, text):
        return text


def test_run_reads_once_and_replaces_the_window_days_on_every_host(monkeypatch):
    hosts = {"a": _Host(), "b": _Host(fail_on="REPLACE PARTITION")}
    monkeypatch.setattr(publish, "ChHttp", lambda h, *a, **k: hosts[h])
    client = _Client([_spot(), _spot(t=DAY - 3 * H), _spot(distance_km=3000)])
    lines = []
    fails = meteor.run(client, ["a", "b"], "u", "p", meteor.window(NOW), NOW, out=lines.append)
    assert len(client.calls) == 1
    assert client.calls[0][1] == {"since": DAY - D, "until": DAY + 5 * H}
    assert fails == [("b", "meteor_spot", "HTTP 500 boom")]
    assert lines[0] == ("meteor_spot: 2 spot(s) kept of 3; dropped no_locator 0, no_freq 0, "
                        "too_near 0, too_far 1")
    replaced = [s for s, _ in hosts["a"].log if "REPLACE PARTITION" in s]
    assert replaced == [
        "ALTER TABLE sigmondb_public.meteor_spot REPLACE PARTITION ID '20261130' FROM "
        "sigmondb_public.meteor_spot__stage",
        "ALTER TABLE sigmondb_public.meteor_spot REPLACE PARTITION ID '20261201' FROM "
        "sigmondb_public.meteor_spot__stage"]
    assert any("WHERE time < " in s for s, _ in hosts["a"].log)    # retention on `time`


def test_a_failed_read_writes_nothing_and_fails_no_host(monkeypatch):
    host = _Host()
    monkeypatch.setattr(publish, "ChHttp", lambda *a, **k: host)
    lines = []
    assert meteor.run(_Client(fail=True), ["a"], "u", "p", meteor.window(NOW), NOW,
                      out=lines.append) == []
    assert host.log == [] and "read FAILED" in lines[0]


def test_cli_publish_runs_meteor_with_the_history_from_window(monkeypatch, tmp_path):
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    monkeypatch.setattr(cli, "connect", lambda conf: "client")
    monkeypatch.setattr(publish, "now_utc", lambda: NOW)
    monkeypatch.setattr(publish, "read_source", lambda client, **kw: {})
    monkeypatch.setattr(publish, "build_all", lambda src, built_at, out=print: {})
    pub = {}
    monkeypatch.setattr(publish, "publish", lambda *a, **kw: pub.update(kw) or [])
    seen = {}

    def run(client, hosts, user, password, win, built_at, **kw):
        seen.update(client=client, hosts=hosts, win=win, built_at=built_at, **kw)
        return seen.get("fails", [])
    monkeypatch.setattr(meteor, "run", run)
    for k, v in (("CH_PUB_USER", "u"), ("CH_PUB_PASSWORD", "p"), ("CH_PUB_HOSTS", "h1 h2")):
        monkeypatch.setenv(k, v)
    assert cli.main(["publish"]) == 0
    assert seen["client"] == "client" and seen["hosts"] == ["h1", "h2"]
    assert seen["win"]["days"] == [DAY - D, DAY] and seen["built_at"] == NOW
    assert seen["retention_days"] == 365
    assert cli.main(["publish", "--history-from", "2026-11-20",
                     "--history-retention-days", "30"]) == 0
    assert seen["win"]["since"] == DAY - 11 * D and seen["retention_days"] == 30
    assert cli.main(["publish", "--meteor-from", "2026-11-20"]) == 0
    assert seen["win"]["since"] == DAY - 11 * D and seen["retention_days"] == 365
    assert pub["history_days"]["ionosphere_hourly"] == [DAY - D, DAY]   # the others: as usual
    assert cli.main(["publish", "--meteor-from", "2026-11-20",
                     "--history-from", "2026-11-25"]) == 0
    assert seen["win"]["since"] == DAY - 11 * D
    seen["fails"] = [("h1", "meteor_spot", "boom")]
    assert cli.main(["publish"]) == 1


# --- the SQL, in embedded ClickHouse ------------------------------------------------------

SOURCE_DDL = (
    "CREATE TABLE pskreporter.rx (`time` DateTime, `band` Int16, `mode` LowCardinality(String), "
    "`rx_sign` LowCardinality(String), `rx_lat` Float32, `rx_lon` Float32, "
    "`rx_loc` LowCardinality(String), `tx_sign` LowCardinality(String), `tx_lat` Float32, "
    "`tx_lon` Float32, `tx_loc` LowCardinality(String), `distance` UInt16, "
    "`azimuth` UInt16, `rx_azimuth` UInt16, `frequency` UInt32, `snr` Int8, "
    "`version` LowCardinality(String), `row_hash` UInt64 MATERIALIZED cityHash64(time, band, "
    "mode, rx_sign, rx_lat, rx_lon, rx_loc, tx_sign, tx_lat, tx_lon, tx_loc, distance, azimuth, "
    "rx_azimuth, frequency, snr, version)) ENGINE = ReplacingMergeTree "
    "PARTITION BY toYYYYMM(time) "
    "ORDER BY (tx_loc, rx_loc, band, tx_sign, rx_sign, time, row_hash)")


class _ChdbCh:
    def __init__(self, s):
        self.s = s

    def run(self, sql, data=None):
        if data is not None:
            sql = sql + " " + data
        if sql.lstrip().startswith(("SELECT", "/*", "EXISTS")):
            return str(self.s.query(sql, "TSV"))
        self.s.query(sql)
        return ""

    def scrub(self, text):
        return text


class _ChdbClient:
    """clickhouse-connect's query() over chdb, the parameters substituted as text."""

    def __init__(self, s):
        self.s = s

    def query(self, sql, parameters=None):
        for k, v in (parameters or {}).items():
            sql = sql.replace("{%s:UInt32}" % k, str(int(v)))
        data = json.loads(str(self.s.query(sql, "JSONCompact")))["data"]
        return type("R", (), {"result_rows": [tuple(r) for r in data]})()


def _ts(sec):
    return datetime.fromtimestamp(sec, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _src(t, mode="MSK144", band=50, freq=50260000, snr=3, tx="K0TX", rx="W9RX",
         tx_ll=(40.0, -95.0), rx_ll=(42.0, -85.0), dist=900, tx_loc="EM10", rx_loc="EN52"):
    return ("('%s', %d, '%s', '%s', %s, %s, '%s', '%s', %s, %s, '%s', %d, 0, 0, %d, %d, 'v')"
            % (_ts(t), band, mode, rx, rx_ll[0], rx_ll[1], rx_loc, tx, tx_ll[0], tx_ll[1],
               tx_loc, dist, freq, snr))


def _chdb():
    chdb_session = pytest.importorskip("chdb.session")
    s = chdb_session.Session()
    for db in ("pskreporter", "sigmondb_public"):
        s.query("CREATE DATABASE IF NOT EXISTS %s" % db)
    s.query("DROP TABLE IF EXISTS pskreporter.rx")
    s.query(SOURCE_DDL)
    s.query("DROP TABLE IF EXISTS sigmondb_public.meteor_spot")
    return s


def test_chdb_source_query_filters_modes_window_and_dupes():
    s = _chdb()
    rows = [
        _src(DAY + 600, snr=3),
        _src(DAY + 600, snr=7),                          # the same spot twice: keep snr 7
        _src(DAY + 600, freq=50260100),                  # another frequency: a second spot
        _src(DAY + 601, mode="FSK441", band=144, freq=144370000),
        _src(DAY + 602, mode="Q65"), _src(DAY + 603, mode="FT8"),
        _src(DAY + 604, mode="JT6M"), _src(DAY + 605, mode="JTMS"),
        _src(DAY + 606, mode="FSK315"), _src(DAY + 607, mode="ISCAT-B"),
        _src(DAY + 608, mode="Q65A"), _src(DAY + 609, dist=120),
        _src(DAY - D - 1), _src(DAY + 5 * H),            # outside [since, until)
        _src(DAY + 700, tx_loc="", tx_ll=(0.0, 0.0), dist=0),
        _src(DAY + 800, dist=3100, tx="DL1ABC", rx="G4XYZ"),
    ]
    s.query("INSERT INTO pskreporter.rx VALUES " + ", ".join(rows))
    spots = meteor.read_spots(_ChdbClient(s), meteor.window(NOW))
    assert sorted((x["t"], x["mode"], x["freq_hz"], x["snr"]) for x in spots) == [
        (DAY + 600, "MSK144", 50260000, 7), (DAY + 600, "MSK144", 50260100, 3),
        (DAY + 601, "FSK441", 144370000, 3), (DAY + 604, "JT6M", 50260000, 3),
        (DAY + 605, "JTMS", 50260000, 3), (DAY + 606, "FSK315", 50260000, 3),
        (DAY + 609, "MSK144", 50260000, 3), (DAY + 700, "MSK144", 50260000, 3),
        (DAY + 800, "MSK144", 50260000, 3)]
    out, dropped = meteor.build_rows(spots, NOW)
    assert dropped == {"no_locator": 1, "no_freq": 0, "too_near": 1, "too_far": 1}
    assert sorted(r["mode"] for r in out) == ["FSK315", "FSK441", "JT6M", "JTMS", "MSK144",
                                              "MSK144"]
    text = json.dumps(out)
    assert not any(c in text for c in CALLS)


def test_chdb_day_replace_keeps_other_days_and_the_pages_query_runs(monkeypatch):
    s = _chdb()
    ch = _ChdbCh(s)
    monkeypatch.setattr(publish, "ChHttp", lambda *a, **k: ch)
    old = DAY - 5 * D
    s.query("INSERT INTO pskreporter.rx VALUES " + ", ".join(
        [_src(old + 100), _src(DAY - D + 100), _src(DAY + 100), _src(DAY + 200)]))
    # a backfill from five days back, then two ordinary runs
    assert meteor.run(_ChdbClient(s), ["h"], "u", "p", meteor.window(NOW, since=old), NOW,
                      out=lambda x: None) == []
    q = lambda sql: str(s.query(sql, "TSV")).strip()   # noqa: E731
    assert q("SELECT count() FROM sigmondb_public.meteor_spot") == "4"
    s.query("INSERT INTO pskreporter.rx VALUES " + _src(DAY + 300))    # a late spot today
    s.query("ALTER TABLE pskreporter.rx DELETE WHERE time = '%s' SETTINGS mutations_sync = 2"
            % _ts(old + 100))
    for _ in range(2):
        assert meteor.run(_ChdbClient(s), ["h"], "u", "p", meteor.window(NOW + H), NOW + H,
                          out=lambda x: None) == []
    # the old day stays as published; today took the late spot once, not twice
    assert q("SELECT toDate(time) AS d, count() FROM sigmondb_public.meteor_spot GROUP BY d "
             "ORDER BY d") == "2026-11-26\t1\n2026-11-30\t1\n2026-12-01\t3"
    assert q("SELECT DISTINCT _partition_id FROM sigmondb_public.meteor_spot ORDER BY 1") \
        == "20261126\n20261130\n20261201"
    assert q("EXISTS TABLE sigmondb_public.meteor_spot__stage") == "0"
    # the page's query
    a, b = DAY - D, DAY + D
    data = json.loads(str(s.query(
        "SELECT toUInt32(time) AS t, mode, band, mid_lat, mid_lon, distance_km, snr FROM "
        "sigmondb_public.meteor_spot WHERE time >= %d AND time < %d ORDER BY t "
        "FORMAT JSONCompact" % (a, b), "JSONCompact")))
    assert [m["name"] for m in data["meta"]] == ["t", "mode", "band", "mid_lat", "mid_lon",
                                                 "distance_km", "snr"]
    lat, lon = meteor.midpoint(40.0, -95.0, 42.0, -85.0)
    assert data["data"][0][:3] == [DAY - D + 100, "MSK144", "50"]
    assert data["data"][0][3] == pytest.approx(lat, abs=1e-4)
    assert data["data"][0][4] == pytest.approx(lon, abs=1e-4)
    assert data["data"][0][5:] == [900, 3]
    assert [r[0] for r in data["data"]] == [DAY - D + 100, DAY + 100, DAY + 200, DAY + 300]
    # retention: a day past 365 goes
    s.query("INSERT INTO sigmondb_public.meteor_spot VALUES (%d, 'MSK144', '50', 50260000, "
            "0, 0, 900, 0, 'pskreporter', 0)" % (DAY - 400 * D))
    publish.replace_days(ch, "meteor_spot", [], [], now=NOW, schema=meteor.SCHEMA)
    assert q("SELECT count() FROM sigmondb_public.meteor_spot WHERE time < %d"
             % (DAY - 30 * D)) == "0"
