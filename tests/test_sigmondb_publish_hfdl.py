"""sigmondb publish: the HFDL history tables heard_path_hourly and heard_listen_hourly.

The builders run on synthetic aggregate rows; replace_days runs against a fake public host
that keeps rows by UTC-day partition.  The SQL runs in embedded ClickHouse (chdb) when it is
installed, against the real DDL in schema/sigmondb.sql; without chdb those tests skip."""
import json
import os
import re
import sys
from datetime import datetime, timezone

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sigmondb import cli, publish  # noqa: E402
from sigmondb.receivers import grid_to_latlon  # noqa: E402

BUILT = 1_796_100_000.0
DAY = 1_796_083_200          # 2026-12-01 00:00Z
H = 3600
ICAO = "A1B2C3"


def _rx(rid, lat=41.714775, lon=-72.727260):
    return dict(reporter_id=rid, lat=lat, lon=lon, a_level="A1", version=1,
                valid_from=datetime(2026, 11, 9))


def _gs(gs_id, lat, lon):
    return dict(tx_id="hfdl:%d" % gs_id, kind="hfdl", network="hfdl", name="GS%d" % gs_id,
                status="listed", lat=lat, lon=lon, pos_sigma_m=100.0, source="systable",
                valid_from=datetime(2026, 11, 9), version=1)


def _source(**aggs):
    src = {"receiver": [_rx("AC0G/S"), _rx("W1AW", lat=40.123456, lon=-75.987654)],
           "transmitter": [_gs(1, 38.384587, -121.759647), _gs(4, 40.881, -72.640)],
           "waveform": [], "solution": []}
    for k in ("hfdl_air", "hfdl_gs_station", "hfdl_gs_air", "hfdl_listen"):
        src["agg:" + k] = aggs.get(k, [])
    return src


# --- the window ---------------------------------------------------------------------------

def test_history_window_covers_whole_days_of_completed_hours():
    w = publish.history_window(DAY + 3 * H + 1234, lookback_h=6)
    assert w["until"] == DAY + 3 * H                  # the current hour is not complete
    assert w["since"] == DAY - 86400                  # the day holding until - 6 h
    assert w["days"] == [DAY - 86400, DAY]
    w = publish.history_window(DAY + 10 * H, lookback_h=6)
    assert (w["since"], w["days"]) == (DAY, [DAY])


def test_history_window_at_midnight_leaves_the_new_day_alone():
    w = publish.history_window(DAY + 5, lookback_h=6)
    assert w["until"] == DAY and w["days"] == [DAY - 86400]


def test_history_window_backfill_starts_at_the_given_day():
    w = publish.history_window(DAY + 3 * H, lookback_h=6, since=DAY - 5 * 86400 + 7)
    assert w["since"] == DAY - 5 * 86400 and len(w["days"]) == 6


# --- heard_path_hourly --------------------------------------------------------------------

def test_air_to_station_rounds_the_aircraft_and_puts_the_station_at_its_grid6_centre():
    src = _source(hfdl_air=[dict(hour=DAY, reporter_id="AC0G/S", band="HFDL21",
                                 freq_hz=21934000.0, lat=-6.439717, lon=-68.420922, n=3,
                                 snr_med=-0.5, ac_icao=ICAO)])
    (r,) = publish.build_heard_paths(src, BUILT, out=lambda s: None)
    assert (r["kind"], r["tx_id"], r["rx_id"]) == ("air_to_station", "", "AC0G/S")
    assert (r["tx_lat"], r["tx_lon"]) == (-6.4, -68.4)
    assert r["rx_grid6"] == "FN31pr"
    assert (r["rx_lat"], r["rx_lon"]) == grid_to_latlon("FN31pr")
    assert r["rx_lat"] != 41.714775
    assert r["n"] == 3 and r["snr_med"] == -0.5 and r["band"] == "HFDL21"
    assert r["hour_utc"] == float(DAY) and r["source"] == "hfdl"
    assert 2000 < r["distance_km"] < 8000
    assert min(r["tx_lat"], r["rx_lat"]) < r["mid_lat"] < max(r["tx_lat"], r["rx_lat"])


def test_ground_station_ends_take_the_published_transmitter_position():
    src = _source(
        hfdl_gs_station=[dict(hour=DAY, reporter_id="W1AW", band="HFDL13", freq_hz=13276000.0,
                              gs_id=1, n=5, snr_med=6.0)],
        hfdl_gs_air=[dict(hour=DAY + H, gs_id=4, freq_hz=8912000.0, lat=17.85728,
                          lon=-85.714122, n=2)])
    rows = publish.build_heard_paths(src, BUILT, out=lambda s: None)
    st, air = sorted(rows, key=lambda r: r["kind"])[::-1]
    assert st["kind"] == "gs_to_station" and air["kind"] == "gs_to_air"
    assert (st["tx_id"], st["tx_lat"], st["tx_lon"]) == ("hfdl:1", 38.384587, -121.759647)
    assert st["rx_grid6"] == publish.latlon_to_grid6(40.123456, -75.987654)
    assert (st["rx_lat"], st["rx_lon"]) == grid_to_latlon(st["rx_grid6"])
    assert (air["tx_id"], air["rx_id"], air["rx_grid6"], air["band"]) == ("hfdl:4", "", "", "")
    assert (air["rx_lat"], air["rx_lon"]) == (17.9, -85.7)
    assert air["snr_med"] is None and air["n"] == 2


def test_no_icao_flight_or_registration_reaches_the_public_rows():
    leak = dict(ac_icao=ICAO, flight="UAL123", reg="N12345", text="POSITION REPORT")
    src = _source(
        hfdl_air=[dict(hour=DAY, reporter_id="AC0G/S", band="HFDL21", freq_hz=21934000.0,
                       lat=5.36, lon=-76.04, n=1, snr_med=2.0, **leak)],
        hfdl_gs_air=[dict(hour=DAY, gs_id=4, freq_hz=8912000.0, lat=17.8, lon=-85.7, n=1,
                          **leak)])
    rows = publish.build_heard_paths(src, BUILT, out=lambda s: None)
    assert len(rows) == 2
    text = publish._jsonl(rows)
    for v in leak.values():
        assert v not in text
    assert {c for r in rows for c in r} == {c for c, _t in publish.SCHEMAS["heard_path_hourly"]}
    assert all("icao" not in c for c, _t in publish.SCHEMAS["heard_path_hourly"])


def test_rows_on_one_published_key_merge_and_unplaceable_rows_skip():
    logs = []
    src = _source(hfdl_air=[
        dict(hour=DAY, reporter_id="AC0G/S", band="HFDL21", freq_hz=21934000.0, lat=10.04,
             lon=20.01, n=1, snr_med=1.0),
        dict(hour=DAY, reporter_id="AC0G/S", band="HFDL21", freq_hz=21934000.0, lat=9.96,
             lon=19.98, n=4, snr_med=3.0),
        dict(hour=DAY, reporter_id="NOBODY", band="HFDL21", freq_hz=21934000.0, lat=1.0,
             lon=1.0, n=1, snr_med=1.0)],
        hfdl_gs_air=[dict(hour=DAY, gs_id=99, freq_hz=1.0, lat=1.0, lon=1.0, n=1)])
    (r,) = publish.build_heard_paths(src, BUILT, out=logs.append)
    assert (r["tx_lat"], r["tx_lon"], r["n"], r["snr_med"]) == (10.0, 20.0, 5, 3.0)
    assert len(logs) == 1 and "skipped 2" in logs[0]


def test_rounding_never_publishes_minus_zero():
    src = _source(hfdl_gs_air=[dict(hour=DAY, gs_id=4, freq_hz=1.0, lat=-0.04, lon=-0.01,
                                    n=1)])
    (r,) = publish.build_heard_paths(src, BUILT, out=lambda s: None)
    assert '"rx_lat": 0.0' in publish._jsonl([r]) and '"rx_lon": 0.0' in publish._jsonl([r])


# --- heard_listen_hourly ------------------------------------------------------------------

def test_listen_rows_carry_grid6_centres_and_counts():
    src = _source(hfdl_listen=[dict(hour=DAY, reporter_id="AC0G/S", band="HFDL6", spans=6,
                                    span_s=3600, covered_s=3590.5, frames=0, squitters=0,
                                    aircraft_frames=0),
                               dict(hour=DAY, reporter_id="GHOST", band="HFDL6", spans=6,
                                    span_s=3600, covered_s=3600, frames=1, squitters=1,
                                    aircraft_frames=0)])
    logs = []
    (r,) = publish.build_heard_listen(src, BUILT, out=logs.append)
    assert (r["rx_id"], r["rx_grid6"], r["band"]) == ("AC0G/S", "FN31pr", "HFDL6")
    assert (r["rx_lat"], r["rx_lon"]) == grid_to_latlon("FN31pr")
    assert (r["covered_s"], r["frames"], r["spans"]) == (3590.5, 0, 6)
    assert set(r) == {c for c, _t in publish.SCHEMAS["heard_listen_hourly"]}
    assert "skipped 1" in logs[0]


# --- build_all: isolation -----------------------------------------------------------------

def test_build_all_adds_history_tables_only_with_their_aggregates():
    src = _source()
    assert set(publish.HFDL_HISTORY_TABLES) <= set(
        publish.build_all(src, BUILT, out=lambda s: None))
    del src["agg:hfdl_gs_air"]
    t = publish.build_all(src, BUILT, out=lambda s: None)
    assert "heard_path_hourly" not in t and "heard_listen_hourly" in t
    assert "transmitter_offsets" in t


def test_a_failing_history_build_never_stops_the_other_tables():
    src = _source(hfdl_air=[dict(hour=DAY, reporter_id="AC0G/S", band="x", freq_hz=None,
                                 lat=1.0, lon=1.0, n=1, snr_med=None)])
    logs = []
    t = publish.build_all(src, BUILT, out=logs.append)
    assert "heard_path_hourly" not in t
    assert {"transmitter_offsets", "receivers", "transmitters", "heard_listen_hourly"} <= set(t)
    assert any("heard_path_hourly: build FAILED" in s for s in logs)


# --- read_source --------------------------------------------------------------------------

class _Result:
    def __init__(self, rows):
        self.result_rows = rows


class _Src:
    """Answers the core reads empty and the HFDL aggregates from `aggs`; `fail` names an
    aggregate that raises."""

    def __init__(self, aggs, fail=()):
        self.aggs, self.fail, self.calls = aggs, set(fail), []

    def query(self, sql, parameters=None, query_tz=None):
        self.calls.append((sql, parameters))
        m = re.match(r"\s*/\* hfdl:(\w+) \*/", sql)
        if not m:
            return _Result([])
        if m.group(1) in self.fail:
            raise RuntimeError("boom")
        cols = publish.HFDL_AGG_QUERIES[m.group(1)][0]
        return _Result([tuple(r.get(c) for c in cols) for r in self.aggs.get(m.group(1), [])])


def test_read_source_runs_the_hfdl_aggregates_only_with_a_window():
    src = _Src({})
    out = publish.read_source(src, out=lambda s: None)
    assert not any(k[4:] in publish.HFDL_AGG_QUERIES for k in out)
    w = publish.history_window(DAY + 3 * H)
    src = _Src({"hfdl_listen": [dict(hour=DAY, reporter_id="AC0G/S", band="HFDL6")]},
               fail={"hfdl_gs_air"})
    logs = []
    out = publish.read_source(src, out=logs.append, window=w)
    assert out["agg:hfdl_listen"][0]["band"] == "HFDL6"
    assert "agg:hfdl_gs_air" not in out and "agg:hfdl_air" in out
    assert any("agg:hfdl_gs_air: read FAILED" in s for s in logs)
    hfdl = [p for s, p in src.calls if s.startswith("/* hfdl:")]
    assert hfdl and all(p == {"since": w["since"], "until": w["until"]} for p in hfdl)


def test_hfdl_queries_name_no_icao_in_their_output_and_honour_set_asides():
    for name, (cols, sql) in publish.HFDL_AGG_QUERIES.items():
        assert not any("icao" in c for c in cols), name
        assert "set_aside" in sql and "'hfdl'" in sql, name
        outer = re.sub(r"\(SELECT ac_icao.*?GROUP BY [^)]*\)", "(...)", sql)
        assert "ac_icao" not in outer.split(" FROM ")[0], name


# --- replace_days: append by UTC day ------------------------------------------------------

class FakeHistHost:
    """A public host that keeps each table's rows by UTC-day partition."""

    def __init__(self):
        self.tables, self.log = {}, []
        self.flat = set()   # tables held as replace-whole (no partition key)
        self.after_insert = None   # called after each INSERT: lets a test act as a second run

    def run(self, sql, data=None):
        s = " ".join(sql.split())
        self.log.append(s)
        db = r"sigmondb_public\."
        m = re.match(r"ALTER TABLE %s(\w+) (REPLACE|DROP) PARTITION" % db, s)
        if m and m.group(1) in self.flat:
            raise AssertionError("BAD_ARGUMENTS: the table has no partition key")
        m = re.match(r"CREATE TABLE (IF NOT EXISTS )?%s(\w+) \(.*\) ENGINE = MergeTree "
                     r"PARTITION BY .* ORDER BY \(.*\)$" % db, s)
        if m:
            if m.group(2) in self.tables:
                assert m.group(1), "TABLE_ALREADY_EXISTS"
            else:
                self.tables[m.group(2)] = {}
            return ""
        m = re.match(r"DROP TABLE (IF EXISTS )?%s(\w+)$" % db, s)
        if m:
            if not m.group(1):
                assert m.group(2) in self.tables
            self.tables.pop(m.group(2), None)
            return ""
        m = re.match(r"INSERT INTO %s(\w+) FORMAT JSONEachRow$" % db, s)
        if m:
            for ln in data.splitlines():
                r = json.loads(ln)
                self.tables[m.group(1)].setdefault(publish.partition_id(r["hour_utc"]),
                                                   []).append(r)
            if self.after_insert is not None:
                self.after_insert(self, m.group(1))
            return ""
        m = re.match(r"(?:INSERT INTO %s(\w+) \(.*\) )?SELECT (?:DISTINCT _partition_id|.*) "
                     r"FROM %s(\w+) WHERE hour_utc >= toDateTime\((\d+)\) AND hour_utc < "
                     r"toDateTime\((\d+)\)(?: AND toUInt32\(hour_utc\) NOT IN \(([\d, ]+)\))?"
                     r"(?: FORMAT TSV)?$" % (db, db), s)
        if m:     # replace_days(rebuilt=): the live rows of a day outside the rebuilt hours
            a, b = int(m.group(3)), int(m.group(4))
            out = {int(x) for x in (m.group(5) or "").split(", ") if x}
            keep = [r for rows in self.tables.get(m.group(2), {}).values() for r in rows
                    if a <= r["hour_utc"] < b and int(r["hour_utc"]) not in out]
            if m.group(1) is None:
                return "".join(p + "\n" for p in sorted({publish.partition_id(r["hour_utc"])
                                                         for r in keep}))
            for r in keep:
                self.tables[m.group(1)].setdefault(publish.partition_id(r["hour_utc"]),
                                                   []).append(dict(r))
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
        m = re.match(r"SELECT count\(\), any\(partition_key\) FROM system.tables WHERE "
                     r"database = 'sigmondb_public' AND name = '(\w+)' FORMAT TSV$", s)
        if m:
            t = m.group(1)
            if t not in self.tables:
                return "0\t\n"
            return "1\t\n" if t in self.flat else "1\t%s\n" % publish.HISTORY_PARTITION
        m = re.match(r"EXISTS TABLE %s(\w+)$" % db, s)
        if m:
            return "1\n" if m.group(1) in self.tables else "0\n"
        m = re.match(r"RENAME TABLE %s(\w+) TO %s(\w+)$" % (db, db), s)
        if m:
            assert m.group(2) not in self.tables, "TABLE_ALREADY_EXISTS"
            self.tables[m.group(2)] = self.tables.pop(m.group(1))
            if m.group(1) in self.flat:
                self.flat.discard(m.group(1))
                self.flat.add(m.group(2))
            return ""
        m = re.match(r"SELECT DISTINCT _partition_id FROM %s(\w+) WHERE hour_utc < (\d+) "
                     r"FORMAT TSV$" % db, s)
        if m:
            cut = int(m.group(2))
            return "".join(p + "\n" for p, rows in self.tables[m.group(1)].items()
                           if any(r["hour_utc"] < cut for r in rows))
        raise AssertionError("fake does not know: %s" % s)

    def rows(self, table):
        return sorted((r for rows in self.tables[table].values() for r in rows),
                      key=lambda r: (r["hour_utc"], r["rx_id"], r["band"]))


def _listen(hour, rid="AC0G/S", frames=1):
    return {"hour_utc": float(hour), "source": "hfdl", "rx_id": rid, "rx_grid6": "FN31pr",
            "rx_lat": 41.7, "rx_lon": -72.7, "band": "HFDL6", "spans": 6, "span_s": 3600,
            "covered_s": 3600.0, "frames": frames, "squitters": 0, "aircraft_frames": 0,
            "built_at_utc": BUILT}


def test_rerunning_a_window_replaces_its_hours_and_never_doubles_them():
    host, t = FakeHistHost(), "heard_listen_hourly"
    rows = [_listen(DAY), _listen(DAY + H)]
    for _ in range(2):
        assert publish.replace_days(host, t, rows, [DAY], now=DAY + 2 * H) == 2
    assert host.rows(t) == rows
    assert "heard_listen_hourly__stage" not in host.tables
    # a later run sees a late upload for hour 0 and a new hour 2
    rows2 = [_listen(DAY, frames=9), _listen(DAY + H), _listen(DAY + 2 * H)]
    publish.replace_days(host, t, rows2, [DAY], now=DAY + 3 * H)
    assert host.rows(t) == rows2


def test_days_outside_the_window_keep_their_rows_and_an_empty_day_is_cleared():
    host, t = FakeHistHost(), "heard_listen_hourly"
    old, new = [_listen(DAY - 86400 + 5 * H)], [_listen(DAY + H)]
    publish.replace_days(host, t, old, [DAY - 86400], now=DAY)
    publish.replace_days(host, t, new, [DAY], now=DAY + 2 * H)
    assert host.rows(t) == old + new
    publish.replace_days(host, t, [], [DAY], now=DAY + 2 * H)
    assert host.rows(t) == old


def test_retention_drops_days_older_than_the_limit():
    host, t = FakeHistHost(), "heard_listen_hourly"
    publish.replace_days(host, t, [_listen(DAY - 3 * 86400)], [DAY - 3 * 86400], now=DAY)
    publish.replace_days(host, t, [_listen(DAY)], [DAY], now=DAY + H, retention_days=365)
    assert len(host.rows(t)) == 2
    publish.replace_days(host, t, [_listen(DAY)], [DAY], now=DAY + H, retention_days=2)
    assert host.rows(t) == [_listen(DAY)]


def test_rebuilt_hours_keep_the_rest_of_the_day_by_sql_copy():
    host, t = FakeHistHost(), "heard_listen_hourly"
    stored = [_listen(DAY + k * H) for k in range(6)]
    publish.replace_days(host, t, stored, [DAY], now=DAY + 6 * H)
    host.log.clear()
    new = [_listen(DAY + 4 * H, frames=7), _listen(DAY + 5 * H, frames=8)]
    assert publish.replace_days(host, t, new, [DAY], now=DAY + 6 * H,
                                rebuilt=[DAY + 4 * H, DAY + 5 * H]) == 2
    assert host.rows(t) == stored[:4] + new
    cols = ", ".join("`%s`" % c for c, _ in publish.SCHEMAS[t])
    where = ("hour_utc >= toDateTime(%d) AND hour_utc < toDateTime(%d) AND toUInt32(hour_utc) "
             "NOT IN (%d, %d)" % (DAY, DAY + 86400, DAY + 4 * H, DAY + 5 * H))
    copy = ("INSERT INTO sigmondb_public.%s__stage (%s) SELECT %s FROM sigmondb_public.%s "
            "WHERE %s" % (t, cols, cols, t, where))
    assert copy in host.log
    # the kept rows never leave ClickHouse: no row read of the live table, one JSON insert
    assert not [x for x in host.log if "JSONEachRow" in x and x.startswith("SELECT")]
    inserts = [x for x in host.log if x.startswith("INSERT")]
    assert inserts == [copy, "INSERT INTO sigmondb_public.%s__stage FORMAT JSONEachRow" % t]
    assert host.log.index(copy) < host.log.index(inserts[1])
    assert "%s__stage" % t not in host.tables


def test_rebuilt_hours_with_no_rows_keep_the_day_and_clear_those_hours():
    host, t = FakeHistHost(), "heard_listen_hourly"
    stored = [_listen(DAY + k * H) for k in range(3)]
    publish.replace_days(host, t, stored, [DAY], now=DAY + 3 * H)
    publish.replace_days(host, t, [], [DAY], now=DAY + 3 * H, rebuilt=[DAY + 2 * H])
    assert host.rows(t) == stored[:2]
    # a day with nothing stored and nothing rebuilt stays empty, and is no lost day
    publish.replace_days(host, t, [], [DAY + 86400], now=DAY + 3 * H, rebuilt=[])
    assert host.rows(t) == stored[:2]


def test_rebuilt_refuses_a_row_at_another_hour_and_sends_nothing():
    host = FakeHistHost()
    with pytest.raises(ValueError):
        publish.replace_days(host, "heard_listen_hourly", [_listen(DAY + H)], [DAY], now=DAY,
                             rebuilt=[DAY])
    assert host.log == []


def test_rebuilt_stage_lost_a_kept_day_refuses_rather_than_empty_it():
    host, t = FakeHistHost(), "heard_listen_hourly"
    stored = [_listen(DAY + k * H) for k in range(3)]
    publish.replace_days(host, t, stored, [DAY], now=DAY + 3 * H)
    orig = host.run

    def run(sql, data=None):       # another run clears the stage after the copy
        out = orig(sql, data)
        if sql.startswith("INSERT INTO sigmondb_public.%s__stage (" % t):
            host.tables["%s__stage" % t] = {}
        return out
    host.run = run
    with pytest.raises(publish.PublishError):
        publish.replace_days(host, t, [], [DAY], now=DAY + 3 * H, rebuilt=[DAY + 2 * H])
    assert host.rows(t) == stored


def test_rows_outside_the_window_send_nothing():
    host = FakeHistHost()
    with pytest.raises(ValueError):
        publish.replace_days(host, "heard_listen_hourly", [_listen(DAY + 86400)], [DAY],
                             now=DAY)
    assert host.log == []


def test_publish_sends_history_tables_by_day_and_skips_them_without_a_window():
    tables = {"heard_listen_hourly": [_listen(DAY)], "heard_path_hourly": []}

    host = FakeHistHost()
    real = publish.ChHttp
    publish.ChHttp = lambda *a, **kw: host
    try:
        lines = []
        assert publish.publish(tables, ["h"], "u", "p", out=lines.append,
                               history_days=[DAY], now=DAY + H) == []
        assert lines == ["h heard_path_hourly: 0 rows", "h heard_listen_hourly: 1 rows"]
        lines = []
        assert publish.publish(tables, ["h"], "u", "p", out=lines.append) == []
        assert all("no history window" in s for s in lines) and len(lines) == 2
    finally:
        publish.ChHttp = real
    assert host.rows("heard_listen_hourly") == [_listen(DAY)]


# --- the CLI verb -------------------------------------------------------------------------

def test_cli_publish_passes_the_history_window_and_flags(monkeypatch, tmp_path):
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    seen = {}
    monkeypatch.setattr(cli, "connect", lambda conf: "client")
    monkeypatch.setattr(publish, "now_utc", lambda: DAY + 3 * H + 10.0)

    def read_source(client, out=print, window=None, iono_window=None):
        seen["window"], seen["iono"] = window, iono_window
        return {}
    monkeypatch.setattr(publish, "read_source", read_source)
    monkeypatch.setattr(publish, "build_all", lambda src, built_at, out=print: {})

    def pub(tables, hosts, user, password, **kw):
        seen.update(kw)
        return []
    monkeypatch.setattr(publish, "publish", pub)
    monkeypatch.setenv("CH_PUB_USER", "u")
    monkeypatch.setenv("CH_PUB_PASSWORD", "p")
    monkeypatch.setenv("CH_PUB_HOSTS", "h")
    assert cli.main(["publish", "--history-from", "2026-11-30",
                     "--history-retention-days", "30"]) == 0
    assert seen["window"]["since"] == DAY - 86400 and seen["window"]["until"] == DAY + 3 * H
    assert seen["iono"]["since"] == DAY - 86400 and seen["iono"]["until"] == DAY + 3 * H
    assert seen["history_days"] == {t: [DAY - 86400, DAY] for t in publish.HISTORY_TABLES}
    assert seen["retention_days"] == 30 and seen["now"] == DAY + 3 * H + 10.0
    assert "migrate" not in seen         # every run migrates: publish()'s default
    assert cli.main(["publish"]) == 0
    assert seen["window"]["since"] == DAY - 86400   # 03Z minus 6 h falls on the day before
    monkeypatch.setattr(publish, "now_utc", lambda: DAY + 10 * H + 10.0)
    assert cli.main(["publish"]) == 0
    assert seen["history_days"]["heard_path_hourly"] == [DAY]           # 10Z - 6 h: today
    assert seen["history_days"]["ionosphere_hourly"] == [DAY - 86400, DAY]   # 10Z - 24 h
    assert cli.main(["publish", "--ionosphere-lookback-h", "6"]) == 0
    assert seen["history_days"]["ionosphere_hourly"] == [DAY]
    with pytest.raises(SystemExit):
        cli.main(["publish", "--history-from", "30/11/2026"])


# --- the SQL, in embedded ClickHouse ------------------------------------------------------

def _chdb_session():
    chdb_session = pytest.importorskip("chdb.session")
    s = chdb_session.Session()
    s.query("CREATE DATABASE IF NOT EXISTS sigmondb")
    sql = re.sub(r"--[^\n]*", "", open(os.path.join(ROOT, "schema", "sigmondb.sql")).read())
    for stmt in [x.strip() for x in sql.split(";") if x.strip()]:
        s.query(stmt)
    return s


def _fill(sql):
    return sql.replace("{since:UInt32}", str(DAY)).replace("{until:UInt32}", str(DAY + 3 * H))


def _ts(sec):
    return datetime.fromtimestamp(sec, timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _run(s, name):
    cols, sql = publish.HFDL_AGG_QUERIES[name]
    text = str(s.query(_fill(sql), "JSONCompact"))
    return [dict(zip(cols, r)) for r in json.loads(text)["data"]]


def test_chdb_gs_to_air_dedupes_one_report_across_reporters():
    s = _chdb_session()
    rows = []
    for rid, dt in (("AC0G/S", 0.0), ("W1AW", 0.4), ("K1ABC", 1.2)):
        # three stations decode the same report: same ICAO, pos_time, gs and frequency
        rows.append("('%s', '%s', '%s', 17.85728, -85.714122, '%s', 4, 8912000, 1, "
                    "13276000, 'v', 1)" % (_ts(DAY + 600 + dt), rid, ICAO, _ts(DAY + 595)))
    # a second aircraft heard on the same cell by one station, and a heard = 0 row
    rows.append("('%s', 'AC0G/S', 'FFFFFF', 17.86, -85.70, '%s', 4, 8912000, 1, 13276000, "
                "'v', 1)" % (_ts(DAY + 700), _ts(DAY + 690)))
    rows.append("('%s', 'AC0G/S', '%s', 17.85728, -85.714122, '%s', 4, 5514000, 0, 13276000,"
                " 'v', 1)" % (_ts(DAY + 600), ICAO, _ts(DAY + 595)))
    # a report whose first decode is outside the window
    rows.append("('%s', 'AC0G/S', 'EEEEEE', 1.0, 1.0, '%s', 4, 8912000, 1, 13276000, 'v', 1)"
                % (_ts(DAY - 10), _ts(DAY - 20)))
    s.query("INSERT INTO sigmondb.hfdl_heard (time, reporter_id, ac_icao, lat, lon, pos_time, "
            "gs_id, freq_hz, heard, report_freq_hz, detector_version, schema_version) VALUES "
            + ", ".join(rows))
    got = _run(s, "hfdl_gs_air")
    assert got == [dict(hour=DAY, gs_id=4, freq_hz=8912000.0, lat=17.9, lon=-85.7, n=2)]
    assert ICAO not in json.dumps(got)


def test_chdb_station_paths_and_listen_aggregate_by_hour():
    s = _chdb_session()
    s.query("INSERT INTO sigmondb.hfdl_frame (time, reporter_id, band, freq_hz, direction, "
            "gs_id, ac_icao, lpdu_seq, pdu_type, slot, bit_rate, sig_level_db, "
            "noise_level_db, freq_skew_hz, lat, lon, pos_time, detector_version, "
            "schema_version) VALUES "
            "('%s', 'AC0G/S', 'HFDL21', 21934000, 'air_to_ground', 1, '%s', 1, 'x', 's', 1800,"
            " -90, -95, 0, -6.439717, -68.420922, '%s', 'v', 1), "
            "('%s', 'AC0G/S', 'HFDL21', 21934000, 'air_to_ground', 1, '%s', 2, 'x', 's', 1800,"
            " -92, -95, 0, -6.41, -68.38, '%s', 'v', 1), "
            "('%s', 'AC0G/S', 'HFDL21', 21934000, 'air_to_ground', 1, '', 3, 'x', 's', 1800,"
            " -92, -95, 0, NULL, NULL, NULL, 'v', 1), "
            "('%s', 'AC0G/S', 'HFDL21', 21934000, 'squitter', 1, '', 4, 'x', 's', 300,"
            " -80, -95, 0, NULL, NULL, NULL, 'v', 1), "
            "('%s', 'AC0G/S', 'HFDL21', 21934000, 'ground_to_air', 1, '%s', 5, 'x', 's', 300,"
            " -84, -95, 0, NULL, NULL, NULL, 'v', 1)"
            % (_ts(DAY + 100), ICAO, _ts(DAY + 95), _ts(DAY + 200), ICAO, _ts(DAY + 195),
               _ts(DAY + 300), _ts(DAY + H + 10), _ts(DAY + H + 20), ICAO))
    air = _run(s, "hfdl_air")
    assert air == [dict(hour=DAY, reporter_id="AC0G/S", band="HFDL21", freq_hz=21934000.0,
                        lat=-6.4, lon=-68.4, n=2, snr_med=4.0)]
    gs = _run(s, "hfdl_gs_station")
    assert gs == [dict(hour=DAY + H, reporter_id="AC0G/S", band="HFDL21", freq_hz=21934000.0,
                       gs_id=1, n=2, snr_med=13.0)]
    s.query("INSERT INTO sigmondb.hfdl_listen (time, reporter_id, band, span_s, covered_s, "
            "frames, squitters, aircraft_frames, detector_version, schema_version) VALUES "
            "('%s', 'AC0G/S', 'HFDL6', 600, 600, 0, 0, 0, 'v', 1), "
            "('%s', 'AC0G/S', 'HFDL6', 600, 590, 2, 1, 1, 'v', 1)"
            % (_ts(DAY), _ts(DAY + 600)))
    assert _run(s, "hfdl_listen") == [dict(hour=DAY, reporter_id="AC0G/S", band="HFDL6",
                                           spans=2, span_s=1200, covered_s=1190.0, frames=2,
                                           squitters=1, aircraft_frames=1)]


class _ChdbCh:
    """replace_days' ch.run on embedded ClickHouse."""

    def __init__(self, s):
        self.s = s

    def run(self, sql, data=None):
        if data is not None:
            sql = sql + " " + data
        if sql.lstrip().startswith("SELECT"):
            return str(self.s.query(sql, "TSV"))
        self.s.query(sql)
        return ""


def test_chdb_replace_days_is_idempotent_on_the_real_engine():
    s = _chdb_session()
    s.query("CREATE DATABASE IF NOT EXISTS sigmondb_public")
    ch, t = _ChdbCh(s), "heard_listen_hourly"
    rows = [_listen(DAY), _listen(DAY + H)]

    def count():
        return int(str(s.query("SELECT count() FROM sigmondb_public.%s" % t, "TSV")).strip())
    for _ in range(2):
        publish.replace_days(ch, t, rows, [DAY], now=DAY + 2 * H)
    assert count() == 2
    publish.replace_days(ch, t, [_listen(DAY - 2 * 86400)], [DAY - 2 * 86400], now=DAY)
    assert count() == 3
    publish.replace_days(ch, t, rows[:1], [DAY], now=DAY + 2 * H, retention_days=1)
    assert count() == 1
    publish.replace_days(ch, "heard_path_hourly", [], [DAY], now=DAY)


# --- ionosphere_hourly as a history table ---------------------------------------------------

def _iono(hour, rid="AC0G/S", target="g1", n=5):
    return {"reporter_id": rid, "target_id": target, "target_type": "group",
            "hour_utc": float(hour), "n": n, "midpoints": [[40.0, -80.0]],
            "doppler_med": 0.1, "doppler_iqr": 0.2, "s4_med": None, "s4_iqr": None,
            "sphi_med": None, "sphi_iqr": None, "level_med": -70.0, "level_iqr": 3.0,
            "built_at_utc": BUILT}


def _iono_rows(host):
    return sorted((r for rows in host.tables["ionosphere_hourly"].values() for r in rows),
                  key=lambda r: (r["hour_utc"], r["reporter_id"], r["target_id"]))


def test_ionosphere_lookback_and_a_late_upload_lands_on_the_next_run():
    assert publish.LOOKBACK_H == {"heard_path_hourly": 6, "heard_listen_hourly": 6,
                                  "ionosphere_hourly": 24}
    host, t = FakeHistHost(), "ionosphere_hourly"
    w = publish.history_window(DAY + 3 * H + 120, publish.LOOKBACK_H[t])
    assert w["days"] == [DAY - 86400, DAY]          # 03Z - 24 h falls on the day before
    publish.replace_days(host, t, [_iono(DAY - 2 * H), _iono(DAY + H)], w["days"],
                         now=DAY + 3 * H)
    # an upload 20 h late for 22Z yesterday: the next run still rebuilds yesterday
    w = publish.history_window(DAY + 4 * H + 120, publish.LOOKBACK_H[t])
    assert DAY - 86400 in w["days"]
    publish.replace_days(host, t, [_iono(DAY - 2 * H, n=9), _iono(DAY + H)], w["days"],
                         now=DAY + 4 * H)
    assert [r["n"] for r in _iono_rows(host)] == [9, 5]


def test_migrate_history_renames_a_replace_whole_table_once():
    host, t = FakeHistHost(), "ionosphere_hourly"
    assert publish.migrate_history(host, t) == "absent"
    host.tables[t] = {"all": [_iono(DAY - 86400)]}
    host.flat.add(t)
    with pytest.raises(AssertionError):     # REPLACE PARTITION refuses a flat table
        publish.replace_days(host, t, [_iono(DAY)], [DAY], now=DAY + H)
    assert publish.migrate_history(host, t) == "renamed"
    assert "ionosphere_hourly__pre_history" in host.flat and t not in host.tables
    publish.replace_days(host, t, [_iono(DAY)], [DAY], now=DAY + H)
    assert publish.migrate_history(host, t) == "history"        # idempotent
    assert _iono_rows(host) == [_iono(DAY)]
    host.tables["heard_listen_hourly"] = {}
    host.flat.add("heard_listen_hourly")
    host.tables["heard_listen_hourly__pre_history"] = {}
    with pytest.raises(publish.PublishError):
        publish.migrate_history(host, "heard_listen_hourly")


def test_publish_migrates_then_backfills_with_per_table_days():
    host = FakeHistHost()
    host.tables["ionosphere_hourly"] = {"all": [_iono(DAY - 86400)]}
    host.flat.add("ionosphere_hourly")
    real = publish.ChHttp
    publish.ChHttp = lambda *a, **kw: host
    try:
        lines = []
        tables = {"ionosphere_hourly": [_iono(DAY - 86400 + H), _iono(DAY + H)],
                  "heard_listen_hourly": [_listen(DAY)]}
        days = {"ionosphere_hourly": [DAY - 86400, DAY], "heard_listen_hourly": [DAY]}
        fails = publish.publish(tables, ["h"], "u", "p", out=lines.append, history_days=days,
                                now=DAY + 2 * H)
        assert fails == []
        assert "h ionosphere_hourly: migrated, the replace-whole table is now " \
               "ionosphere_hourly__pre_history" in lines
        assert [r["hour_utc"] for r in _iono_rows(host)] == [DAY - 86400 + H, DAY + H]
        lines = []
        assert publish.publish(tables, ["h"], "u", "p", out=lines.append, history_days=days,
                               now=DAY + 2 * H) == []
        assert not any("migrated" in s for s in lines)
    finally:
        publish.ChHttp = real


# --- one run at a time ---------------------------------------------------------------------

def test_a_stage_that_lost_a_day_never_empties_that_day():
    """A second run that drops and re-creates the shared stage between this run's INSERT and
    its REPLACE PARTITION: the day keeps its last rows and the run fails loudly."""
    host, t = FakeHistHost(), "heard_listen_hourly"
    publish.replace_days(host, t, [_listen(DAY - 86400 + H), _listen(DAY + H)],
                         [DAY - 86400, DAY], now=DAY + 2 * H)
    before = host.rows(t)

    def other_run(h, table):
        h.tables[table] = {}          # the other run's DROP + CREATE of the same stage
    host.after_insert = other_run
    with pytest.raises(publish.PublishError, match="lost day"):
        publish.replace_days(host, t, [_listen(DAY - 86400 + H, frames=7),
                                       _listen(DAY + H, frames=7)],
                             [DAY - 86400, DAY], now=DAY + 2 * H)
    assert host.rows(t) == before
    assert not any("REPLACE PARTITION" in s for s in host.log[-6:])


def test_cli_publish_holds_a_lock_and_a_second_run_waits_then_skips(monkeypatch, tmp_path,
                                                                    capsys):
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    for k, v in (("CH_PUB_USER", "u"), ("CH_PUB_PASSWORD", "p"), ("CH_PUB_HOSTS", "h")):
        monkeypatch.setenv(k, v)
    held = cli._try_lock(cli.chirp_state_lock_dir(), cli.PUBLISH_LOCK_NAME)
    slept = []
    monkeypatch.setattr(cli, "connect", lambda conf: pytest.fail("must not read"))
    real = cli._publish_lock
    monkeypatch.setattr(cli, "_publish_lock", lambda: real(sleep=slept.append))
    assert cli.main(["publish"]) == 0
    assert "another publish held publish.lock" in capsys.readouterr().out
    assert sum(slept) >= cli.PUBLISH_LOCK_WAIT_S
    os.close(held)
    # the lock free again: the run goes on, and holds it while it publishes
    seen = {}
    monkeypatch.setattr(cli, "connect", lambda conf: "client")
    monkeypatch.setattr(publish, "read_source", lambda *a, **k: {})
    monkeypatch.setattr(publish, "build_all", lambda src, built_at, out=print: {})

    def pub(*a, **kw):
        with pytest.raises(cli.LockRefused):
            cli._try_lock(cli.chirp_state_lock_dir(), cli.PUBLISH_LOCK_NAME)
        seen["ran"] = True
        return []
    monkeypatch.setattr(publish, "publish", pub)
    assert cli.main(["publish"]) == 0 and seen["ran"]
    os.close(cli._try_lock(cli.chirp_state_lock_dir(), cli.PUBLISH_LOCK_NAME))   # released
