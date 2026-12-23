"""sigmondb publish: hfdl_heard and station_names, the tables the live HFDL map reads in place
of sigmondb.arrival and fleet.station_map, so the anonymous user can lose its raw grants."""
import json
import os
import re
import sys
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sigmondb import publish  # noqa: E402

BUILT = 1_796_100_000.0


def _heard(rid="AC0G/S", tx="hfdl:4", n=12, hours=3, level=-71.3):
    return dict(reporter_id=rid, tx_id=tx, n=n, hours=hours,
                first_t=datetime(2026, 12, 1, 1, 5), last_t=datetime(2026, 12, 1, 3, 59),
                level_db=level)


def test_hfdl_heard_carries_the_page_columns_and_nothing_else():
    rows = publish.build_hfdl_heard({"agg:hfdl_heard": [
        _heard(), _heard(rid="W1AW", tx="hfdl:1", level=float("nan")),
        _heard(tx="hfrnet:PREY"), _heard(rid="")]}, BUILT)
    assert [(r["reporter_id"], r["tx_id"]) for r in rows] == [("AC0G/S", "hfdl:4"),
                                                              ("W1AW", "hfdl:1")]
    r = rows[0]
    assert (r["n"], r["hours"], r["level_db"]) == (12, 3, -71.3)
    assert r["first_utc"] == datetime(2026, 12, 1, 1, 5).replace(
        tzinfo=publish.timezone.utc).timestamp()
    assert rows[1]["level_db"] is None
    assert set(r) == {c for c, _t in publish.SCHEMAS["hfdl_heard"]}
    assert not any(c in ("lat", "lon") for c, _t in publish.SCHEMAS["hfdl_heard"])


def test_hfdl_heard_query_reads_24_h_of_hfdl_arrivals_and_honours_set_asides():
    cols, sql = publish.PAGE_AGG_QUERIES["hfdl_heard"]
    assert sql.startswith("/* agg:hfdl_heard */")
    assert "FROM sigmondb.arrival FINAL" in sql and "tx_id LIKE 'hfdl:%'" in sql
    assert "INTERVAL 24 HOUR" in sql
    assert "set_aside" in sql and "'hfdl'" in sql
    assert "round(avg(level_db), 1)" in sql
    assert cols == ("reporter_id", "tx_id", "n", "hours", "first_t", "last_t", "level_db")


def test_station_names_publish_grid6_only_and_only_the_page_sources():
    src = {"agg:station_names": [
        dict(source="hfdl", reporter="AC0G/S", name="AC0G-B4", grid6="en31KX"),
        dict(source="hfdl", reporter="AC0G/S", name="ZZ later", grid6="EN31kx"),
        dict(source="hfdl", reporter="K3LR/D", name="K3LR", grid6="EN91fh35"),   # grid8
        dict(source="hfdl", reporter="W1AW", name="W1AW", grid6="FN31"),         # grid4
        dict(source="wspr_spots", reporter="KFS", name="KFS", grid6="CM87ab"),
        dict(source="hfdl", reporter="", name="x", grid6="CM87ab")]}
    rows = publish.build_station_names(src, BUILT, out=lambda s: None)
    assert rows == [{"source": "hfdl", "reporter_id": "AC0G/S", "name": "AC0G-B4",
                     "grid6": "EN31kx", "built_at_utc": BUILT}]
    assert {c for c, _t in publish.SCHEMAS["station_names"]} == set(rows[0])


def test_station_names_query_names_only_the_public_columns():
    cols, sql = publish.PAGE_AGG_QUERIES["station_names"]
    assert cols == ("source", "reporter", "name", "grid6")
    assert "FROM fleet.station_map" in sql and "source IN ('hfdl')" in sql
    assert not re.search(r"is_alias|expect_", sql)


def test_normal_grid6():
    assert publish.normal_grid6(" fn31PR ") == "FN31pr"
    for bad in ("FN31", "FN31pr12", "ZZ31pr", "FN3Xpr", "", None):
        assert publish.normal_grid6(bad) is None


def test_a_failing_page_read_or_builder_leaves_only_its_table_out(monkeypatch):
    base = {"solution": [], "transmitter": [], "receiver": [], "waveform": [],
            "agg:hfdl_heard": [_heard()],
            "agg:station_names": [dict(source="hfdl", reporter="A", name="A", grid6="FN31pr")]}
    t = publish.build_all(base, BUILT, out=lambda s: None)
    assert len(t["hfdl_heard"]) == 1 and len(t["station_names"]) == 1
    del base["agg:station_names"]
    t = publish.build_all(base, BUILT, out=lambda s: None)
    assert "station_names" not in t and "hfdl_heard" in t

    def boom(*a, **k):
        raise ValueError("odd row")
    monkeypatch.setattr(publish, "build_hfdl_heard", boom)
    logs = []
    t = publish.build_all(base, BUILT, out=logs.append)
    assert "hfdl_heard" not in t and "transmitter_offsets" in t
    assert any("hfdl_heard: build FAILED" in s for s in logs)


def test_the_page_tables_are_snapshot_tables():
    for t in ("hfdl_heard", "station_names"):
        assert t in publish.TABLES and t not in publish.HISTORY_TABLES
        assert ("built_at_utc", "Float64") in publish.SCHEMAS[t]


def test_station_names_drop_and_log_a_name_that_is_not_a_plain_label():
    logs = []
    src = {"agg:station_names": [
        dict(source="hfdl", reporter="A", name="KFS-MAIN", grid6="CM87ab"),
        dict(source="hfdl", reporter="B", name="<img src=x>", grid6="CM87ab"),
        dict(source="hfdl", reporter="C", name="Home of J. Smith, 12 Elm St", grid6="CM87ab"),
        dict(source="hfdl", reporter="D", name="X" * 33, grid6="CM87ab"),
        dict(source="hfdl", reporter="E", name="", grid6="CM87ab"),
        dict(source="hfdl", reporter="F", name="AC0G/S_2", grid6="CM87ab")]}
    rows = publish.build_station_names(src, BUILT, out=logs.append)
    assert [r["reporter_id"] for r in rows] == ["A", "F"]
    assert logs == ["station_names: dropped 4 row(s) whose name is not a plain label"]


# hfdl_aircraft: the aircraft each station decoded, for the HFDL page's "Aircraft heard" layer.
def _ac(rid="AC0G/S", icao="A1B2C3", n=40, first=(1, 5), last=(3, 59), lat=41.2345,
        lon=-71.987, npos=30, pos=(3, 58)):
    return dict(reporter_id=rid, ac_icao=icao, n=n,
                first_t=datetime(2026, 12, 1, *first), last_t=datetime(2026, 12, 1, *last),
                lat=lat, lon=lon, npos=npos, pos_t=datetime(2026, 12, 1, *pos))


def _utc(*hm):
    return datetime(2026, 12, 1, *hm).replace(tzinfo=publish.timezone.utc).timestamp()


def test_hfdl_aircraft_publishes_no_icao_address_and_rounds_positions():
    rows = publish.build_hfdl_aircraft({"agg:hfdl_aircraft": [_ac()]}, BUILT)
    assert len(rows) == 1
    r = rows[0]
    assert "A1B2C3" not in repr(rows) and "ac_icao" not in r
    assert (r["lat"], r["lon"]) == (41.2, -72.0)
    # Times floor to 10 minutes, so a label cannot be matched across builds by an exact
    # first-decode time, nor a row to an outside track by the second.
    assert (r["n"], r["first_utc"], r["last_utc"], r["pos_utc"]) == (
        40, _utc(1, 0), _utc(3, 50), _utc(3, 50))
    assert set(r) == {c for c, _t in publish.SCHEMAS["hfdl_aircraft"]}
    assert "ac_icao" not in {c for c, _t in publish.SCHEMAS["hfdl_aircraft"]}


def test_hfdl_aircraft_one_label_per_aircraft_across_stations_numbered_by_first_heard():
    rows = publish.build_hfdl_aircraft({"agg:hfdl_aircraft": [
        _ac(rid="W2NAF", icao="BBBBBB", first=(2, 0)),
        _ac(rid="AC0G/S", icao="BBBBBB", first=(2, 30)),
        _ac(rid="AC0G/S", icao="AAAAAA", first=(1, 0))]}, BUILT)
    lab = {(r["reporter_id"], r["first_utc"]): r["aircraft"] for r in rows}
    assert lab[("AC0G/S", _utc(1, 0))] == "a1"          # heard first anywhere
    assert lab[("W2NAF", _utc(2, 0))] == lab[("AC0G/S", _utc(2, 30))] == "a2"


def test_hfdl_aircraft_without_a_position_keeps_its_count_and_no_place():
    r = publish.build_hfdl_aircraft({"agg:hfdl_aircraft": [
        _ac(npos=0, lat=0.0, lon=0.0)]}, BUILT)[0]
    assert (r["lat"], r["lon"], r["pos_utc"]) == (None, None, None) and r["n"] == 40


def test_hfdl_aircraft_drops_rows_without_a_reporter_or_an_address():
    rows = publish.build_hfdl_aircraft({"agg:hfdl_aircraft": [
        _ac(rid=""), _ac(icao=""), _ac(lat=float("nan"))]}, BUILT)
    assert len(rows) == 1 and rows[0]["lat"] is None and rows[0]["lon"] is None


def test_hfdl_aircraft_query_reads_24_h_of_decoded_aircraft_frames_and_honours_set_asides():
    cols, sql = publish.PAGE_AGG_QUERIES["hfdl_aircraft"]
    assert sql.startswith("/* agg:hfdl_aircraft */")
    assert "FROM sigmondb.hfdl_frame FINAL" in sql and "direction = 'air_to_ground'" in sql
    assert "INTERVAL 24 HOUR" in sql and "ac_icao != ''" in sql
    assert "set_aside" in sql and "'hfdl'" in sql
    assert "round(" in sql
    # The newest position is the one decoded last: aircraft-reported position times run up
    # to hours into the future on wd30 (41 of ~4,900 on 2026-12-07), so they never order.
    assert "pos_time" not in sql
    assert "argMaxIf(assumeNotNull(lat), time," in sql
    assert cols == ("reporter_id", "ac_icao", "n", "first_t", "last_t", "lat", "lon", "npos",
                    "pos_t")


def test_hfdl_aircraft_is_a_snapshot_page_table_that_fails_alone(monkeypatch):
    assert "hfdl_aircraft" in publish.TABLES and "hfdl_aircraft" not in publish.HISTORY_TABLES
    base = {"solution": [], "transmitter": [], "receiver": [], "waveform": [],
            "agg:hfdl_heard": [_heard()], "agg:hfdl_aircraft": [_ac()]}
    assert len(publish.build_all(base, BUILT, out=lambda s: None)["hfdl_aircraft"]) == 1

    def boom(*a, **k):
        raise ValueError("odd row")
    monkeypatch.setattr(publish, "build_hfdl_aircraft", boom)
    logs = []
    t = publish.build_all(base, BUILT, out=logs.append)
    assert "hfdl_aircraft" not in t and "hfdl_heard" in t
    assert any("hfdl_aircraft: build FAILED" in s for s in logs)


def test_hfdl_aircraft_numbers_by_the_earliest_decode_at_any_station_not_the_last_row():
    rows = publish.build_hfdl_aircraft({"agg:hfdl_aircraft": [
        _ac(rid="AC0G/S", icao="BBBBBB", first=(0, 30)),
        _ac(rid="W2NAF", icao="BBBBBB", first=(2, 0)),
        _ac(rid="W2NAF", icao="AAAAAA", first=(1, 0))]}, BUILT)
    lab = {(r["reporter_id"], r["first_utc"]): r["aircraft"] for r in rows}
    assert lab[("AC0G/S", _utc(0, 30))] == lab[("W2NAF", _utc(2, 0))] == "a1"
    assert lab[("W2NAF", _utc(1, 0))] == "a2"


# station_status_latest: the newest sigmond status row per station, for the dashboards.

def test_latest_view_ignores_future_time():
    sql = publish.station_status_latest_sql()
    assert "received_at" in sql and "time <= received_at + 600" in sql
    assert "LIMIT 1 BY reporter_id" in sql and "received_at DESC" in sql
    assert "FROM sigmondb.station_status" in sql
    assert sql.startswith("/* agg:station_status_latest */")


def test_status_latest_query_names_only_the_public_columns():
    cols, sql = publish.PAGE_AGG_QUERIES["station_status_latest"]
    assert cols == ("reporter_id", "station", "time", "received_at", "verdict", "reason",
                    "devices_json", "clients_json")
    assert not re.search(r"services_json|interval_sec|blocks_json|timing_json|uploads_json"
                         r"|sender|host_key", sql)
    t = datetime(2026, 12, 23, 12)
    row = dict(zip(cols, ("A/B", "A/B", t, t, "OK", "see /etc/secret on 10.1.2.3", "[]", "{}")))
    out = publish.build_station_status_latest({"agg:station_status_latest": [row]}, BUILT)[0]
    assert set(out) == {c for c, _t in publish.SCHEMAS["station_status_latest"]} == {
        "reporter_id", "station", "time_utc", "received_at_utc", "verdict", "reason",
        "devices_json", "clients_json", "built_at_utc"}
    assert out["reason"] == "" and out["verdict"] == "OK"
    row["verdict"], row["reason"] = "ok; drop", "doctor: 2 findings"
    out = publish.build_station_status_latest({"agg:station_status_latest": [row]}, BUILT)[0]
    assert (out["verdict"], out["reason"]) == ("", "doctor: 2 findings")


def test_status_latest_one_row_per_station_newest_received_wins():
    def r(rid, rec, verdict):
        return dict(reporter_id=rid, station=rid, time=rec, received_at=rec, verdict=verdict,
                    reason="", devices_json="{}", clients_json="{}")
    t = datetime(2026, 12, 23, 12)
    rows = publish.build_station_status_latest({"agg:station_status_latest": [
        r("AC0G/B4", t, "OK"), r("AC0G/B4", t.replace(minute=5), "INVALID"), r("", t, "OK")]}, BUILT)
    assert [(x["reporter_id"], x["verdict"]) for x in rows] == [("AC0G/B4", "INVALID")]
    assert rows[0]["received_at_utc"] == t.replace(minute=5, tzinfo=timezone.utc).timestamp()


def test_status_latest_is_built_only_when_its_aggregate_was_read():
    assert "station_status_latest" in publish.TABLES
    base = {"solution": [], "transmitter": [], "receiver": [], "waveform": []}
    assert "station_status_latest" not in publish.build_all(base, BUILT, out=lambda s: None)
    t = publish.build_all(dict(base, **{"agg:station_status_latest": []}), BUILT,
                          out=lambda s: None)
    assert t["station_status_latest"] == []


def test_status_latest_query_breaks_received_at_ties_on_time():
    assert "received_at DESC, time DESC LIMIT 1 BY reporter_id" in publish.station_status_latest_sql()


def test_status_latest_tie_on_received_at_newest_time_wins():
    rec = datetime(2026, 12, 23, 12)

    def r(minute, verdict):
        return dict(reporter_id="AC0G-B4", station="AC0G-B4", time=rec.replace(minute=minute - 10),
                    received_at=rec, verdict=verdict, reason="", devices_json="[]", clients_json="{}")
    for order in ((r(20, "OK"), r(30, "INVALID")), (r(30, "INVALID"), r(20, "OK"))):
        rows = publish.build_station_status_latest({"agg:station_status_latest": list(order)}, BUILT)
        assert [x["verdict"] for x in rows] == ["INVALID"]


def test_status_latest_devices_and_clients_use_the_public_shape():
    t = datetime(2026, 12, 23, 12)
    dev = json.dumps([
        {"type": "rx888", "model": "RX-888 mk2", "state": "ok", "serial": "ABC123",
         "detail": {"firmware": "1.2"}},
        {"type": "gpsdo", "model": "host.example.org:22", "state": "weird"},
        {"type": "secretbox", "model": "X", "state": "ok"}])
    cli = json.dumps({"radiod-main": "active", "10.1.2.3": "active", "ka9q-web": "exploded"})
    row = dict(reporter_id="AC0G-B4", station="AC0G-B4", time=t, received_at=t, verdict="OK",
               reason="", devices_json=dev, clients_json=cli)
    out = publish.build_station_status_latest({"agg:station_status_latest": [row]}, BUILT)[0]
    assert json.loads(out["devices_json"]) == [
        {"type": "rx888", "model": "RX-888 mk2", "state": "ok"},
        {"type": "gpsdo", "model": "", "state": "unknown"}]
    assert json.loads(out["clients_json"]) == {"radiod-main": "active"}
    for leak in ("ABC123", "firmware", "serial", "detail", "host.example", "10.1.2.3", "secretbox"):
        assert leak not in out["devices_json"] + out["clients_json"]
    row["devices_json"] = row["clients_json"] = "not json"
    out = publish.build_station_status_latest({"agg:station_status_latest": [row]}, BUILT)[0]
    assert out["devices_json"] == out["clients_json"] == ""
