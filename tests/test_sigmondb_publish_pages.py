"""sigmondb publish: hfdl_heard and station_names, the tables the live HFDL map reads in place
of sigmondb.arrival and fleet.station_map, so the anonymous user can lose its raw grants."""
import os
import re
import sys
from datetime import datetime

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
