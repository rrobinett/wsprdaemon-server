"""Tests for fleetboard.sources: pure parse/query-building, no database."""
from __future__ import annotations

import json
import sys
import types as _types
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
for _mod in ('clickhouse_connect', 'clickhouse_driver'):
    if _mod not in sys.modules:
        _stub = _types.ModuleType(_mod)
        _stub.Client = object
        _stub.get_client = lambda **kw: None
        sys.modules[_mod] = _stub

from fleetboard import sources  # noqa: E402

NOW = datetime(2026, 11, 16, 12, 0, 0)


def test_last_arrival_keys_source_and_reporter():
    t = datetime(2026, 11, 16, 11, 55)
    a = sources.parse({"wspr_spots_last": [("AC0G", t)], "ft8_last": [("AC0G", t)]})
    assert a.last_arrival == {("wspr_spots", "AC0G"): t, ("ft8", "AC0G"): t}


def test_epoch_ingested_at_is_no_arrival():
    a = sources.parse({"wspr_noise_last": [("OLD", sources.EPOCH)]})
    assert a.last_arrival == {}


def test_hourly_for_every_source_but_noise():
    h = datetime(2026, 11, 16, 10)
    a = sources.parse({"wspr_spots_hourly": [("A", h, 30)], "hfdl_hourly": [("A", h, 5)],
                       "codar_hourly": [("A", h, 2)], "wspr_noise_hourly": [("A", h, 9)]})
    assert a.hourly == {("wspr_spots", "A"): {h: 30}, ("hfdl", "A"): {h: 5},
                        ("codar", "A"): {h: 2}}
    names = {n for n in sources.queries(NOW) if n.endswith("_hourly")}
    assert names == {"wspr_spots_hourly", "ft8_hourly", "codar_hourly", "hfdl_hourly"}


def test_usual_sources_unchanged():
    # activity_low and spots_vs_usual read these two only; the wider hourly
    # set serves client_quiet's usual-hours rule.
    assert sources.USUAL_SOURCES == ("wspr_spots", "ft8")


def test_days_and_gap_parse():
    d1, d2 = date(2026, 11, 14), date(2026, 11, 15)
    a = sources.parse({"codar_days": [("S", d1), ("S", d2), ("S", d1)],
                       "codar_gap": [("S", 120)]})
    assert a.days_active == {("codar", "S"): frozenset({d1, d2})}
    assert a.usual_gap_s == {("codar", "S"): 120.0}


def test_queries_use_ingested_at_for_last_and_time_for_statistics():
    q = sources.queries(NOW)
    lasts = [s for n, s in q.items() if n.endswith("_last")]
    assert len(lasts) == len(sources.SOURCES)
    assert all("ingested_at" in s for s in lasts)
    for n, s in q.items():
        if n.endswith(("_gap", "_days")):
            assert "ingested_at" not in s


def test_codar_and_hfdl_split_on_rate():
    q = sources.queries(NOW)
    assert "rate_hz_per_s != 0" in q["codar_last"]
    assert "rate_hz_per_s = 0" in q["hfdl_last"]


def test_ft8_only():
    q = sources.queries(NOW)
    assert all("mode = 'ft8'" in s for n, s in q.items() if n.startswith("ft8_"))


def test_every_query_bounded_and_reporter_first():
    for n, s in sources.queries(NOW).items():
        assert "INTERVAL" in s and "2026-11-16 12:00:00" in s, n
        if n != "drift_hosts":  # keyed by hostname, not reporter
            assert " AS reporter" in s, n


def test_fetch_runs_every_query():
    class R:  # stands in for a clickhouse_connect result
        result_rows: list = []
    seen = []

    class C:
        def query(self, sql):
            seen.append(sql)
            return R()
    a = sources.fetch(C(), NOW)
    assert len(seen) == len(sources.queries(NOW))
    assert a.last_arrival == {}


def test_window_lengths_pinned():
    from datetime import timezone  # noqa: F401
    for n, s in sources.queries(NOW).items():
        if n.endswith("_last"):
            # 30 days, so a long silence still reads as silence; the time
            # clause, one day wider, lets ClickHouse prune partitions.
            assert "ingested_at > toDateTime('2026-11-16 12:00:00', 'UTC') - INTERVAL 30 DAY" in s, n
            assert "AND time > toDateTime('2026-11-16 12:00:00', 'UTC') - INTERVAL 31 DAY" in s, n
        elif n.endswith("_days"):
            assert "time > toDateTime('2026-11-16 12:00:00', 'UTC') - INTERVAL 14 DAY" in s, n
        elif n.endswith("_gap"):
            assert "time > toDateTime('2026-11-16 12:00:00', 'UTC') - INTERVAL 7 DAY" in s, n
        elif n.endswith("_hourly"):
            assert "time > toDateTime('2026-11-16 12:00:00', 'UTC') - INTERVAL 171 HOUR" in s, n
            assert "+ INTERVAL" not in s, n


def test_gap_sql_quantile_and_leading_zero():
    for n, s in sources.queries(NOW).items():
        if n.endswith("_gap"):
            assert "quantileExact(0.9)" in s, n
            assert "arrayPopFront(arrayDifference(" in s, n


def test_aware_datetimes_normalised_to_naive_utc():
    from datetime import timedelta, timezone
    t = datetime(2026, 11, 16, 11, 55, tzinfo=timezone.utc)
    est = timezone(timedelta(hours=-5))
    h = datetime(2026, 11, 16, 5, tzinfo=est)  # 10:00 UTC
    a = sources.parse({
        "ft8_last": [("A", t), ("EPOCHAWARE", datetime(1970, 1, 1, tzinfo=timezone.utc))],
        "wspr_spots_hourly": [("A", h, 7)],
    })
    assert a.last_arrival == {("ft8", "A"): datetime(2026, 11, 16, 11, 55)}
    assert a.hourly == {("wspr_spots", "A"): {datetime(2026, 11, 16, 10): 7}}


RX_B1A = {"grid6": "EM38ww", "pos_source": "operator", "radiod_id": "ac0g-b1-a-status.local",
          "reporter_id": "AC0G/B1A"}
RX_B1B = {"grid6": "EM38ww", "pos_source": "operator", "radiod_id": "ac0g-b1-b-status.local",
          "reporter_id": "AC0G/B1B"}
RJ_B2 = json.dumps([RX_B1A, RX_B1B])
T1 = datetime(2026, 11, 16, 11, 50)
I1 = datetime(2026, 11, 16, 11, 55)


def test_drift_hosts_keeps_newest_report_per_station():
    rows = [("AC0G-B2", "AC0G/B2", RJ_B2, "v3.95.7", "candidate", 0, 2, T1, I1)]
    act = sources.parse({"drift_hosts": rows}, NOW)
    h = act.hosts["AC0G-B2"]
    assert h.reporter_id == "AC0G/B2" and h.release == "v3.95.7"
    assert [r.reporter_id for r in h.receivers] == ["AC0G/B1A", "AC0G/B1B"]
    assert h.receivers[0].radiod_id == "ac0g-b1-a-status.local"


def test_drift_hosts_bad_receivers_json_gives_no_receivers():
    for bad in ("", "not json", "{}", '[1, "x"]', '[{"grid6": "EM38ww"}]'):
        act = sources.parse({"drift_hosts": [("W2NAF", "W2NAF", bad, "v3.95.6", "blessed",
                                              0, 0, T1, I1)]}, NOW)
        assert act.hosts["W2NAF"].receivers == ()


def test_drift_hosts_duplicate_receiver_listed_once():
    rj = json.dumps([RX_B1A, RX_B1A])
    act = sources.parse({"drift_hosts": [("AC0G-B2", "AC0G/B2", rj, "v3.95.7", "candidate",
                                          0, 0, T1, I1)]}, NOW)
    assert len(act.hosts["AC0G-B2"].receivers) == 1


def test_drift_hosts_skips_row_stamped_in_the_future():
    ahead = datetime(2026, 11, 16, 12, 30)
    act = sources.parse({"drift_hosts": [("A", "A", "", "v1", "none", 0, 0, ahead, I1)]}, NOW)
    assert act.hosts == {}


def test_drift_hosts_query_guards_future_and_window():
    q = sources.queries(NOW)["drift_hosts"]
    assert "LIMIT 1 BY hostname" in q and "INTERVAL 30 DAY" in q and "SECOND" in q \
        and "hostname != ''" in q


def test_station_key_prefers_station_field():
    assert sources.station_key({"hostname": "AC0G-B2"}) == "AC0G-B2"
    assert sources.station_key({"hostname": "AC0G-B2", "station": "AC0G-B2X"}) == "AC0G-B2X"
    assert sources.station_key({"hostname": "AC0G-B2", "station": ""}) == "AC0G-B2"


def test_drift_hosts_query_reads_faults_and_counts():
    q = sources.queries(NOW)["drift_hosts"]
    assert "faults_json" in q and "counts_json" in q


def test_drift_hosts_carries_faults_and_counts():
    faults = json.dumps([{"kind": "build", "subject": "station-web", "fix": "smd align --apply"}])
    counts = json.dumps({"source": {"drift": 15}, "host": {"drift": 1}})
    act = sources.parse({"drift_hosts": [("KFS-MAIN", "KFS/MAIN", "", "v3.95.6", "blessed",
                                          1, 17, T1, I1, faults, counts)]}, NOW)
    h = act.hosts["KFS-MAIN"]
    assert h.faults[0]["subject"] == "station-web"
    assert h.counts == {"source": {"drift": 15}, "host": {"drift": 1}}


def test_drift_hosts_bad_counts_read_as_none():
    for bad in ("", "not json", "[1]", None):
        act = sources.parse({"drift_hosts": [("A", "A", "", "v3.96", "blessed", 0, 0, T1, I1,
                                              "[]", bad)]}, NOW)
        assert act.hosts["A"].counts == {}
