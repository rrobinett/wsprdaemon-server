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
    lasts = {n: s for n, s in q.items() if n.endswith("_last")}
    assert len(lasts) == len(sources.SOURCES)
    assert all("ingested_at" in s for n, s in lasts.items() if n != "status_last")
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
        if n != "drift_hosts":  # keyed by station, not reporter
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
            col = "received_at" if n == "status_last" else "ingested_at"
            assert "%s > toDateTime('2026-11-16 12:00:00', 'UTC') - INTERVAL 30 DAY" % col in s, n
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
    assert "LIMIT 1 BY skey" in q and "INTERVAL 30 DAY" in q and "SECOND" in q \
        and "(station != '' OR hostname != '')" in q
    # the key: the station designator when the row names one, else the hostname
    assert "if(station != '', station, hostname) AS skey" in q
    for c in ("site_name", "role", "following_json", "versions_json", "instruments_json",
              "clients_json", "actions_json", "host_key", "rx_grid"):
        assert c in q, c


V2_TAIL = dict(
    station="AC0G-B1", site_name="AC0G", role="radiod-only",
    following_json=json.dumps({"release": "v3.96", "candidate": False}),
    versions_json=json.dumps({"sigmond": {"sha": "abcdef012", "pin": "", "want": "123456789"}}),
    instruments_json=json.dumps([{"type": "rx888", "model": "RX888 MkII", "state": "ok",
                                  "serial": "S1", "detail": {}}, "junk"]),
    clients_json=json.dumps({"hf-timestd": "active"}),
    actions_json=json.dumps([{"fix": "smd align --apply", "subjects": ["sigmond"], "count": 1}]),
    host_key="hk-b1", rx_grid="EM38ww", hostname="b1-host")


def _v2_row(key="AC0G-B1", ing=I1, **over):
    tail = dict(V2_TAIL, **over)
    return (key, tail["station"], "", "v3.96", "blessed", 0, 1, T1, ing, "[]", "{}",
            *(tail[k] for k in ("station", "site_name", "role", "following_json",
                                "versions_json", "instruments_json", "clients_json",
                                "actions_json", "host_key", "rx_grid", "hostname")))


def test_drift_hosts_v2_row_keys_by_station_and_carries_its_report():
    act = sources.parse({"drift_hosts": [_v2_row()]}, NOW)
    h = act.hosts["AC0G-B1"]
    assert h.station == "AC0G-B1" and h.own_report
    assert (h.site_name, h.role, h.rx_grid, h.hostname) == ("AC0G", "radiod-only", "EM38ww", "b1-host")
    assert h.following == {"release": "v3.96", "candidate": False}
    assert h.versions["sigmond"]["want"] == "123456789"
    assert [i["type"] for i in h.instruments] == ["rx888"]   # a non-object entry drops
    assert h.clients == {"hf-timestd": "active"}
    assert h.actions[0]["fix"] == "smd align --apply"


def test_drift_hosts_v1_row_is_no_own_report():
    act = sources.parse({"drift_hosts": [("b4-vm", "AC0G/B4", "", "v3.95", "blessed",
                                          0, 0, T1, I1)]}, NOW)
    h = act.hosts["b4-vm"]
    assert not h.own_report and h.role == "" and h.site_name == ""
    assert h.instruments == () and h.clients == {} and h.versions == {}


def test_drift_hosts_v2_report_supersedes_the_same_machines_v1_report():
    # A station that upgrades files under its designator; its older hostname-keyed
    # report from the same machine (same host_key) must not linger as a second row.
    old = ("b1-host", "", "", "v3.95", "blessed", 0, 0, T1, datetime(2026, 11, 15, 6, 0),
           "[]", "{}", "", "", "", "", "", "", "", "", "hk-b1")
    act = sources.parse({"drift_hosts": [old, _v2_row()]}, NOW)
    assert set(act.hosts) == {"AC0G-B1"}
    # but a machine without a host_key, or another machine, keeps its own row
    other = ("b2-host", "", "", "v3.95", "blessed", 0, 0, T1, I1,
             "[]", "{}", "", "", "", "", "", "", "", "", "")
    act = sources.parse({"drift_hosts": [other, _v2_row()]}, NOW)
    assert set(act.hosts) == {"AC0G-B1", "b2-host"}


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


def _v1_row(host, host_key, ing=I1):
    return (host, "", "", "v3.95", "blessed", 0, 0, T1, ing,
            "[]", "{}", "", "", "", "", "", "", "", "", host_key)


def test_cloned_machine_id_never_hides_a_station(capsys):
    # Two machines cloned from one image share /etc/machine-id, so one host_key.
    act = sources.parse({"drift_hosts": [_v1_row("b2-host", "hk"), _v1_row("b3-host", "hk")]}, NOW)
    assert set(act.hosts) == {"b2-host", "b3-host"}
    act = sources.parse({"drift_hosts": [_v2_row("AC0G-B1", host_key="hk"),
                                         _v2_row("AC0G-B3", station="AC0G-B3", host_key="hk")]}, NOW)
    assert set(act.hosts) == {"AC0G-B1", "AC0G-B3"}
    assert capsys.readouterr().err == ""


def test_v1_to_v2_collapse_is_logged(capsys):
    old = _v1_row("b1-host", "hk-b1", ing=datetime(2026, 11, 15, 6, 0))
    act = sources.parse({"drift_hosts": [_v2_row(), old]}, NOW)
    assert set(act.hosts) == {"AC0G-B1"}
    err = capsys.readouterr().err
    assert "b1-host" in err and "AC0G-B1" in err


def test_status_arrival_reads_received_at_not_ingested_at():
    s = sources.queries(NOW)["status_last"]
    assert "max(received_at)" in s and "ingested_at" not in s
    assert "FROM sigmondb.station_status" in s and s.startswith("SELECT reporter_id AS reporter")


def test_status_newest_breaks_received_at_ties_on_time():
    s = sources.queries(NOW)["status_newest"]
    assert "ORDER BY reporter_id, received_at DESC, time DESC LIMIT 1 BY reporter_id" in s
    assert "time <= received_at + INTERVAL" in s


def test_status_arrival_parses_like_any_source():
    t = datetime(2026, 11, 16, 11, 55)
    a = sources.parse({"status_last": [("AC0G/B4", t)]})
    assert a.last_arrival == {("status", "AC0G/B4"): t}


def test_status_newest_keeps_one_row_per_station_keyed_as_the_fleet():
    q = sources.queries(NOW)["status_newest"]
    assert "LIMIT 1 BY reporter_id" in q and "received_at DESC" in q
    # a row stamped over 600 s after it arrived is ignored, measured against received_at
    assert "AND time <= received_at + INTERVAL 600 SECOND " in q
    assert "time <= toDateTime" not in q
    t = datetime(2026, 11, 16, 11, 58)
    a = sources.parse({"status_newest": [("AC0G/B4", "INVALID", "doctor: 2 findings", t)]})
    assert a.status == {"AC0G-B4": sources.StatusRow("INVALID", "doctor: 2 findings", t)}
