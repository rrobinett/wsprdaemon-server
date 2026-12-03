"""Tests for fleetboard.hierarchy: site > station > receiver, built from the
station map and the newest drift report per station.  Fixtures follow the real
2026-12-03 rows, grid squares only."""
from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fleetboard.hierarchy import ROLES, assemble, callsign_of  # noqa: E402
from fleetboard.info import Info  # noqa: E402
from fleetboard.sources import HostReport, ReceiverRef  # noqa: E402
from fleetboard.stations import Station  # noqa: E402

T = datetime(2026, 12, 3, 12, 0)


def rx(reporter_id, radiod_id="", grid6=""):
    return ReceiverRef(reporter_id, grid6, radiod_id)


def host(station, reporter_id, receivers, ingested=T):
    return HostReport(station, reporter_id, tuple(receivers), "v3.96", "blessed",
                      0, 0, ingested, ingested)


def st(name, grid6, *reporters):
    return Station(name, grid6, {"wspr_spots": tuple(reporters)})


MAP = [
    st("AC0G-B1A", "EM38ww", "AC0G/B1A"),
    st("AC0G-B1B", "EM38ww", "AC0G/B1B"),
    st("AC0G-ND", "EN16ov", "AC0G/ND"),
    st("W2NAF", "FN21ei", "W2NAF"),
    st("KFS-OMNI", "CM87tj", "KFS/OMNI"),
    st("KFS-SW", "CM87tj", "KFS/SW"),
    st("KFS-SE", "CM87tj", "KFS/SE"),
    st("KFS-NW", "CM87tj", "KFS/NW"),
    st("W3USR-02", "FN20xx", "W3USR-02"),
]

HOSTS = {
    "AC0G-B2": host("AC0G-B2", "AC0G/B2", [
        rx("AC0G/B1A", "ac0g-b1-a-status.local", "EM38ww"),
        rx("AC0G/B1B", "ac0g-b1-b-status.local", "EM38ww")]),
    "AC0G-ND": host("AC0G-ND", "AC0G/ND", [rx("AC0G/ND", "AC0G-ND-status.local", "EN16ov")]),
    "W2NAF": host("W2NAF", "W2NAF", [rx("W2NAF", "W2NAF-status.local", "FN21ei")]),
    "KFS-MAIN": host("KFS-MAIN", "KFS/MAIN", [
        rx("KFS/%s" % a, "KFS-%s-status.local" % a, "CM87tj") for a in ("OMNI", "SW", "SE", "NW")]),
}

INFO_B1 = Info({("AC0G", "EM38"): "Michael Hauan"}, {},
               {"ac0g-b1-a-status.local": "AC0G-B1", "ac0g-b1-b-status.local": "AC0G-B1"})


def test_callsign_of():
    assert [callsign_of(r) for r in ("W2NAF", "AC0G/B1A", "AB4EJ-RX888", "W3USR/PENTHOUSE", "N8UR-SIGMOND")] \
        == ["W2NAF", "AC0G", "AB4EJ", "W3USR", "N8UR"]


def test_b1_inferred_through_b2():
    f = assemble(MAP, HOSTS, INFO_B1)
    b1 = f.stations["AC0G-B1"]
    assert b1.role == "radio host" and b1.report is None and b1.seen_through == "AC0G-B2"
    assert f.stations["AC0G-B2"].role == "transporter"
    assert f.receivers["AC0G-B1A"].station == "AC0G-B2" and f.receivers["AC0G-B1A"].radio_host == "AC0G-B1"
    assert set(f.sites[("AC0G", "EM38")]) >= {"AC0G-B1", "AC0G-B2"}


def test_nd_is_its_own_radio_host_and_own_site():
    f = assemble(MAP, HOSTS, INFO_B1)
    assert f.stations["AC0G-ND"].role == "station" and f.receivers["AC0G-ND"].radio_host is None
    assert "AC0G-ND" in f.sites[("AC0G", "EN16")]


def test_receiver_listed_by_two_reports_goes_to_the_transporter():
    hosts = dict(HOSTS, **{"AC0G-B1": host("AC0G-B1", "AC0G/B1", [rx("AC0G/B1A", "ac0g-b1-a-status.local")])})
    f = assemble(MAP, hosts, INFO_B1)
    assert f.receivers["AC0G-B1A"].station == "AC0G-B2"
    assert sum("AC0G-B1A" in s.receivers for s in f.stations.values()) == 1
    assert f.stations["AC0G-B1"].report is not None and f.stations["AC0G-B1"].role == "radio host"


def test_map_station_without_report_stands_alone():
    f = assemble(MAP, HOSTS, INFO_B1)
    w = f.stations["W3USR-02"]
    assert w.report is None and w.role == "station" and w.receivers == ["W3USR-02"]
    assert w.site == ("W3USR", "FN20")


def test_unmapped_radiod_keeps_its_stem():
    f = assemble(MAP, HOSTS, Info({}, {}, {}))
    assert "KFS-OMNI" in f.stations and f.stations["KFS-OMNI"].role == "radio host"


def test_report_with_no_receivers_still_appears():
    f = assemble(MAP, dict(HOSTS, X=host("X", "X1", [])), INFO_B1)
    assert f.stations["X"].receivers == [] and f.stations["X"].role == "station"


# Beyond the brief's seven: the tie-break, the KFS transporter, the controller
# rulings (operators, display_name) and deterministic ordering.

def test_tie_between_two_reports_goes_to_the_newest():
    later = datetime(2026, 12, 3, 13, 0)
    # Neither report names another machine for W2NAF: a tie, the newest wins.
    hosts = {"A": host("A", "A1", [rx("W2NAF")]),
             "W2NAF": host("W2NAF", "W2NAF", [rx("W2NAF")], ingested=later)}
    assert assemble(MAP, hosts, Info({}, {}, {})).receivers["W2NAF"].station == "W2NAF"
    hosts["A"] = host("A", "A1", [rx("W2NAF")], ingested=later.replace(hour=14))
    assert assemble(MAP, hosts, Info({}, {}, {})).receivers["W2NAF"].station == "A"
    # A transporter beats a newer report that hosts its own radiod.
    hosts["A"] = host("A", "A1", [rx("W2NAF", "W2NAF-status.local")])
    hosts["W2NAF"] = host("W2NAF", "W2NAF", [rx("W2NAF", "W2NAF-status.local")], ingested=later)
    assert assemble(MAP, hosts, Info({}, {}, {})).receivers["W2NAF"].station == "A"


def test_kfs_main_transports_four_receivers_from_four_radio_hosts():
    f = assemble(MAP, HOSTS, INFO_B1)
    main = f.stations["KFS-MAIN"]
    assert main.role == "transporter" and main.site == ("KFS", "CM87")
    assert main.receivers == ["KFS-NW", "KFS-OMNI", "KFS-SE", "KFS-SW"]
    for a in ("OMNI", "SW", "SE", "NW"):
        h = f.stations["KFS-" + a]
        assert h.report is None and h.seen_through == "KFS-MAIN" and h.site == ("KFS", "CM87")
        assert f.receivers["KFS-" + a].radio_host == "KFS-" + a
    assert f.sites[("KFS", "CM87")] == ["KFS-MAIN", "KFS-NW", "KFS-OMNI", "KFS-SE", "KFS-SW"]


def test_operators_and_display_names_come_from_info():
    info = Info({("AC0G", "EM38"): "Michael Hauan"}, {"AC0G-B2": "Scranton B2"}, INFO_B1.radio_host)
    f = assemble(MAP, HOSTS, info)
    assert f.operators == {("AC0G", "EM38"): "Michael Hauan"}
    assert f.stations["AC0G-B2"].display_name == "Scranton B2"
    assert f.stations["W2NAF"].display_name is None


def test_every_station_has_a_known_role_and_sorted_keys():
    f = assemble(MAP, HOSTS, INFO_B1)
    assert all(s.role in ROLES for s in f.stations.values())
    assert list(f.stations) == sorted(f.stations)
    assert list(f.receivers) == sorted(f.receivers)
    assert list(f.sites) == sorted(f.sites)
    assert all(v == sorted(v) for v in f.sites.values())
    assert sorted(k for v in f.sites.values() for k in v) == sorted(f.stations)


def test_receiver_reporter_ids_are_the_union_of_sources():
    m = [Station("AC0G-ND", "EN16ov", {"wspr_spots": ("AC0G/ND",), "ft8": ("AC0G/ND", "AC0G-ND")})]
    f = assemble(m, {}, Info({}, {}, {}))
    assert f.receivers["AC0G-ND"].reporter_ids == ("AC0G/ND", "AC0G-ND")
    assert f.stations["AC0G-ND"].site == ("AC0G", "EN16")


def test_unmapped_odd_radiod_names_are_hashed():
    import hmac
    import hashlib
    import pytest
    key = b"test-alias-key"
    hosts = {"AC0G-ND": host("AC0G-ND", "AC0G/ND", [rx("AC0G/ND", "nd-rx888.local", "EN16ov")]),
             "W2NAF": host("W2NAF", "W2NAF", [rx("W2NAF", "10.0.0.5", "FN21ei")])}
    with pytest.raises(ValueError):
        assemble(MAP, hosts, Info({}, {}, {}))
    f = assemble(MAP, hosts, Info({}, {}, {}), alias_key=key)
    want = {"RADIO-" + hmac.new(key, r.encode(), hashlib.sha256).hexdigest()[:8]
            for r in ("nd-rx888.local", "10.0.0.5")}
    assert {f.receivers["AC0G-ND"].radio_host, f.receivers["W2NAF"].radio_host} == want
    assert want <= set(f.stations)
    # The -status.local form still gives its stem, in any case.
    f = assemble(MAP, {"X": host("X", "X1", [rx("W2NAF", "W2NAF-Status.LOCAL")])}, Info({}, {}, {}))
    assert f.receivers["W2NAF"].radio_host == "W2NAF"
