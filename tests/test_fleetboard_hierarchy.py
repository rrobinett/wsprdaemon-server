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


def test_unmapped_radiod_stem_names_no_machine():
    # Rule 4: an unmapped stem that is no other reporting station's key stays
    # with the reporting station; no phantom radio host appears.
    f = assemble(MAP, HOSTS, Info({}, {}, {}))
    assert not {"KFS-OMNI", "KFS-SW", "KFS-SE", "KFS-NW"} & set(f.stations)
    assert f.stations["KFS-MAIN"].role == "station"
    assert all(f.receivers["KFS-" + a].radio_host is None for a in ("OMNI", "SW", "SE", "NW"))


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


KFS_INFO = Info({}, {}, {"kfs-omni-status.local": "KFS-OMNI-SW", "kfs-sw-status.local": "KFS-OMNI-SW",
                        "kfs-se-status.local": "KFS-SE-NW", "kfs-nw-status.local": "KFS-SE-NW"})
KFS_HOSTS = dict(HOSTS, **{
    "KFS-OMNI-SW": host("KFS-OMNI-SW", "KFS/OMNI", [
        rx("KFS/OMNI", "KFS-OMNI-status.local", "CM87tj"), rx("KFS/SW", "KFS-SW-status.local", "CM87tj")]),
    "KFS-SE-NW": host("KFS-SE-NW", "KFS/SE", [
        rx("KFS/SE", "KFS-SE-status.local", "CM87tj"), rx("KFS/NW", "KFS-NW-status.local", "CM87tj")]),
})


def test_kfs_main_transports_four_receivers_from_two_radio_hosts():
    # The live 2026-12-03 rows: KFS-MAIN lists all four; the two radio hosts
    # report themselves; the hand-kept mapping names them.
    f = assemble(MAP, KFS_HOSTS, KFS_INFO)
    main = f.stations["KFS-MAIN"]
    assert main.role == "transporter" and main.site == ("KFS", "CM87")
    assert main.receivers == ["KFS-NW", "KFS-OMNI", "KFS-SE", "KFS-SW"]
    for h, mine in (("KFS-OMNI-SW", ("OMNI", "SW")), ("KFS-SE-NW", ("SE", "NW"))):
        n = f.stations[h]
        assert n.role == "radio host" and n.report is not None and n.seen_through is None
        assert n.receivers == [] and n.site == ("KFS", "CM87")
        for a in mine:
            assert f.receivers["KFS-" + a].station == "KFS-MAIN"
            assert f.receivers["KFS-" + a].radio_host == h
    for a in ("OMNI", "SW", "SE", "NW"):
        assert sum("KFS-" + a in s.receivers for s in f.stations.values()) == 1
    assert [k for k, s in f.stations.items() if s.role == "radio host"] == ["KFS-OMNI-SW", "KFS-SE-NW"]
    assert f.sites[("KFS", "CM87")] == ["KFS-MAIN", "KFS-OMNI-SW", "KFS-SE-NW"]


def test_kfs_without_mapping_has_no_phantoms():
    f = assemble(MAP, KFS_HOSTS, Info({}, {}, {}))
    assert not {"KFS-OMNI", "KFS-SW", "KFS-SE", "KFS-NW"} & set(f.stations)
    assert all(s.role == "station" for k, s in f.stations.items() if k.startswith("KFS-"))
    assert all(f.receivers["KFS-" + a].radio_host is None for a in ("OMNI", "SW", "SE", "NW"))


def test_own_stem_is_the_reporting_station():
    # AB4EJ-RX888 reports radiod AB4EJ-status.local: its own radiod, not a machine AB4EJ.
    m = [st("AB4EJ-RX888", "EM63fj", "AB4EJ-RX888")]
    f = assemble(m, {"AB4EJ-RX888": host("AB4EJ-RX888", "AB4EJ-RX888",
                                         [rx("AB4EJ-RX888", "AB4EJ-status.local", "EM63fj")])}, Info({}, {}, {}))
    assert list(f.stations) == ["AB4EJ-RX888"]
    assert f.stations["AB4EJ-RX888"].role == "station" and f.receivers["AB4EJ-RX888"].radio_host is None


def test_empty_radiod_is_the_reporting_station():
    m = [st("N0CALL-T1", "EM38ww", "N0CALL-T1")]
    f = assemble(m, {"N0CALL-T1": host("N0CALL-T1", "N0CALL-T1", [rx("N0CALL-T1", "", "EM38ww")])},
                 Info({}, {}, {}))
    assert list(f.stations) == ["N0CALL-T1"] and f.stations["N0CALL-T1"].role == "station"


def test_one_box_station_with_odd_status_name_stays_station():
    m = [st("AC0G-B4", "EM38ww", "AC0G/B4")]
    f = assemble(m, {"AC0G-B4": host("AC0G-B4", "AC0G/B4",
                                     [rx("AC0G/B4", "b4-100-rx888mk2-status.local", "EM38ww")])}, Info({}, {}, {}))
    assert list(f.stations) == ["AC0G-B4"] and f.stations["AC0G-B4"].role == "station"
    assert f.receivers["AC0G-B4"].radio_host is None


def test_mapped_name_merges_with_reporting_key_ignoring_case():
    # sigma reports in lowercase; a mapping that spells it SIGMA is that station.
    m = [st("N8UR-A", "FN42ab", "N8UR/A")]
    hosts = {"sigma": host("sigma", "N8UR/SIGMA", [rx("N8UR/A", "sig-a-status.local", "FN42ab")]),
             "N8UR-T": host("N8UR-T", "N8UR/T", [rx("N8UR/A", "sig-a-status.local", "FN42ab")])}
    f = assemble(m, hosts, Info({}, {}, {"sig-a-status.local": "SIGMA"}))
    assert "SIGMA" not in f.stations
    assert f.receivers["N8UR-A"].station == "N8UR-T" and f.receivers["N8UR-A"].radio_host == "sigma"
    assert f.stations["sigma"].role == "radio host" and f.stations["sigma"].report is not None
    # A matched stem merges the same way.
    f = assemble(m, {k: host(k, v.reporter_id, [rx("N8UR/A", "Sigma-status.local", "FN42ab")])
                     for k, v in hosts.items()}, Info({}, {}, {}))
    assert f.receivers["N8UR-A"].radio_host == "sigma" and "Sigma" not in f.stations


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


def test_unmapped_odd_radiod_names_stay_with_their_station():
    hosts = {"AC0G-ND": host("AC0G-ND", "AC0G/ND", [rx("AC0G/ND", "nd-rx888.local", "EN16ov")]),
             "W2NAF": host("W2NAF", "W2NAF", [rx("W2NAF", "10.0.0.5", "FN21ei")])}
    f = assemble(MAP, hosts, Info({}, {}, {}))
    assert f.receivers["AC0G-ND"].radio_host is None and f.receivers["W2NAF"].radio_host is None
    assert set(f.stations) == {"AC0G-ND", "W2NAF"} | {s.name for s in MAP} - {"AC0G-ND", "W2NAF"}
    # A -status.local stem that is another reporting station's key names it, in any case.
    f = assemble(MAP, {"X": host("X", "X1", [rx("W2NAF", "W2NAF-Status.LOCAL")]),
                       "W2NAF": host("W2NAF", "W2NAF", [])}, Info({}, {}, {}))
    assert f.receivers["W2NAF"].radio_host == "W2NAF" and f.receivers["W2NAF"].station == "X"


def test_callsign_case_and_underscore():
    assert [callsign_of(r) for r in ("w7wkr", "W7WKR-K1", "KA9Q_2", "ac0g/b1a")] == \
        ["W7WKR", "W7WKR", "KA9Q", "AC0G"]


def test_callsign_case_never_splits_a_site():
    m = [st("W7WKR-2", "CN98pi", "W7WKR-2"), st("W7WKR-K1", "", "w7wkr")]
    f = assemble(m, {}, Info({}, {}, {}))
    assert list(f.sites) == [("W7WKR", "CN98")]
    assert f.sites[("W7WKR", "CN98")] == ["W7WKR-2", "W7WKR-K1"]


def test_gridless_station_joins_its_callsigns_only_site():
    hosts = {"W7WKR-2": host("W7WKR-2", "W7WKR-2", [rx("W7WKR-2", "", "CN98pi")]),
             "W7WKR-1": host("W7WKR-1", "W7WKR-1", [])}
    f = assemble([st("W7WKR-2", "CN98pi", "W7WKR-2")], hosts, Info({}, {}, {}))
    assert f.stations["W7WKR-2"].site == ("W7WKR", "CN98")
    assert f.stations["W7WKR-1"].site == ("W7WKR", "CN98")


def test_placeholder_callsign_reports_stay_off_the_board():
    hosts = dict(HOSTS, **{"N0CALL-T1": host("N0CALL-T1", "N0CALL", [rx("N0CALL", "", "EM38ww")])})
    f = assemble(MAP, hosts, INFO_B1)
    assert "N0CALL-T1" not in f.stations
    assert not any(s[0] == "N0CALL" for s in f.sites)


def test_gridless_station_stays_blank_with_no_or_two_sites():
    hosts = {"X1A": host("X1A", "X1/A", [rx("X1/A", "", "EM38ww")]),
             "X1B": host("X1B", "X1/B", [rx("X1/B", "", "FN20xx")]),
             "X1C": host("X1C", "X1/C", [])}
    f = assemble([], hosts, Info({}, {}, {}))
    assert f.stations["X1C"].site == ("X1", "")


def test_hand_kept_site_name_governs():
    m = [st("KPH1", "CM88mc", "KPH1"), Station("KPH2", "CM88mc", {"wspr_spots": ("KA9Q_2",), "ft8": ("KPH2",)})]
    f = assemble(m, {}, Info({}, {}, {}, {"KPH1": "KPH", "KPH2": "KPH"}))
    assert list(f.sites) == [("KPH", "CM88")]
    assert f.sites[("KPH", "CM88")] == ["KPH1", "KPH2"]


# Schema 2 (2026-12-08): a station reports for itself, with its role and site.

def host_v2(station, role, receivers=(), site_name="", rx_grid="", ingested=T):
    return HostReport(station, station, tuple(receivers), "v3.96", "blessed", 0, 0,
                      ingested, ingested, own_report=True, role=role, site_name=site_name,
                      rx_grid=rx_grid)


def test_b1_reports_for_itself_and_is_seen_through_nobody():
    hosts = dict(HOSTS, **{"AC0G-B1": host_v2("AC0G-B1", "radiod-only", site_name="AC0G",
                                               rx_grid="EM38ww")})
    f = assemble(MAP, hosts, INFO_B1)
    b1 = f.stations["AC0G-B1"]
    assert b1.role == "radio host" and b1.report is hosts["AC0G-B1"] and b1.seen_through is None
    assert b1.site == ("AC0G", "EM38")
    assert f.receivers["AC0G-B1A"].station == "AC0G-B2"
    assert f.stations["AC0G-B2"].role == "transporter"


def test_radiod_only_role_comes_from_the_report_without_a_mapping():
    # No hand-kept radiod mapping: B1's own report still makes it a radio host,
    # on its own row, gridded from its rx_grid.
    hosts = dict(HOSTS, **{"AC0G-B1": host_v2("AC0G-B1", "radiod-only", site_name="AC0G",
                                               rx_grid="EM38ww")})
    f = assemble(MAP, hosts, Info({}, {}, {}))
    b1 = f.stations["AC0G-B1"]
    assert b1.role == "radio host" and b1.seen_through is None and b1.receivers == []
    assert b1.site == ("AC0G", "EM38") and "AC0G-B1" in f.sites[("AC0G", "EM38")]


def test_radiod_only_report_listing_a_receiver_names_its_radio_host():
    later = datetime(2026, 12, 3, 13, 0)
    hosts = dict(HOSTS, **{"AC0G-B1": host_v2(
        "AC0G-B1", "radiod-only", [rx("AC0G/B1A", "ac0g-b1-a-status.local", "EM38ww")],
        site_name="AC0G", ingested=later)})
    f = assemble(MAP, hosts, Info({}, {}, {}))
    # a radio host serves no clients: the transporter keeps the receiver even
    # though the radio host's report is newer, and the radio host is named
    assert f.receivers["AC0G-B1A"].station == "AC0G-B2"
    assert f.receivers["AC0G-B1A"].radio_host == "AC0G-B1"
    assert f.stations["AC0G-B1"].role == "radio host"


def test_site_name_from_the_report_wins():
    hosts = {"W6XYZ-1": host_v2("W6XYZ-1", "full", [rx("W2NAF", "", "FN21ei")], site_name="KPH")}
    f = assemble(MAP, hosts, Info({}, {}, {}, {"W6XYZ-1": "HANDKEPT"}))
    assert f.stations["W6XYZ-1"].site == ("KPH", "FN21")
    # an empty site_name falls back to the old inference (hand-kept, then callsign)
    hosts = {"W6XYZ-1": host_v2("W6XYZ-1", "full", [rx("W2NAF", "", "FN21ei")])}
    assert assemble(MAP, hosts, Info({}, {}, {}, {"W6XYZ-1": "HANDKEPT"})).stations["W6XYZ-1"].site \
        == ("HANDKEPT", "FN21")
    assert assemble(MAP, hosts, Info({}, {}, {})).stations["W6XYZ-1"].site == ("W6XYZ", "FN21")


def test_full_role_with_no_receivers_is_a_station():
    f = assemble(MAP, dict(HOSTS, **{"AC0G-B9": host_v2("AC0G-B9", "full")}), INFO_B1)
    assert f.stations["AC0G-B9"].role == "station"


def test_hand_kept_names_survive_the_move_to_an_upper_case_designator():
    # Info was keyed by the lowercase hostname ("sigma"); the report now keys "SIGMA".
    info = Info({}, {"sigma": "Sigma bench"}, {}, {"sigma": "N8UR"})
    rep = host_v2("SIGMA", "full", [rx("W2NAF", "", "FN21ei")])
    f = assemble(MAP, {"SIGMA": rep}, info)
    assert f.stations["SIGMA"].display_name == "Sigma bench" and f.stations["SIGMA"].site[0] == "N8UR"
    # an info row keyed by the report's hostname still applies when the key differs
    rep = HostReport("AC0G-S1", "AC0G-S1", (rx("W2NAF", "", "FN21ei"),), "v3.96", "blessed", 0, 0,
                     T, T, own_report=True, role="full", hostname="sigma")
    f = assemble(MAP, {"AC0G-S1": rep}, info)
    assert f.stations["AC0G-S1"].display_name == "Sigma bench" and f.stations["AC0G-S1"].site[0] == "N8UR"
