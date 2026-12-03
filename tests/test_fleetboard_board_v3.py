"""Tests for fleetboard.board_v3: the public site, station, receiver and alarm
rows.  Fixtures follow the real 2026-12-03 rows, grid squares only."""
from __future__ import annotations

import json
import re
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fleetboard.alarms import Alarm  # noqa: E402
from fleetboard.board import _unix  # noqa: E402
from fleetboard.board_v3 import SCHEMAS_V3, build_v3  # noqa: E402
from fleetboard.hierarchy import assemble  # noqa: E402
from fleetboard.info import Info  # noqa: E402
from fleetboard.sources import HostReport, ReceiverRef  # noqa: E402
from fleetboard.stations import Station  # noqa: E402

NOW = datetime(2026, 12, 3, 12, 0)
BUILT = 1796299200.0
T0 = NOW - timedelta(hours=2)


def rx(reporter_id, radiod_id="", grid6=""):
    return ReceiverRef(reporter_id, grid6, radiod_id)


def host(station, reporter_id, receivers, release="v3.95.7", ingested=NOW - timedelta(hours=1)):
    return HostReport(station, reporter_id, tuple(receivers), release, "blessed", 1, 2, ingested, ingested)


def st(name, grid6, *reporters):
    return Station(name, grid6, {"wspr_spots": tuple(reporters)})


MAP = [
    st("AC0G-B1A", "EM38ww", "AC0G/B1A"),
    st("AC0G-B1B", "EM38ww", "AC0G/B1B"),
    st("AC0G-ND", "EN16ov", "AC0G/ND"),
    st("W3USR-02", "FN20xx", "W3USR-02"),
]

HOSTS = {
    "AC0G-B2": host("AC0G-B2", "AC0G/B2", [
        rx("AC0G/B1A", "ac0g-b1-a-status.local", "EM38ww"),
        rx("AC0G/B1B", "ac0g-b1-b-status.local", "EM38ww")]),
    "AC0G-ND": host("AC0G-ND", "AC0G/ND", [rx("AC0G/ND", "AC0G-ND-status.local", "EN16ov")]),
}

INFO = Info({("AC0G", "EM38"): "Michael Hauan"}, {"AC0G-B2": "B2 transport"},
            {"ac0g-b1-a-status.local": "AC0G-B1", "ac0g-b1-b-status.local": "AC0G-B1"})

FLEET = assemble(MAP, HOSTS, INFO)
FLEET_OLD_ND = assemble(MAP, dict(HOSTS, **{"AC0G-ND": host(
    "AC0G-ND", "AC0G/ND", [rx("AC0G/ND", "AC0G-ND-status.local", "EN16ov")],
    ingested=NOW - timedelta(hours=49))}), INFO)


def brow(name, verdict="ok"):
    return {"station": name, "grid6": "EM38ww", "verdict": verdict,
            "sources": json.dumps({"wspr": {"expected": True, "last_arrival_utc": None, "state": "ok"}}),
            "spots_vs_usual": "{}", "drift": "", "version": "", "n_open": 0, "n_acked": 0,
            "rank": 0, "built_at_utc": BUILT}


BOARD_ROWS = [brow("AC0G-B1A"), brow("AC0G-B1B"), brow("AC0G-ND"), brow("W3USR-02", "grey")]
BOARD_ROWS_B1A_OFF = [brow("AC0G-B1A", "off")] + BOARD_ROWS[1:]


def alarm(station, check, subject, state="open", numbers="{}"):
    return Alarm(station, check, subject, T0, NOW, state, 0, numbers, NOW)


LIVE_ALL_KINDS = [
    alarm("AC0G-B1A", "client_quiet", "ft8"),
    alarm("AC0G-B1B", "off_air", "", state="acknowledged"),
    alarm("AC0G-ND", "drift_fault", "AC0G-ND unit:/etc/secret.local",
          numbers=json.dumps({"key": "unit:/etc/secret.local", "detail": "host_key 10.1.2.3",
                              "fix": "ssh root@10.1.2.3"})),
    alarm("AC0G-ND", "test_restore", "AC0G-ND path:/srv/x",
          numbers=json.dumps({"key": "path:/srv/x", "severity": "reminder",
                              "text": "restore with: ssh hamsci@192.168.1.9"})),
    alarm("wd30", "ingest_stalled", "", numbers=json.dumps({"n_silent": 3})),
]


def row(rows, **kw):
    hits = [r for r in rows if all(r[k] == v for k, v in kw.items())]
    assert len(hits) == 1, (kw, rows)
    return hits[0]


def test_station_row_from_report_and_unreported_columns_null():
    t = build_v3(FLEET, BOARD_ROWS, [], NOW, BUILT, "v3.95.6")
    b2 = row(t["fleet_station"], station="AC0G-B2")
    assert b2["feed"] == "drift" and b2["release"] == "v3.95.7" and b2["role"] == "transporter"
    assert all(b2[c] is None for c in ("capacity", "devices", "clients", "archive"))
    b1 = row(t["fleet_station"], station="AC0G-B1")
    assert b1["feed"] is None and b1["seen_through"] == "AC0G-B2" and b1["version_state"] == "unreported"
    assert b1["worst"] == "grey"


def test_alarm_levels():
    live = [alarm("AC0G-B1A", "client_quiet", "ft8"), alarm("AC0G-ND", "drift_fault", "AC0G-ND x:y"),
            alarm("wd30", "ingest_stalled", "")]
    a = build_v3(FLEET, BOARD_ROWS, live, NOW, BUILT, None)["fleet_alarm_v3"]
    assert row(a, check="client_quiet")["level"] == "receiver" and row(a, check="client_quiet")["station"] == "AC0G-B2"
    assert row(a, check="drift_fault")["level"] == "station" and row(a, check="drift_fault")["receiver"] is None
    assert row(a, check="ingest_stalled")["level"] == "fleet"


def test_off_air_lifts_to_station_only_when_all_receivers_off():
    one = build_v3(FLEET, BOARD_ROWS, [alarm("AC0G-B1A", "off_air", "")], NOW, BUILT, None)["fleet_alarm_v3"]
    assert one[0]["level"] == "receiver"
    both = build_v3(FLEET, BOARD_ROWS, [alarm("AC0G-B1A", "off_air", ""), alarm("AC0G-B1B", "off_air", "")],
                    NOW, BUILT, None)["fleet_alarm_v3"]
    assert {r["level"] for r in both} == {"station"}


def test_stale_report():
    t = build_v3(FLEET_OLD_ND, BOARD_ROWS, [], NOW, BUILT, None)
    assert row(t["fleet_station"], station="AC0G-ND")["stale"] == 1


def test_site_worst_and_operator():
    t = build_v3(FLEET, BOARD_ROWS_B1A_OFF, [], NOW, BUILT, None)
    s = row(t["fleet_site"], callsign="AC0G", grid4="EM38")
    assert s["worst"] == "off" and s["rank"] == 0 and s["operator_name"] == "Michael Hauan"


ODD_HOSTS = dict(HOSTS, **{
    "foo.example.com": host("foo.example.com", "W3USR-02", [rx("W3USR-02", "ND-RX888.Local", "FN20xx")]),
    "AC0G-ND": host("AC0G-ND", "AC0G/ND", [rx("AC0G/ND", "10.0.0.5", "EN16ov")])})
FLEET_ODD = assemble(MAP, ODD_HOSTS, INFO)
NAME_COLS = ("station", "seen_through", "radio_host", "receiver")


def test_nothing_private_leaks():
    for fleet in (FLEET, FLEET_ODD):
        t = build_v3(fleet, BOARD_ROWS, LIVE_ALL_KINDS + [alarm("foo.example.com", "client_quiet", "wspr")],
                     NOW, BUILT, "v3.95.6")
        text = json.dumps(t)
        assert not re.search(r"\.local", text, re.IGNORECASE) and "host_key" not in text
        assert not re.search(r"\b\d{1,3}(\.\d{1,3}){3}\b", text)
        for n in t:
            for r in t[n]:
                for c in NAME_COLS:
                    assert r.get(c) is None or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9/_-]*", r[c]), (n, c, r[c])
    t = build_v3(FLEET, BOARD_ROWS, LIVE_ALL_KINDS, NOW, BUILT, "v3.95.6")
    for r in t["fleet_receiver"]:
        assert len(r["grid6"]) <= 6
    assert set(t) == set(SCHEMAS_V3) and all(set(r) == {c for c, _ in SCHEMAS_V3[n]} for n in t for r in t[n])


# Beyond the brief's six: the clarified edge cases.

def test_alarm_on_unknown_map_name_stays_visible_as_receiver():
    a = build_v3(FLEET, BOARD_ROWS, [alarm("GONE-1", "client_quiet", "wspr")], NOW, BUILT, None)
    r = a["fleet_alarm_v3"][0]
    assert (r["level"], r["station"], r["receiver"]) == ("receiver", "GONE-1", "GONE-1")


def test_station_level_alarm_warns_and_counts():
    live = [alarm("AC0G-ND", "drift_fault", "AC0G-ND x:y"),
            alarm("AC0G-B1A", "client_quiet", "ft8", state="acknowledged")]
    t = build_v3(FLEET, BOARD_ROWS, live, NOW, BUILT, None)
    nd = row(t["fleet_station"], station="AC0G-ND")
    assert nd["worst"] == "warn" and nd["n_open"] == 1 and nd["rank"] == 0
    b2 = row(t["fleet_station"], station="AC0G-B2")
    assert b2["n_acked"] == 1 and b2["n_open"] == 0 and b2["worst"] == "ok"
    b1a = row(t["fleet_receiver"], receiver="AC0G-B1A")
    assert b1a["n_acked"] == 1 and b1a["radio_host"] == "AC0G-B1" and b1a["station"] == "AC0G-B2"
    # Acknowledged-only ranks with the healthy: after the open-alarm station.
    assert b2["rank"] > nd["rank"]


def test_reporting_station_with_no_receivers():
    fleet = assemble(MAP, dict(HOSTS, X=host("X", "X1", [])), INFO)
    t = build_v3(fleet, BOARD_ROWS, [], NOW, BUILT, None)
    x = row(t["fleet_station"], station="X")
    assert x["worst"] == "ok" and x["version_state"] == "unjudged" and x["stale"] == 0
    assert isinstance(x["last_report_utc"], float)


def test_ranks_and_built_at_everywhere():
    t = build_v3(FLEET, BOARD_ROWS_B1A_OFF, [alarm("AC0G-ND", "client_quiet", "wspr")], NOW, BUILT, None)
    rec = sorted(t["fleet_receiver"], key=lambda r: r["rank"])
    assert [r["receiver"] for r in rec] == ["AC0G-B1A", "AC0G-ND", "AC0G-B1B", "W3USR-02"]
    sta = sorted(t["fleet_station"], key=lambda r: r["rank"])
    assert sta[0]["station"] == "AC0G-B2" and sta[-1]["station"] in ("AC0G-B1", "W3USR-02")
    assert row(t["fleet_station"], station="AC0G-B1")["rank"] >= len(sta) - 2
    assert all(r["built_at_utc"] == BUILT for n in t for r in t[n])


def test_hostname_station_key_publishes_hashed():
    import hashlib
    t = build_v3(FLEET_ODD, BOARD_ROWS, [], NOW, BUILT, None)
    h = "HOST-" + hashlib.sha256(b"foo.example.com").hexdigest()[:8]
    assert row(t["fleet_station"], station=h)["feed"] == "drift"
    assert row(t["fleet_receiver"], receiver="W3USR-02")["station"] == h
    assert all(r["radio_host"] is None or r["radio_host"].startswith(("RADIO-", "AC0G-"))
               for r in t["fleet_receiver"])


def test_lifted_off_air_is_one_row():
    early = T0 - timedelta(hours=5)
    live = [alarm("AC0G-B1A", "off_air", "", state="acknowledged",
                  numbers=json.dumps({"n": 2})),
            Alarm("AC0G-B1B", "off_air", "", early, NOW - timedelta(hours=1), "acknowledged", 0,
                  json.dumps({"n": 1}), NOW)]
    a = build_v3(FLEET, BOARD_ROWS, live, NOW, BUILT, None)["fleet_alarm_v3"]
    assert len(a) == 1
    r = a[0]
    assert (r["level"], r["station"], r["receiver"], r["subject"]) == ("station", "AC0G-B2", None, "")
    assert r["first_seen_utc"] == _unix(early) and r["last_seen_utc"] == _unix(NOW)
    assert r["state"] == "acknowledged"
    assert json.loads(r["numbers"]) == {"n": 1}
    live[0].state = "open"
    assert build_v3(FLEET, BOARD_ROWS, live, NOW, BUILT, None)["fleet_alarm_v3"][0]["state"] == "open"
