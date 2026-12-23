"""Tests for fleetboard.board_v3: the public site, station, receiver and alarm
rows.  Fixtures follow the real 2026-12-03 rows, grid squares only."""
from __future__ import annotations

import hashlib
import hmac
import json
import re
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fleetboard.alarms import Alarm  # noqa: E402
from fleetboard.board import _unix  # noqa: E402
from fleetboard.board_v3 import SCHEMAS_V3, build_v3 as _build_v3  # noqa: E402
from fleetboard.hierarchy import assemble  # noqa: E402
from fleetboard.info import Info  # noqa: E402
from fleetboard.sources import HostReport, ReceiverRef, StatusRow  # noqa: E402
from fleetboard.stations import Station  # noqa: E402

NOW = datetime(2026, 12, 3, 12, 0)
KEY = b"test-alias-key"


def build_v3(*a, **k):
    return _build_v3(*a, alias_key=KEY, **k)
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
    # a schema-1 report names no instruments, clients or versions of its own
    assert all(b2[c] is None for c in ("capacity", "devices", "clients", "archive", "lagging"))
    b1 = row(t["fleet_station"], station="AC0G-B1")
    assert b1["feed"] is None and b1["seen_through"] == "AC0G-B2" and b1["version_state"] == "unreported"
    # B1 reports nothing itself, but its radios B1A and B1B are seen on the air.
    assert b1["worst"] == "ok"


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


def test_site_worst_and_no_operator():
    # The board is public: an operator's name never leaves wd30 on it (Michael 12-08: names go on the RAC board).
    t = build_v3(FLEET, BOARD_ROWS_B1A_OFF, [], NOW, BUILT, None)
    s = row(t["fleet_site"], callsign="AC0G", grid4="EM38")
    assert s["worst"] == "off" and s["rank"] == 0 and "operator_name" not in s
    assert "operator_name" not in dict(SCHEMAS_V3["fleet_site"])


ODD_HOSTS = dict(HOSTS, **{
    "foo.example.com": host("foo.example.com", "W3USR-02", [rx("W3USR-02", "ND-RX888.Local", "FN20xx")]),
    "AC0G-ND": host("AC0G-ND", "AC0G/ND", [rx("AC0G/ND", "10.0.0.5", "EN16ov")])})
FLEET_ODD = assemble(MAP, ODD_HOSTS, INFO)
NAME_COLS = ("station", "seen_through", "radio_host", "receiver")


ODD_REPORTS = dict(ODD_HOSTS, **{
    "X1": host("X1", "10.0.0.5", []),
    "X2": host("X2", "host.example.com", [rx("ZZ/1", "", "zz99xx")], release="v3.95.7; rm -rf"),
    "X3": HostReport("X3", "AC0G/X3", (), "v3.96", "weird", 1, 0, NOW, NOW,
                     faults=({"kind": "stray", "subject": "/home/op/secret.example.com",
                              "fix": "rm -rf /home/op; smd align --apply", "detail": "10.0.0.9"},)),
    "X4": host("X4", "AC0G/X4", [rx("NG/1", "", "10.0.0.5")])})
FLEET_ODDER = assemble(MAP + [st("ZZ-1", "zz99xx", "ZZ/1"), st("NG-1", "", "NG/1")], ODD_REPORTS, INFO)

_PLAIN = r"[A-Za-z0-9][A-Za-z0-9/_-]*"
_NONE = (None,)
RULES = {
    "station": _PLAIN, "seen_through": _PLAIN, "radio_host": _PLAIN, "receiver": _PLAIN,
    "callsign": _PLAIN, "grid4": r"([A-R]{2}[0-9]{2})?", "grid6": r"(?i:[A-R]{2}[0-9]{2}([a-x]{2})?)?",
    "release": r"v\d+(\.\d+){1,3}", "baseline": r"blessed|candidate|none",
    "role": r"station|transporter|radio host", "feed": r"drift",
    "version_state": r"current|behind|ahead|candidate|unknown|unjudged|unreported",
    "worst": r"off|warn|ok|grey", "verdict": r"off|warn|ok|grey", "attached": _PLAIN, "kind": r"receiver|reporter",
    "level": r"fleet|station|receiver", "state": r"open|acknowledged", "check": r"[a-z_]+",
    "capacity": None, "archive": None,
    "status_verdict": r"[A-Z_]{0,16}", "status_reason": r"[A-Za-z0-9 ,:;()_+-]{0,120}",
}
JSON_COLS = ("numbers", "sources", "spots_vs_usual", "actions")
# The station's own report, published in public shape only (NULL for a schema-1 report).
_DEVICE_TYPES = ("rx888", "gpsdo", "magnetometer", "ts1", "kiwisdr")
_DEVICE_STATES = ("ok", "absent", "fault", "unknown", "bootloader", "unlocked")
_MODEL = r"([A-Za-z0-9][A-Za-z0-9 _+/-]{0,31})?"
_COMPONENT = r"[A-Za-z0-9][A-Za-z0-9_-]{0,39}"


def _check_devices(v):
    for d in json.loads(v):
        assert set(d) == {"type", "model", "state"}, d
        assert d["type"] in _DEVICE_TYPES and d["state"] in _DEVICE_STATES, d
        assert re.fullmatch(_MODEL, d["model"]), d


def _check_clients(v):
    for k, state in json.loads(v).items():
        assert re.fullmatch(_COMPONENT, k) and state in ("active", "inactive", "failed"), (k, state)


def _check_lagging(v):
    assert all(re.fullmatch(_COMPONENT, c) for c in json.loads(v))


OWN_REPORT_COLS = {"devices": _check_devices, "clients": _check_clients, "lagging": _check_lagging}
FREE_TEXT = ("display_name", "subject")  # ops-kept or passed through _public_alarm


def _check_columns(t):
    for n, rows in t.items():
        types = dict(SCHEMAS_V3[n])
        for r in rows:
            for c, v in r.items():
                if types[c] not in ("String", "Nullable(String)"):
                    continue
                if c in OWN_REPORT_COLS:
                    if v is not None:
                        OWN_REPORT_COLS[c](v)
                elif c in JSON_COLS:
                    json.loads(v)
                elif c in FREE_TEXT:
                    assert v is None or isinstance(v, str)
                else:
                    assert c in RULES, (n, c)
                    rule = RULES[c]
                    assert v is None if rule is None else (v is None or re.fullmatch(rule, v)), (n, c, v)


def test_nothing_private_leaks():
    for fleet in (FLEET, FLEET_ODD, FLEET_ODDER):
        t = build_v3(fleet, BOARD_ROWS, LIVE_ALL_KINDS + [alarm("foo.example.com", "client_quiet", "wspr")],
                     NOW, BUILT, "v3.95.6")
        text = json.dumps(t)
        assert not re.search(r"\.local", text, re.IGNORECASE) and "host_key" not in text
        assert not re.search(r"\b\d{1,3}(\.\d{1,3}){3}\b", text)
        assert "example.com" not in text and "rm -rf" not in text and "weird" not in text
        _check_columns(t)
    t = build_v3(FLEET, BOARD_ROWS, LIVE_ALL_KINDS, NOW, BUILT, "v3.95.6")
    for r in t["fleet_receiver"]:
        assert len(r["grid6"]) <= 6
    assert set(t) == set(SCHEMAS_V3) and all(set(r) == {c for c, _ in SCHEMAS_V3[n]} for n in t for r in t[n])


def _hashed(name):
    return "HOST-" + hmac.new(KEY, name.encode(), hashlib.sha256).hexdigest()[:8]


def test_station_supplied_strings_are_shape_checked():
    t = build_v3(FLEET_ODDER, BOARD_ROWS, [], NOW, BUILT, "v3.95.6")
    for rid, key in (("10.0.0.5", "X1"), ("host.example.com", "X2")):
        s = row(t["fleet_station"], station=key)
        assert s["callsign"] == _hashed(rid.upper())   # callsigns publish upper-cased
        assert row(t["fleet_site"], callsign=_hashed(rid.upper()))["grid4"] == s["grid4"]
    assert row(t["fleet_station"], station="X2")["release"] is None
    assert row(t["fleet_station"], station="X2")["grid4"] == ""
    assert row(t["fleet_station"], station="X3")["baseline"] is None
    assert row(t["fleet_station"], station="X3")["release"] == "v3.96"
    assert "Michael Hauan" not in repr(t)
    # A map station with no grid takes the report's; a non-grid one publishes "" and picks no site.
    assert row(t["fleet_receiver"], receiver="NG-1")["grid6"] == ""
    assert row(t["fleet_station"], station="X4")["grid4"] == ""
    assert row(t["fleet_receiver"], receiver="AC0G-B1A")["grid6"] == "EM38ww"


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
    t = build_v3(FLEET_ODD, BOARD_ROWS, [], NOW, BUILT, None)
    h = _hashed("foo.example.com")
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


def test_alias_needed_with_empty_key_raises():
    import pytest
    with pytest.raises(ValueError):
        _build_v3(FLEET_ODD, BOARD_ROWS, [], NOW, BUILT, None)
    # No alias needed: an empty key is fine.
    assert _build_v3(FLEET, BOARD_ROWS, [], NOW, BUILT, None)["fleet_station"]


# The "Needs attention" column: one line per action (fleetboard.actions).

FLEET_KFS = assemble([st("KFS-MAIN-A", "CM87", "KFS/MAIN")], {"KFS-MAIN": HostReport(
    "KFS-MAIN", "KFS/MAIN", (rx("KFS/MAIN", "", "CM87ux"),), "v3.95.6", "blessed", 1, 17, NOW, NOW,
    faults=({"kind": "build", "subject": "station-web", "fix": "smd align --apply", "detail": "x"},),
    counts={"host": {"drift": 1}, "source": {"drift": 15}, "stray": {"drift": 1}})}, INFO)


def test_station_row_carries_its_actions_and_local_count():
    s = row(build_v3(FLEET_KFS, [brow("KFS-MAIN-A")], [], NOW, BUILT, "v3.96")["fleet_station"],
            station="KFS-MAIN")
    assert json.loads(s["actions"]) == [
        {"fix": "smd align --apply", "what": ["catch up v3.95.6 to v3.96", "build station-web"],
         "more": 0, "fault": True},
        {"fix": "pm-align --apply", "what": ["Proxmox host differs from its VM"], "more": 0, "fault": False}]
    assert s["n_local"] == 1


def test_unreported_station_has_no_actions():
    b1 = row(build_v3(FLEET, BOARD_ROWS, [], NOW, BUILT, "v3.95.6")["fleet_station"], station="AC0G-B1")
    assert json.loads(b1["actions"]) == [] and b1["n_local"] is None


# Site > station > instruments and clients (Michael, 2026-12-07).  A receiver row
# says where its instrument sits and whether any report names it as one.

def test_a_receiver_on_a_radio_host_is_attached_there_and_its_clients_run_elsewhere():
    b1a = row(build_v3(FLEET, BOARD_ROWS, [], NOW, BUILT, None)["fleet_receiver"], receiver="AC0G-B1A")
    assert b1a["kind"] == "receiver" and b1a["attached"] == "AC0G-B1" and b1a["station"] == "AC0G-B2"


def test_a_station_own_receiver_is_attached_to_it():
    nd = row(build_v3(FLEET, BOARD_ROWS, [], NOW, BUILT, None)["fleet_receiver"], receiver="AC0G-ND")
    assert nd["kind"] == "receiver" and nd["attached"] == "AC0G-ND"


def test_data_no_report_names_as_an_instrument_is_a_reporter_with_no_attachment():
    w = row(build_v3(FLEET, BOARD_ROWS, [], NOW, BUILT, None)["fleet_receiver"], receiver="W3USR-02")
    assert w["kind"] == "reporter" and w["attached"] is None and w["station"] == "W3USR-02"


def test_a_radio_host_takes_the_worst_of_its_attached_instruments():
    t = build_v3(FLEET, BOARD_ROWS_B1A_OFF, [], NOW, BUILT, None)
    assert row(t["fleet_station"], station="AC0G-B1")["worst"] == "off"
    assert row(t["fleet_station"], station="AC0G-B2")["worst"] == "off"   # its clients lost their data


def test_attached_is_published_in_public_shape():
    t = build_v3(FLEET_ODDER, BOARD_ROWS, [], NOW, BUILT, "v3.95.6")
    for r in t["fleet_receiver"]:
        assert r["attached"] is None or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9/_-]*", r["attached"])


# Schema 2 (2026-12-08): the station's own report.  Every private field holds an
# adversarial value; none of it may reach a public row.

B1_OWN = HostReport(
    "AC0G-B1", "AC0G-B1", (), "v3.96", "blessed", 0, 0, NOW - timedelta(hours=1),
    NOW - timedelta(hours=1), own_report=True, site_name="AC0G", role="radiod-only",
    rx_grid="EM38ww", hostname="b1-host.local",
    instruments=(
        {"type": "rx888", "model": "RX888 MkII", "state": "ok", "serial": "10.0.0.7",
         "detail": {"host": "b1-host.local", "ip": "192.168.1.5", "host_key": "abc"}},
        {"type": "gpsdo", "model": "LBE-1421", "state": "unlocked", "serial": "ac0g-b1.local",
         "detail": {"hostname": "b1"}},
        {"type": "magnetometer", "model": "host.example.com", "state": "ok", "serial": "S3"},
        {"type": "ts1", "model": "TS-1", "state": "rm -rf /", "serial": "S4"},
        {"type": "evil.local", "model": "x", "state": "ok"},
        {"type": "kiwisdr", "model": 7, "state": "absent", "serial": "172.16.0.1"},
        {"model": "no type", "state": "ok"},
    ),
    clients={"hf-timestd": "active", "wspr-recorder": "failed", "x.local": "active",
             "10.0.0.5": "active", "psk-recorder": "weird"},
    versions={"sigmond": {"sha": "abcdef012", "pin": "", "want": "abcdef012"},
              "hf-timestd": {"sha": "111111111", "pin": "", "want": "222222222"},
              "evil.example.com": {"sha": "1", "want": "2"},
              "ka9q-radio": {"sha": "333333333", "pin": "333333333", "want": ""},
              "bad": "not a dict"},
    actions=({"fix": "ssh root@10.0.0.9", "subjects": ["b1.local"], "count": 1},))
FLEET_B1 = assemble(MAP, dict(HOSTS, **{"AC0G-B1": B1_OWN}), INFO)


def test_own_report_publishes_public_instruments_clients_and_lagging():
    b1 = row(build_v3(FLEET_B1, BOARD_ROWS, [], NOW, BUILT, "v3.96")["fleet_station"],
             station="AC0G-B1")
    assert b1["role"] == "radio host" and b1["seen_through"] is None and b1["feed"] == "drift"
    assert json.loads(b1["devices"]) == [
        {"type": "rx888", "model": "RX888 MkII", "state": "ok"},
        {"type": "gpsdo", "model": "LBE-1421", "state": "unlocked"},
        {"type": "magnetometer", "model": "", "state": "ok"},
        {"type": "ts1", "model": "TS-1", "state": "unknown"},
        {"type": "kiwisdr", "model": "", "state": "absent"}]
    assert json.loads(b1["clients"]) == {"hf-timestd": "active", "wspr-recorder": "failed"}
    assert json.loads(b1["lagging"]) == ["hf-timestd"]


def test_own_report_with_nothing_lists_empty_not_null():
    rep = HostReport("AC0G-B9", "AC0G-B9", (), "v3.96", "blessed", 0, 0, NOW, NOW,
                     own_report=True, role="full")
    s = row(build_v3(assemble(MAP, dict(HOSTS, **{"AC0G-B9": rep}), INFO), BOARD_ROWS, [], NOW,
                     BUILT, "v3.96")["fleet_station"], station="AC0G-B9")
    assert (s["devices"], s["clients"], s["lagging"]) == ("[]", "{}", "[]")


def test_own_report_leaks_nothing_private():
    t = build_v3(FLEET_B1, BOARD_ROWS, LIVE_ALL_KINDS, NOW, BUILT, "v3.96")
    text = json.dumps(t)
    assert not re.search(r"\.local", text, re.IGNORECASE) and "host_key" not in text
    assert not re.search(r"\b\d{1,3}(\.\d{1,3}){3}\b", text)
    for bad in ("example.com", "rm -rf", "serial", "detail", "hostname", "b1-host",
                "10.0.0.7", "S3", "S4", "pin", "sha", "abcdef012", "ssh root"):
        assert bad not in text, bad
    _check_columns(t)


def test_lagging_compares_abbreviated_shas_by_prefix():
    """SIGMA 2026-12-08: the station sends 9-hex checkouts, its release record 7-hex wants;
    an exact compare listed all 26 components as lagging."""
    from fleetboard.board_v3 import _lagging

    class R:
        own_report = True
        versions = {"callhash": {"sha": "5e0d24361", "pin": "5e0d24361", "want": "5e0d243"},
                    "ka9q-radio": {"sha": "abcdef012", "want": "abcdef9"},
                    "hf-timestd": {"sha": "1234567", "want": "1234567890abcdef"},
                    "short": {"sha": "12ab", "want": "12abcdef"}}
    assert json.loads(_lagging(R())) == ["ka9q-radio", "short"]


def test_fleet_station_carries_status():
    status = {"AC0G-B2": StatusRow("INVALID", "doctor: 2 findings", NOW - timedelta(seconds=90))}
    t = build_v3(FLEET, BOARD_ROWS, [], NOW, BUILT, "v3.95.6", status=status)
    r = row(t["fleet_station"], station="AC0G-B2")
    assert (r["status_verdict"], r["status_reason"], r["status_age_s"]) == (
        "INVALID", "doctor: 2 findings", 90)
    cols = dict(SCHEMAS_V3["fleet_station"])
    assert cols["status_verdict"] == "String" and cols["status_reason"] == "String"
    assert cols["status_age_s"] == "Nullable(UInt32)"


def test_station_without_status_reads_empty_and_null_age():
    t = build_v3(FLEET, BOARD_ROWS, [], NOW, BUILT, "v3.95.6")
    r = row(t["fleet_station"], station="AC0G-ND")
    assert (r["status_verdict"], r["status_reason"], r["status_age_s"]) == ("", "", None)


def test_status_attaches_by_station_key_and_the_reason_is_shape_checked():
    # keyed as the fleet keys it, whatever the case; a reason that is not plain text stays out
    status = {"AC0G-ND": StatusRow("OK", "see /etc/secret on 10.1.2.3", NOW - timedelta(seconds=5)),
              "NOBODY": StatusRow("OK", "", NOW)}
    t = build_v3(FLEET, BOARD_ROWS, [], NOW, BUILT, "v3.95.6", status=status)
    nd = row(t["fleet_station"], station="AC0G-ND")
    assert (nd["status_verdict"], nd["status_reason"], nd["status_age_s"]) == ("OK", "", 5)
    assert "10.1.2.3" not in json.dumps(t)
