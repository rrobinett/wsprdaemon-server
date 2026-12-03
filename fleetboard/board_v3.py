"""The v3 public rows: site > station > receiver, and the alarms by level.

build_v3 reads the Fleet from hierarchy.assemble, today's fleet_board rows (one
per station-map name, which v3 calls a receiver) and the live alarms, and
returns rows for four tables.  Like board.build, it publishes names and grid
squares only: grid4 for a site, grid6 at most for a receiver.  A field no feed
has filled yet (capacity, devices, clients, archive) goes out as NULL, so the
page can say "not reported yet".

An alarm keeps today's key (map name, check, subject) and gains a level:
fleet (ingest_stalled), station (drift_fault, test_restore, and off_air when
every receiver of the station is off the air) or receiver (the rest).

worst runs off > warn > ok > grey.  Rank orders each table as board.build
orders the board: off, then open alarms (most first), then the healthy, then
grey, ties by name; an acknowledged-only row ranks with the healthy.
"""
from __future__ import annotations

from datetime import datetime

from .alarms import LIVE
from .board import _public_alarm, _unix
from .checks import DRIFT_STALE_S
from .release import version_state

SCHEMAS_V3 = {
    "fleet_site": [("callsign", "String"), ("grid4", "String"), ("operator_name", "Nullable(String)"),
                   ("n_stations", "UInt16"), ("worst", "String"), ("rank", "UInt16"), ("built_at_utc", "Float64")],
    "fleet_station": [("station", "String"), ("display_name", "Nullable(String)"), ("callsign", "String"),
                      ("grid4", "String"), ("role", "String"), ("feed", "Nullable(String)"),
                      ("seen_through", "Nullable(String)"), ("release", "Nullable(String)"),
                      ("baseline", "Nullable(String)"), ("version_state", "String"),
                      ("n_fault", "Nullable(UInt32)"), ("n_drift", "Nullable(UInt32)"),
                      ("last_report_utc", "Nullable(Float64)"), ("stale", "UInt8"),
                      ("capacity", "Nullable(String)"), ("devices", "Nullable(String)"),
                      ("clients", "Nullable(String)"), ("archive", "Nullable(String)"),
                      ("n_open", "UInt16"), ("n_acked", "UInt16"), ("worst", "String"),
                      ("rank", "UInt16"), ("built_at_utc", "Float64")],
    "fleet_receiver": [("receiver", "String"), ("station", "String"), ("radio_host", "Nullable(String)"),
                       ("grid6", "String"), ("verdict", "String"), ("sources", "String"),
                       ("spots_vs_usual", "String"), ("n_open", "UInt16"), ("n_acked", "UInt16"),
                       ("rank", "UInt16"), ("built_at_utc", "Float64")],
    "fleet_alarm_v3": [("level", "String"), ("station", "String"), ("receiver", "Nullable(String)"),
                       ("check", "String"), ("subject", "String"), ("first_seen_utc", "Float64"),
                       ("last_seen_utc", "Float64"), ("state", "String"), ("numbers", "String"),
                       ("built_at_utc", "Float64")],
}

_SEVERITY = {"off": 3, "warn": 2, "ok": 1, "grey": 0}
_STATION_CHECKS = ("drift_fault", "test_restore")
_FLEET_STATION = "wd30"


def _worst(verdicts, default: str = "grey") -> str:
    vs = [v for v in verdicts if v in _SEVERITY]
    return max(vs, key=_SEVERITY.__getitem__) if vs else default


def _rank(rows, name, grey=lambda r: r["worst"] == "grey", worst="worst") -> None:
    """board.build's order: off, open alarms (most first), healthy, grey."""
    def order(r):
        if grey(r):
            return (3, 0, name(r))
        if r["n_acked"] and not r["n_open"]:
            return (2, 0, name(r))
        if r[worst] == "off":
            return (0, 0, name(r))
        if r["n_open"]:
            return (1, -r["n_open"], name(r))
        return (2, 0, name(r))
    for i, r in enumerate(sorted(rows, key=order)):
        r["rank"] = i


def _levels(fleet, live):
    """(level, station, receiver) per live alarm, in `live` order."""
    off = {a.station for a in live if a.check == "off_air"}
    out = []
    for a in live:
        if a.check == "ingest_stalled":
            out.append(("fleet", _FLEET_STATION, None))
            continue
        rec = fleet.receivers.get(a.station)
        if rec is None:
            # Not a receiver of this fleet: keep it visible under its own name.
            out.append(("receiver", a.station, a.station))
            continue
        mine = fleet.stations[rec.station].receivers if rec.station in fleet.stations else [a.station]
        if a.check in _STATION_CHECKS or (a.check == "off_air" and all(n in off for n in mine)):
            out.append(("station", rec.station, None))
        else:
            out.append(("receiver", rec.station, a.station))
    return out


def build_v3(fleet, board_rows, live_alarms, now: datetime, built_at: float,
             latest_release: str | None) -> dict[str, list[dict]]:
    """fleet: hierarchy.assemble's Fleet.  board_rows: board.build's fleet_board
    rows.  live_alarms: the live Alarm objects.  now: the check time (naive UTC).
    latest_release: the newest blessed tag, None when unknown."""
    live = sorted((a for a in live_alarms if a.state in LIVE),
                  key=lambda a: (a.station, a.check, a.subject, a.first_seen))
    levels = _levels(fleet, live)
    board = {r["station"]: r for r in board_rows}

    arows = []
    st_open: dict[str, int] = {}
    st_acked: dict[str, int] = {}
    rx_open: dict[str, int] = {}
    rx_acked: dict[str, int] = {}
    st_warn: set[str] = set()
    for a, (level, station, receiver) in zip(live, levels):
        is_open = a.state == "open"
        if level != "fleet":
            count = st_open if is_open else st_acked
            count[station] = count.get(station, 0) + 1
        if level == "receiver":
            count = rx_open if is_open else rx_acked
            count[receiver] = count.get(receiver, 0) + 1
        if level == "station" and is_open:
            st_warn.add(station)
        subject, numbers = _public_alarm(a)
        arows.append({"level": level, "station": station, "receiver": receiver,
                      "check": a.check, "subject": subject,
                      "first_seen_utc": _unix(a.first_seen), "last_seen_utc": _unix(a.last_seen),
                      "state": a.state, "numbers": numbers, "built_at_utc": built_at})

    rrows = []
    for name, rec in fleet.receivers.items():
        b = board.get(name, {})
        rrows.append({"receiver": name, "station": rec.station, "radio_host": rec.radio_host,
                      "grid6": rec.grid6[:6], "verdict": b.get("verdict", "grey"),
                      "sources": b.get("sources", "{}"), "spots_vs_usual": b.get("spots_vs_usual", "{}"),
                      "n_open": rx_open.get(name, 0), "n_acked": rx_acked.get(name, 0),
                      "rank": 0, "built_at_utc": built_at})
    _rank(rrows, lambda r: r["receiver"], grey=lambda r: r["verdict"] == "grey", worst="verdict")
    verdict_of = {r["receiver"]: r["verdict"] for r in rrows}

    srows = []
    for key, node in fleet.stations.items():
        rep = node.report
        if node.receivers:
            worst = _worst(verdict_of[n] for n in node.receivers)
        else:
            worst = "grey" if rep is None else "ok"
        if key in st_warn and _SEVERITY[worst] < _SEVERITY["warn"]:
            worst = "warn"
        seen = None if rep is None else (rep.ingested or rep.time)
        srows.append({
            "station": key, "display_name": node.display_name,
            "callsign": node.site[0], "grid4": node.site[1], "role": node.role,
            "feed": None if rep is None else "drift",
            "seen_through": node.seen_through,
            "release": None if rep is None else rep.release,
            "baseline": None if rep is None else rep.baseline,
            "version_state": "unreported" if rep is None
            else version_state(rep.release, rep.baseline, latest_release),
            "n_fault": None if rep is None else rep.n_fault,
            "n_drift": None if rep is None else rep.n_drift,
            "last_report_utc": None if seen is None else _unix(seen),
            "stale": int(seen is not None and (now - seen).total_seconds() > DRIFT_STALE_S),
            "capacity": None, "devices": None, "clients": None, "archive": None,
            "n_open": st_open.get(key, 0), "n_acked": st_acked.get(key, 0),
            "worst": worst, "rank": 0, "built_at_utc": built_at,
        })
    unreported_host = {k for k, n in fleet.stations.items() if n.report is None and n.role == "radio host"}
    _rank(srows, lambda r: r["station"],
          grey=lambda r: r["worst"] == "grey" or r["station"] in unreported_host)
    by_station = {r["station"]: r for r in srows}

    xrows = []
    for (call, grid4), keys in fleet.sites.items():
        mine = [by_station[k] for k in keys]
        xrows.append({"callsign": call, "grid4": grid4,
                      "operator_name": fleet.operators.get((call, grid4)),
                      "n_stations": len(keys), "worst": _worst(r["worst"] for r in mine),
                      "n_open": sum(r["n_open"] for r in mine),
                      "n_acked": sum(r["n_acked"] for r in mine),
                      "rank": 0, "built_at_utc": built_at})
    _rank(xrows, lambda r: (r["callsign"], r["grid4"]))
    for r in xrows:
        del r["n_open"], r["n_acked"]

    return {"fleet_site": xrows, "fleet_station": srows,
            "fleet_receiver": rrows, "fleet_alarm_v3": arows}
