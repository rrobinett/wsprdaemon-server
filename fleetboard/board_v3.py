"""The v3 public rows: site > station > receiver, and the alarms by level.

build_v3 reads the Fleet from hierarchy.assemble, today's fleet_board rows (one
per station-map name, which v3 calls a receiver) and the live alarms, and
returns rows for four tables.  Like board.build, it publishes names and grid
squares only: grid4 for a site, grid6 at most for a receiver.  A field no feed
has filled yet (capacity, archive; devices, clients and lagging for a station
without a schema-2 report of its own) goes out as NULL, so the page can say
"not reported yet".  An instrument publishes type, model and state only.

An alarm keeps today's key (map name, check, subject) and gains a level:
fleet (ingest_stalled, and wsprnet_lag on wd30), station (drift_fault, test_restore, and off_air when
every receiver of the station is off the air) or receiver (the rest).

worst runs off > warn > ok > grey.  Rank orders each table as board.build
orders the board: off, then open alarms (most first), then the healthy, then
grey, ties by name; an acknowledged-only row ranks with the healthy.

Every station-supplied string gets a shape check before it goes out: names and
callsigns (_public_name), release tags, baselines and grid4.  A value of the
wrong shape is hashed (names) or published as NULL or "".
"""
from __future__ import annotations

import json
import re
from dataclasses import replace
from datetime import datetime

from .actions import actions as station_actions
from .alarms import LIVE
from .alias import alias
from .board import _public_alarm, _unix
from .checks import DRIFT_STALE_S, INGEST_STATION
from .release import version_state
from .sources import StatusRow, status_key

SCHEMAS_V3 = {
    "fleet_site": [("callsign", "String"), ("grid4", "String"),
                   ("n_stations", "UInt16"), ("worst", "String"), ("rank", "UInt16"), ("built_at_utc", "Float64")],
    "fleet_station": [("station", "String"), ("display_name", "Nullable(String)"), ("callsign", "String"),
                      ("grid4", "String"), ("role", "String"), ("feed", "Nullable(String)"),
                      ("seen_through", "Nullable(String)"), ("release", "Nullable(String)"),
                      ("baseline", "Nullable(String)"), ("version_state", "String"),
                      ("n_fault", "Nullable(UInt32)"), ("n_drift", "Nullable(UInt32)"),
                      ("actions", "String"), ("n_local", "Nullable(UInt32)"),
                      ("last_report_utc", "Nullable(Float64)"), ("stale", "UInt8"),
                      ("capacity", "Nullable(String)"), ("devices", "Nullable(String)"),
                      ("clients", "Nullable(String)"), ("archive", "Nullable(String)"),
                      ("lagging", "Nullable(String)"),
                      ("status_verdict", "String"), ("status_reason", "String"),
                      ("status_age_s", "Nullable(UInt32)"), ("n_open", "UInt16"), ("n_acked", "UInt16"), ("worst", "String"),
                      ("rank", "UInt16"), ("built_at_utc", "Float64")],
    "fleet_receiver": [("receiver", "String"), ("station", "String"), ("radio_host", "Nullable(String)"),
                       ("attached", "Nullable(String)"), ("kind", "String"),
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
_PLAIN_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9/_-]*")
_RELEASE = re.compile(r"v\d+(\.\d+){1,3}")
_BASELINES = ("blessed", "candidate", "none")
_GRID4 = re.compile(r"[A-R]{2}[0-9]{2}")


_STATUS_VERDICT = re.compile(r"[A-Z_]{1,16}")
# Plain words only: a station writes the reason, and the board is public.  A slash,
# a dotted number or anything long reads as nothing.
_STATUS_REASON = re.compile(r"[A-Za-z0-9 ,:;()_+-]{0,120}")


def _public_status(row: StatusRow | None, now: datetime) -> tuple[str, str, int | None]:
    """(verdict, reason, age in seconds) of a station's newest status row; empty
    strings and no age when it sends none."""
    if row is None:
        return "", "", None
    verdict = row.verdict if _STATUS_VERDICT.fullmatch(row.verdict) else ""
    reason = row.reason if _STATUS_REASON.fullmatch(row.reason) else ""
    return verdict, reason, max(0, int((now - row.received).total_seconds()))


def _public_release(v: str | None) -> str | None:
    """A station-supplied release tag, published only in its plain vN.N form."""
    return v if isinstance(v, str) and _RELEASE.fullmatch(v) else None


def _public_baseline(v: str | None) -> str | None:
    return v if v in _BASELINES else None


_GRID6 = re.compile(r"[A-R]{2}[0-9]{2}([a-x]{2})?", re.IGNORECASE)


def _public_grid6(v: str) -> str:
    """A receiver grid as published: at most six characters of a grid square, else ""."""
    v = v[:6] if isinstance(v, str) else ""
    return v if _GRID6.fullmatch(v) else ""


def _public_grid4(v: str) -> str:
    return v if isinstance(v, str) and _GRID4.fullmatch(v) else ""


# A station's own report (station_drift schema 2), public fields only.  An
# instrument publishes type, model and state; its serial and detail stay on wd30.
_DEVICE_TYPES = ("rx888", "gpsdo", "magnetometer", "ts1", "kiwisdr")
_DEVICE_STATES = ("ok", "absent", "fault", "unknown", "bootloader", "unlocked")
_CLIENT_STATES = ("active", "inactive", "failed")
# No dot and no colon: a model or component name can never spell a hostname or an address.
_MODEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9 _+/-]{0,31}")
_COMPONENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,39}")


def _public_devices(rep) -> str | None:
    """[{type, model, state}] as JSON; NULL for a report that lists no instruments of its own.
    An entry of an unknown type drops; a model of the wrong shape publishes "", a
    state outside the known set "unknown"."""
    if rep is None or not rep.own_report:
        return None
    out = []
    for d in rep.instruments:
        if d.get("type") not in _DEVICE_TYPES:
            continue
        model = d.get("model")
        model = model if isinstance(model, str) and _MODEL.fullmatch(model) else ""
        state = d.get("state") if d.get("state") in _DEVICE_STATES else "unknown"
        out.append({"type": d["type"], "model": model, "state": state})
    return json.dumps(out)


def _public_clients(rep) -> str | None:
    """{client: active|inactive|failed} as JSON; an entry of the wrong shape drops."""
    if rep is None or not rep.own_report:
        return None
    return json.dumps({k: v for k, v in sorted(rep.clients.items())
                       if isinstance(k, str) and _COMPONENT.fullmatch(k) and v in _CLIENT_STATES})


def _lagging(rep) -> str | None:
    """The components whose checkout differs from the followed release's, as a JSON
    list of names; a component with no want (outside the release) never lags."""
    if rep is None or not rep.own_report:
        return None
    out = []
    for name, v in sorted(rep.versions.items()):
        if not (isinstance(name, str) and _COMPONENT.fullmatch(name) and isinstance(v, dict)):
            continue
        sha, want = v.get("sha"), v.get("want")
        if isinstance(sha, str) and isinstance(want, str) and sha and want \
                and not _same_commit(sha, want):
            out.append(name)
    return json.dumps(out)


def _same_commit(a: str, b: str) -> bool:
    """Two commit ids name one commit when the shorter, at least 7 hex, begins the longer:
    a station sends 9-hex checkouts while its release record holds 7-hex ones (SIGMA 2026-12-08)."""
    a, b = a.strip().lower(), b.strip().lower()
    n = min(len(a), len(b))
    return n >= 7 and a[:n] == b[:n]


def _public_name(name: str | None, alias_key: bytes) -> str | None:
    """A station or receiver name as published: a plain name passes; anything
    with a dot, colon or space (a hostname, an address) becomes HOST-<8 hex of a keyed HMAC>."""
    if not name or _PLAIN_NAME.fullmatch(name):
        return name
    return alias("HOST", name, alias_key)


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
        if a.check == "ingest_stalled" or (a.check == "wsprnet_lag"
                                           and a.station == INGEST_STATION):
            out.append(("fleet", INGEST_STATION, None))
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
             latest_release: str | None, *, alias_key: bytes = b"",
             status: dict[str, StatusRow] | None = None) -> dict[str, list[dict]]:
    """fleet: hierarchy.assemble's Fleet.  board_rows: board.build's fleet_board
    rows.  live_alarms: the live Alarm objects.  now: the check time (naive UTC).
    latest_release: the newest blessed tag, None when unknown.
    alias_key: the private HMAC key for HOST- aliases (alias.load_key); an alias
    needed with an empty key raises ValueError.
    status: sources.Activity.status, the newest status row per station, keyed by
    status_key; it attaches to the fleet station whose key has the same status_key."""
    status = {status_key(k): v for k, v in (status or {}).items()}
    def pub(name):
        return _public_name(name, alias_key)

    live = sorted((a for a in live_alarms if a.state in LIVE),
                  key=lambda a: (a.station, a.check, a.subject, a.first_seen))
    levels = _levels(fleet, live)
    # A lifted off_air is one condition of the station: one row, not one per receiver.
    merged: dict[str, int] = {}
    pairs = []
    for a, lv in zip(live, levels):
        if a.check == "off_air" and lv[0] == "station":
            i = merged.get(lv[1])
            if i is None:
                merged[lv[1]] = len(pairs)
                pairs.append((a, lv))
            else:
                b = pairs[i][0]
                first = a if a.first_seen < b.first_seen else b
                pairs[i] = (replace(first, first_seen=min(a.first_seen, b.first_seen),
                                    last_seen=max(a.last_seen, b.last_seen),
                                    state="open" if "open" in (a.state, b.state) else "acknowledged"),
                            lv)
            continue
        pairs.append((a, lv))
    board = {r["station"]: r for r in board_rows}

    arows = []
    st_open: dict[str, int] = {}
    st_acked: dict[str, int] = {}
    rx_open: dict[str, int] = {}
    rx_acked: dict[str, int] = {}
    st_warn: set[str] = set()
    for a, (level, station, receiver) in pairs:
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
        arows.append({"level": level, "station": pub(station),
                      "receiver": pub(receiver),
                      "check": a.check, "subject": subject,
                      "first_seen_utc": _unix(a.first_seen), "last_seen_utc": _unix(a.last_seen),
                      "state": a.state, "numbers": numbers, "built_at_utc": built_at})

    rrows = []
    for name, rec in fleet.receivers.items():
        b = board.get(name, {})
        rrows.append({"receiver": name, "station": rec.station, "radio_host": rec.radio_host,
                      # Where the instrument sits; None when no report names one.
                      "attached": (rec.radio_host or rec.station) if rec.listed else None,
                      "kind": "receiver" if rec.listed else "reporter",
                      "grid6": _public_grid6(rec.grid6), "verdict": b.get("verdict", "grey"),
                      "sources": b.get("sources", "{}"), "spots_vs_usual": b.get("spots_vs_usual", "{}"),
                      "n_open": rx_open.get(name, 0), "n_acked": rx_acked.get(name, 0),
                      "rank": 0, "built_at_utc": built_at})
    _rank(rrows, lambda r: r["receiver"], grey=lambda r: r["verdict"] == "grey", worst="verdict")
    verdict_of = {r["receiver"]: r["verdict"] for r in rrows}
    for r in rrows:
        for c in ("receiver", "station", "radio_host", "attached"):
            r[c] = pub(r[c])

    srows = []
    for key, node in fleet.stations.items():
        rep = node.report
        # A station answers for the receivers its clients serve and the instruments
        # attached to it: a radio host goes off with its radios.
        mine = set(node.receivers) | {n for n, r in fleet.receivers.items() if r.listed and r.radio_host == key}
        if mine:
            worst = _worst(verdict_of[n] for n in mine)
        else:
            worst = "grey" if rep is None else "ok"
        if key in st_warn and _SEVERITY[worst] < _SEVERITY["warn"]:
            worst = "warn"
        seen = None if rep is None else (rep.ingested or rep.time)
        vstate = "unreported" if rep is None else version_state(rep.release, rep.baseline, latest_release)
        lines, n_local = ([], None) if rep is None else station_actions(
            _public_release(rep.release), vstate, latest_release, rep.faults, rep.counts, rep.n_drift,
            baseline=rep.baseline)
        st_verdict, st_reason, st_age = _public_status(status.get(status_key(key)), now)
        srows.append({
            "station": key, "display_name": node.display_name,
            "callsign": pub(node.site[0]), "grid4": _public_grid4(node.site[1]),
            "role": node.role,
            "feed": None if rep is None else "drift",
            "seen_through": node.seen_through,
            "release": None if rep is None else _public_release(rep.release),
            "baseline": None if rep is None else _public_baseline(rep.baseline),
            "version_state": vstate,
            "n_fault": None if rep is None else rep.n_fault,
            "n_drift": None if rep is None else rep.n_drift,
            "actions": json.dumps(lines), "n_local": n_local,
            "last_report_utc": None if seen is None else _unix(seen),
            "stale": int(seen is not None and (now - seen).total_seconds() > DRIFT_STALE_S),
            "capacity": None, "devices": _public_devices(rep), "clients": _public_clients(rep),
            "archive": None, "lagging": _lagging(rep),
            "status_verdict": st_verdict, "status_reason": st_reason, "status_age_s": st_age,
            "n_open": st_open.get(key, 0), "n_acked": st_acked.get(key, 0),
            "worst": worst, "rank": 0, "built_at_utc": built_at,
        })
    unreported_host = {k for k, n in fleet.stations.items() if n.report is None and n.role == "radio host"}
    _rank(srows, lambda r: r["station"],
          grey=lambda r: r["worst"] == "grey" or r["station"] in unreported_host)
    by_station = {r["station"]: r for r in srows}
    for r in srows:
        r["station"] = pub(r["station"])
        r["seen_through"] = pub(r["seen_through"])

    xrows = []
    for (call, grid4), keys in fleet.sites.items():
        mine = [by_station[k] for k in keys]
        # No operator name: the board is public (Michael 2026-12-08); names belong on the RAC board.
        xrows.append({"callsign": call, "grid4": grid4,
                      "n_stations": len(keys), "worst": _worst(r["worst"] for r in mine),
                      "n_open": sum(r["n_open"] for r in mine),
                      "n_acked": sum(r["n_acked"] for r in mine),
                      "rank": 0, "built_at_utc": built_at})
    _rank(xrows, lambda r: (r["callsign"], r["grid4"]))
    for r in xrows:
        del r["n_open"], r["n_acked"]
        # Ranked and looked up by the raw key; published in public shape.
        r["callsign"], r["grid4"] = pub(r["callsign"]), _public_grid4(r["grid4"])

    return {"fleet_site": xrows, "fleet_station": srows,
            "fleet_receiver": rrows, "fleet_alarm_v3": arows}
