"""The station map and its fold.

A station reports under several names: per source, a reporter id, plus aliases (the
same receiver filed under an older callsign).  load_map groups the fleet.station_map
rows into Stations; fold merges per-reporter Activity into per-station activity, so the
checks judge a station, not a spelling.  A reporter in no station is ignored.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime

from sigmondb.ingest import _callsign

from .sources import (MODE_MIN_PARENT, MODES, SOURCES, Activity, DriftRow, Health, WsprnetLag,
                      status_key, usual_share)

MAP_KEYS = ("name", "grid6", "source", "reporter", "is_alias", "expect_add", "expect_drop")
_REQUIRED = ("name", "source", "reporter")
GRID_CHARS = 6


@dataclass(frozen=True)
class Station:
    name: str
    grid6: str
    reporters: dict[str, tuple[str, ...]]
    expect_add: tuple[str, ...] = ()
    expect_drop: tuple[str, ...] = ()


@dataclass
class StationActivity:
    last_arrival: dict[str, datetime] = field(default_factory=dict)
    days_active: dict[str, frozenset[date]] = field(default_factory=dict)
    usual_gap_s: dict[str, float] = field(default_factory=dict)
    hourly: dict[str, dict[datetime, int]] = field(default_factory=dict)
    # mode -> (its rows over the last day, the rows its peers' share predicts)
    modes: dict[str, tuple[int, float]] = field(default_factory=dict)
    drift: DriftRow | None = None   # the station's latest drift row
    wsprnet: WsprnetLag | None = None   # its proxied WSPR spots against wspr.rx
    health: Health | None = None    # what its heartbeat says of its instruments, time and uploads


def _check_row(r) -> str | None:
    """Why a map row is unfit, or None.  Unknown keys are refused, not dropped:
    the map must carry only what the board may show (no hosts or reach)."""
    if not isinstance(r, dict):
        return "not a JSON object"
    extra = sorted(set(r) - set(MAP_KEYS))
    if extra:
        return "unknown keys %s" % extra
    for k in _REQUIRED:
        if not isinstance(r.get(k), str) or not r[k]:
            return "%s must be a non-empty string" % k
    if r["source"] not in SOURCES:
        return "unknown source %r" % r["source"]
    grid = r.get("grid6", "")
    if not isinstance(grid, str) or len(grid) > GRID_CHARS:
        return "grid6 must be a string of at most %d characters" % GRID_CHARS
    if r.get("is_alias", 0) not in (0, 1):
        return "is_alias must be 0 or 1"
    for k in ("expect_add", "expect_drop"):
        v = r.get(k) or []
        known = SOURCES if k == "expect_add" else (*SOURCES, *MODES)
        if not isinstance(v, list) or any(x not in known for x in v):
            return "%s must list known sources" % k
    return None


def parse_map_lines(lines) -> list[dict]:
    """JSON Lines -> map rows, every one checked.  Raises ValueError naming the
    first bad line, or when there is no row at all, so load-map can refuse
    before it empties fleet.station_map."""
    rows = []
    for n, line in enumerate(lines, 1):
        if not line.strip():
            continue
        try:
            r = json.loads(line)
        except ValueError as e:
            raise ValueError("line %d: not JSON (%s)" % (n, e)) from None
        why = _check_row(r)
        if why:
            raise ValueError("line %d: %s" % (n, why))
        rows.append(r)
    if not rows:
        raise ValueError("no rows")
    return rows


def load_map(rows: list[dict]) -> list[Station]:
    by_name: dict[str, list[dict]] = {}
    for r in rows:
        by_name.setdefault(r["name"], []).append(r)
    out = []
    for name in sorted(by_name):
        rs = by_name[name]
        names: dict[str, set[str]] = {}
        for r in rs:
            names.setdefault(r["source"], set()).add(r["reporter"])
        out.append(Station(
            name=name,
            grid6=rs[0]["grid6"],
            reporters={s: tuple(sorted(v)) for s, v in names.items()},
            expect_add=tuple(rs[0].get("expect_add") or ()),
            expect_drop=tuple(rs[0].get("expect_drop") or ()),
        ))
    return out


def _call(name: str) -> str:
    """The callsign part of a reporter id or designator: before any -, / or =, upper-cased."""
    return re.split(r"[-/=]", name, maxsplit=1)[0].upper()


def fold(activity: Activity, stations: list[Station]) -> dict[str, StationActivity]:
    result = {}
    # A schema-2 row names its station designator (AC0G-B4), not the reporter
    # call the map holds (AC0G/B4).  It belongs to the map station of that name,
    # ignoring case; failing one, to the map stations of the receivers it lists.
    map_names = {st.name.lower() for st in stations}
    # Ingest refuses a schema-2 row whose station differs from its reporter_id,
    # and the reporter_id from its upload site; as a second guard, a row counts
    # only when its station has the callsign of the site that sent it.
    designated = [r for r in activity.drift.values()
                  if r.station and r.sender and _callsign(r.station) == _callsign(r.sender)]
    shares = {mode: usual_share(activity, mode) for mode in MODES}
    status_keys: dict[str, list[tuple[str, str]]] = {}
    for table in (activity.last_arrival, activity.days_active, activity.usual_gap_s):
        for k in table:
            if k[0] == "status" and k not in status_keys.get(status_key(k[1]), ()):
                status_keys.setdefault(status_key(k[1]), []).append(k)
    for st in stations:
        sa = StationActivity()
        for mode, (parent, *_) in MODES.items():
            rows = [activity.modes[(mode, n)] for n in st.reporters.get(parent, ())
                    if (mode, n) in activity.modes]
            whole = sum(w for _, w in rows)
            if shares[mode] is not None and whole >= MODE_MIN_PARENT:
                sa.modes[mode] = (sum(n for n, _ in rows), shares[mode] * whole)
        for source in SOURCES:
            keys = [(source, n) for n in st.reporters.get(source, ())]
            if source == "status":
                # A status row names its station (AC0G/B4), which the map names
                # AC0G-B4 as well: the station's own name finds it, no map row needed.
                keys += [k for k in status_keys.get(status_key(st.name), ()) if k not in keys]
            arrivals = [activity.last_arrival[k] for k in keys if k in activity.last_arrival]
            if arrivals:
                sa.last_arrival[source] = max(arrivals)
            days = [activity.days_active[k] for k in keys if k in activity.days_active]
            if days:
                sa.days_active[source] = frozenset().union(*days)
            gaps = [activity.usual_gap_s[k] for k in keys if k in activity.usual_gap_s]
            if gaps:
                sa.usual_gap_s[source] = min(gaps)
            hours = [activity.hourly[k] for k in keys if k in activity.hourly]
            if hours:
                total: dict[datetime, int] = {}
                for h in hours:
                    for t, n in h.items():
                        total[t] = total.get(t, 0) + n
                sa.hourly[source] = total
        # Under the station's own name, else a reporter id or alias of it: the map
        # calls AC0G-SIGMA "AC0G-S".
        for name in (st.name, *sorted(set().union(*st.reporters.values()))):
            sa.health = sa.health or activity.health.get(status_key(name))
        # Several wspr_spots reporters: the one furthest behind speaks for the station.
        lags = [activity.wsprnet[n] for n in st.reporters.get("wspr_spots", ())
                if n in activity.wsprnet]
        if lags:
            sa.wsprnet = max(lags, key=lambda x: x.pending)
        # A drift row names the station's own reporter id.  Only the mapped
        # reporter ids count (aliases included), never the display name.
        names = set().union(*(set(v) for v in st.reporters.values()))
        mapped = [(n, activity.drift[n]) for n in names if n in activity.drift]
        by_rx = []
        for r in designated:
            key = r.station.lower()
            if key == st.name.lower():
                mapped.append((r.station, r))
                continue
            # Any uploader may claim any receiver in its receivers_json; only its
            # station is verified (against its upload site).  So a row attaches by
            # receivers only when its station shares the callsign of every
            # receiver it is matched by.
            hit = names & set(r.receivers)
            if key not in map_names and hit and all(_call(n) == _call(r.station) for n in hit):
                by_rx.append(r)
        newest = lambda r: r.ingested or r.time  # noqa: E731
        best = max(mapped, key=lambda p: newest(p[1])) if mapped else None
        for r in by_rx:
            # A receiver-matched row displaces the mapped one only when it shares
            # the mapped row's callsign and is newer.
            if best is None or (_call(best[0]) == _call(r.station) and newest(r) > newest(best[1])):
                best = (r.station, r)
        if best is not None:
            sa.drift = best[1]
        result[st.name] = sa
    return result
