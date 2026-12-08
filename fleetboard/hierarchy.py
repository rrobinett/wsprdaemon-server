"""Site > station > receiver, from the station map and the drift reports.

The board today keys every row by a station-map name; v3 calls those rows
receivers.  A station is a machine that files drift reports (its key is the
report's station_key), or a machine one of those reports names as a radiod
host, or a map receiver no report lists.  A site groups the stations of one
site name (a callsign, or a name of its own like KPH) in one grid4.  assemble
is pure: the map, the newest report per station and the hand-kept Info go in,
a Fleet comes out, every dict and list sorted so the pages and tests see one
order.
"""
from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field

from .info import GRID4, Info
from .sources import HostReport, ReceiverRef
from .stations import Station

ROLES = ("station", "transporter", "radio host")
_STATUS_SUFFIX = "-status.local"
PLACEHOLDER_CALL = "N0CALL"


@dataclass
class ReceiverNode:
    name: str                    # the station-map name (today's board row), the alarm key
    reporter_ids: tuple[str, ...]
    grid6: str
    station: str                 # the station serving its clients
    radio_host: str | None       # the radio host station, when not the serving station
    listed: bool = False         # a report names it as a receiver (an instrument it knows)


@dataclass
class StationNode:
    key: str
    site: tuple[str, str]        # (site name, grid4): usually a callsign
    role: str                    # one of ROLES
    report: HostReport | None    # None: inferred radio host, or a map station with no report
    seen_through: str | None     # an inferred radio host: the transporter that names it
    receivers: list[str]         # receiver names
    display_name: str | None


@dataclass
class Fleet:
    sites: dict[tuple[str, str], list[str]]    # site -> station keys
    stations: dict[str, StationNode]
    receivers: dict[str, ReceiverNode]
    operators: dict[tuple[str, str], str] = field(default_factory=dict)  # site -> operator name


def callsign_of(reporter_id: str) -> str:
    """The callsign part of a reporter id: everything before the first /, - or _,
    upper-cased.  Callsigns ignore case, so w7wkr and W7WKR name one site, and no
    callsign holds an underscore, so KA9Q_2 belongs to KA9Q."""
    return re.split(r"[/_-]", reporter_id, maxsplit=1)[0].upper()


def _stem(radiod_id: str) -> str:
    """The radiod name less a trailing -status.local, lowercased."""
    rid = radiod_id.lower()
    return rid[:-len(_STATUS_SUFFIX)] if rid.endswith(_STATUS_SUFFIX) else rid


def _reporter_ids(s: Station) -> tuple[str, ...]:
    """The union of a map station's reporter ids, first appearance first."""
    return tuple(dict.fromkeys(r for rs in s.reporters.values() for r in rs))


def _grid4(grids) -> str:
    """The most common grid4 among grid6 values, ties alphabetical; "" when none."""
    counts = Counter(g[:4] for g in grids if GRID4.match(g[:4]))
    if not counts:
        return ""
    return min(counts, key=lambda g: (-counts[g], g))


def assemble(stations: list[Station], hosts: dict[str, HostReport], info: Info) -> Fleet:
    # N0CALL is the placeholder callsign of a station nobody has set up; the
    # image-build rig's test guests report under it.  None belongs on the board.
    hosts = {k: r for k, r in hosts.items() if callsign_of(r.reporter_id) != PLACEHOLDER_CALL}
    # Station keys merge ignoring case; the reporting station's spelling wins.
    reporting = {k.lower(): k for k in hosts}

    # Rule 4: a radiod names another machine only when the hand-kept mapping
    # names one, or when its stem is another reporting station's key.  An
    # empty radiod, the station's own stem, or any other stem (AB4EJ for
    # AB4EJ-RX888, b4-100-rx888mk2) is the reporting station's own radiod.
    # Every machine named here is a reporting key or a hand-kept name; no
    # radiod address or .local name becomes a station.
    def host_for(ref: ReceiverRef, key: str) -> str | None:
        rid = ref.radiod_id.lower()
        if not rid:
            return None
        if rid in info.radio_host:
            m = info.radio_host[rid]
            m = reporting.get(m.lower(), m)
        else:
            m = reporting.get(_stem(rid))
            if m is None:
                return None
        return None if m.lower() == key.lower() else m

    def radiod_only(rep: HostReport | None) -> bool:
        """A schema-2 report that says the station runs radiod and no clients."""
        return rep is not None and rep.own_report and rep.role == "radiod-only"

    # Rule 1-2: each map receiver, and the report that serves it.  A radio host
    # serves no clients, so its report ranks below every other that lists the
    # receiver; and a radio host's own report listing a receiver names it as
    # that receiver's radio host.
    receivers: dict[str, ReceiverNode] = {}
    for s in stations:
        ids = _reporter_ids(s)
        best = None   # (rank, key, ref)
        radio_listers = []
        for key, rep in hosts.items():
            ref = next((r for r in rep.receivers if r.reporter_id in ids), None)
            if ref is None:
                continue
            if radiod_only(rep):
                radio_listers.append(key)
            rank = (not radiod_only(rep), host_for(ref, key) is not None, rep.ingested)
            if best is None or rank > best[0]:
                best = (rank, key, ref)
        if best is None:
            # Rule 3: no report lists it; it stands as a station of its own.
            receivers[s.name] = ReceiverNode(s.name, ids, s.grid6, s.name, None)
        else:
            _, key, ref = best
            rh = host_for(ref, key) or next((k for k in sorted(radio_listers) if k != key), None)
            receivers[s.name] = ReceiverNode(s.name, ids, s.grid6 or ref.grid6, key,
                                             rh, listed=True)

    # Every report, every rule-3 receiver and every radio host is a station.
    keys = set(hosts) | {r.station for r in receivers.values()} \
        | {r.radio_host for r in receivers.values() if r.radio_host}
    serves = {k: sorted(n for n, r in receivers.items() if r.station == k) for k in keys}
    hosted = {k: sorted(n for n, r in receivers.items() if r.radio_host == k) for k in keys}

    # The transporter that names an inferred radio host: the first, alphabetically.
    seen = {k: min(receivers[n].station for n in hosted[k]) for k in keys if hosted[k]}

    # Hand-kept info rows key a station by name, ignoring case: a station once
    # keyed by its lowercase hostname (sigma) now keys by its designator (SIGMA).
    # A row keyed by the report's hostname still applies.
    def hand(table: dict[str, str], k: str) -> str | None:
        low = {name.lower(): v for name, v in table.items()}
        rep = hosts.get(k)
        for name in (k, rep.hostname if rep is not None else ""):
            if name and name.lower() in low:
                return low[name.lower()]
        return None

    def own_site(k: str) -> tuple[str, str]:
        rep = hosts.get(k)
        mine = serves[k] + hosted[k]
        if rep is not None and rep.own_report and rep.site_name:
            # The station names its own site: operator truth, above the hand-kept table.
            call = rep.site_name
        elif hand(info.site_name, k) is not None:
            # Hand-kept: the site's own name governs (KPH, whatever the reporters carry).
            call = hand(info.site_name, k)
        elif rep is not None:
            call = callsign_of(rep.reporter_id)
        elif mine:
            first = receivers[mine[0]].reporter_ids
            call = callsign_of(first[0]) if first else k
        else:
            call = k
        grid = _grid4(receivers[n].grid6 for n in mine)
        if not grid and rep is not None and rep.own_report:
            grid = _grid4([rep.rx_grid])
        return call, grid

    nodes: dict[str, StationNode] = {}
    for k in sorted(keys):
        rep = hosts.get(k)
        if hosted[k] or radiod_only(rep):
            role = "radio host"
        elif serves[k] and all(receivers[n].radio_host for n in serves[k]):
            role = "transporter"
        else:
            role = "station"
        # A station that reports for itself is never "seen through" another.
        inferred = rep is None and k in seen
        # Rule 6: an inferred radio host takes its transporter's site.
        site = own_site(seen[k]) if inferred else own_site(k)
        nodes[k] = StationNode(k, site, role, rep, seen[k] if inferred else None,
                               serves[k], hand(info.display, k))

    # A station with no grid joins its callsign's site when the callsign has
    # exactly one; with none or several, it keeps its blank grid and the page
    # says "grid not reported yet" rather than guess.
    gridded: dict[str, set[str]] = {}
    for n in nodes.values():
        if n.site[1]:
            gridded.setdefault(n.site[0], set()).add(n.site[1])
    for n in nodes.values():
        grids = gridded.get(n.site[0], ())
        if not n.site[1] and len(grids) == 1:
            n.site = (n.site[0], next(iter(grids)))

    sites: dict[tuple[str, str], list[str]] = {}
    for k, n in nodes.items():
        sites.setdefault(n.site, []).append(k)
    return Fleet({s: sorted(sites[s]) for s in sorted(sites)}, nodes,
                 {n: receivers[n] for n in sorted(receivers)}, dict(info.operator))
