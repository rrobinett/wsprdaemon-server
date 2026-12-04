"""Station info: the hand-kept facts no report carries.

Three kinds of row: a site's operator name; a station's display name or site
name; and which radiod names belong to which radio host.  Like the station map, the parser takes
an allowlist: a row with any other key is refused, so no reach, host or position
gets into fleet.station_info.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field

INFO_KEYS = {"site": ("kind", "callsign", "grid4", "operator_name"),
             "station": ("kind", "station", "display_name", "site"),
             "radio_host": ("kind", "station", "radiods")}
GRID4 = re.compile(r"^[A-R]{2}[0-9]{2}$")
RADIOD = re.compile(r"^[A-Za-z0-9-]+-status\.local$")
# A site name: most sites go by their operator's callsign, some by a name of
# their own (KPH, KFS).
SITE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9-]{1,15}$")
OPTIONAL = {"station": ("display_name", "site")}   # a station row needs one of these


@dataclass(frozen=True)
class Info:
    operator: dict[tuple[str, str], str]   # (callsign, grid4) -> operator name
    display: dict[str, str]                # station -> display name
    radio_host: dict[str, str]             # radiod_id (lowercased) -> radio host station
    site_name: dict[str, str] = field(default_factory=dict)  # station -> its site's name


def _text(r, k) -> str | None:
    v = r.get(k)
    return None if not isinstance(v, str) or not v else v


def _check_row(r) -> str | None:
    """Why an info row is unfit, or None."""
    if not isinstance(r, dict):
        return "not a JSON object"
    kind = r.get("kind")
    if not isinstance(kind, str) or kind not in INFO_KEYS:
        return "unknown kind %r" % (kind,)
    keys = INFO_KEYS[kind]
    extra = sorted(set(r) - set(keys))
    if extra:
        return "unknown keys %s" % extra
    for k in keys[1:]:
        if k not in r and k not in OPTIONAL.get(kind, ()):
            return "%s is missing" % k
    if kind == "site":
        for k in ("callsign", "operator_name"):
            if _text(r, k) is None:
                return "%s must be a non-empty string" % k
        if not isinstance(r["grid4"], str) or not GRID4.fullmatch(r["grid4"]):
            return "grid4 must be four characters like EM38"
    elif kind == "station":
        if _text(r, "station") is None:
            return "station must be a non-empty string"
        if _text(r, "display_name") is None and _text(r, "site") is None:
            return "a station row needs a display_name or a site"
        if "display_name" in r and _text(r, "display_name") is None:
            return "display_name must be a non-empty string"
        if "site" in r and (_text(r, "site") is None or not SITE.fullmatch(r["site"])):
            return "site must be 2-16 letters, digits or hyphens, like KPH"
    else:
        if _text(r, "station") is None:
            return "station must be a non-empty string"
        v = r["radiods"]
        if (not isinstance(v, list) or not v
                or any(not isinstance(x, str) or not RADIOD.fullmatch(x) for x in v)):
            return "radiods must be a non-empty list of local radiod names (NAME-status.local)"
    return None


def parse_info_lines(lines) -> list[dict]:
    """JSON Lines -> info rows, every one checked.  Raises ValueError naming the
    first bad line.  Zero rows is fine: nothing is hand-kept."""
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
    return rows


def load_info(rows: list[dict]) -> Info:
    operator: dict[tuple[str, str], str] = {}
    display: dict[str, str] = {}
    radio_host: dict[str, str] = {}
    site_name: dict[str, str] = {}
    for r in rows:   # later rows of the same key win
        if r["kind"] == "site":
            operator[(r["callsign"].upper(), r["grid4"])] = r["operator_name"]
        elif r["kind"] == "station":
            if r.get("display_name"):
                display[r["station"]] = r["display_name"]
            if r.get("site"):
                site_name[r["station"]] = r["site"].upper()
        else:
            for name in r["radiods"]:
                radio_host[name.lower()] = r["station"]
    return Info(operator, display, radio_host, site_name)
