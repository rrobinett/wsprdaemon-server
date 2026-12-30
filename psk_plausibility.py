"""Does a decode make sense?  The check ahead of PSKReporter posting.

A jt9 decoder sometimes prints a message nobody sent.  Its signal strength
does not give it away (garbled messages were seen up to +21 dB), so this
judges the message and the callsign's history over ALL receivers:

  not_a_call     no letter, no digit, or under three characters
  contradicted   a grid heard once, where two or more receivers read this
                 call's same transmission without that grid
  first_hearing  nobody has heard the call before, and the message is marked
                 `?`, or the call has no valid form or country, or the grid
                 does not fit the country, or it has neither grid nor CQ
  grid_jump      a grid heard once, too far from where the call was just heard
  grid_country   a grid heard once, outside the call's country

A questioned spot WAITS for a confirming hearing, then is `released`; with
none in `hold_sec` it is `withheld`.  Two notes never hold a spot:
`two_places` (one call, two confirmed grids, no time to travel) and
`grid_country` on a confirmed grid.

This module decides and touches nothing: no database, no network.  Design
and measurements: docs/psk-plausibility.md.
"""
from __future__ import annotations

import math
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set, Tuple

HOLD_SEC = 3600
HISTORY_SEC = 3 * 86400
JUDGED_MODES = {"ft8": 15.0, "ft4": 7.5}      # mode → slot length, seconds
MAX_KMH = 1000.0          # faster than an airliner
SLACK_KM = 300.0          # a 4-character grid is about 200 km across
NEAR_COUNTRY_KM = 1500.0
SAME_SIGNAL_HZ = 15
SLOT_MEMORY_SEC = 900
FIELD_CALLS = 3           # calls that make a grid field normal for a country
CAP = 8                   # receivers remembered per grid

_GRID = re.compile(r"^(?!RR73)[A-R]{2}[0-9]{2}")
_FORM = re.compile(r"^(?:[A-PR-Z][0-9A-Z]?|[0-9][A-Z])[0-9][A-Z]{1,3}$")
_MARKS = re.compile(r"(?:\s+\?)?(?:\s+a[0-9])?\s*$")
_DOUBT = re.compile(r"\s\?(?:\s+a[0-9])?\s*$")
_PORTABLE = {"P", "M", "A", "R", "QRP"}
_AT_LARGE = {"MM", "AM"}  # at sea or in the air: no country


def grid4(text: Optional[str]) -> str:
    g = (text or "").strip().upper()
    return g[:4] if _GRID.match(g) else ""


def centre(grid: str) -> Tuple[float, float]:
    return ((ord(grid[1]) - 65) * 10 + int(grid[3]) - 89.5,
            (ord(grid[0]) - 65) * 20 + int(grid[2]) * 2 - 179.0)


def distance_km(a: Tuple[float, float], b: Tuple[float, float]) -> float:
    la, oa, lb, ob = map(math.radians, (*a, *b))
    c = (math.sin(la) * math.sin(lb)
         + math.cos(la) * math.cos(lb) * math.cos(oa - ob))
    return 6371.0 * math.acos(max(-1.0, min(1.0, c)))


def base_call(call: str) -> str:
    return max(call.split("/"), key=len)


def looks_like_call(call: str) -> bool:
    return (len(call) >= 3 and any(c.isalpha() for c in call)
            and any(c.isdigit() for c in call))


class Countries:
    """Callsign → country, from the AD1C country file (data/cty.dat)."""

    def __init__(self) -> None:
        self.prefixes: Dict[str, str] = {}
        self.exact: Dict[str, str] = {}
        self.centres: Dict[str, Tuple[float, float]] = {}

    @classmethod
    def load(cls, path: Path) -> "Countries":
        self = cls()
        for record in Path(path).read_text(encoding="latin-1").split(";"):
            f = record.strip().split(":")
            if len(f) < 9:
                continue
            name = f[0].strip()
            self.centres[name] = (float(f[4]), -float(f[5]))  # file: west +
            for item in f[8].split(","):
                item = re.sub(r"\(.*?\)|\[.*?\]|<.*?>|\{.*?\}|~.*?~", "", item).strip()
                if item.startswith("="):
                    self.exact[item[1:]] = name
                elif item:
                    self.prefixes[item] = name
        if len(self.centres) < 300:
            raise ValueError(f"{path}: only {len(self.centres)} countries read")
        return self

    def _by_prefix(self, text: str) -> Optional[str]:
        for n in range(len(text), 0, -1):
            if text[:n] in self.prefixes:
                return self.prefixes[text[:n]]
        return None

    def entity(self, call: str) -> Optional[str]:
        if call in self.exact:
            return self.exact[call]
        parts = [p for p in call.split("/") if p]
        if not parts or _AT_LARGE & set(parts[1:]):
            return None
        base = max(parts, key=len)
        for p in parts:                       # PJ4/K1ABC is on Bonaire
            if p is not base and p not in _PORTABLE and not p.isdigit():
                found = self._by_prefix(p)
                if found:
                    return found
        return self._by_prefix(base)


@dataclass
class Place:
    """One callsign heard from one grid ('' = heard without a grid)."""
    rxs: Set[str] = field(default_factory=set)
    slots: int = 0
    last: float = 0.0
    recent: Set[float] = field(default_factory=set)

    def add(self, rx: str, slot: float) -> None:
        if len(self.rxs) < CAP:
            self.rxs.add(rx)
        if slot not in self.recent:
            self.slots += 1
            self.recent.add(slot)
            if len(self.recent) > 64:
                self.recent = set(sorted(self.recent)[-32:])
        self.last = max(self.last, slot)

    @property
    def confirmed(self) -> bool:
        return len(self.rxs) >= 2 or self.slots >= 2

    @property
    def strong(self) -> bool:
        return len(self.rxs) >= 2 or self.slots >= 5

    @property
    def certain(self) -> bool:
        return len(self.rxs) >= 2 and self.slots >= 2


@dataclass
class Outcome:
    row: object
    outcome: str
    reason: str
    detail: str
    waited_s: int = 0


@dataclass
class _Waiting:
    row: object
    reason: str
    detail: str
    since: float


class Checker:
    def __init__(self, countries: Countries, *, hold_sec: int = HOLD_SEC,
                 history_sec: int = HISTORY_SEC) -> None:
        self.countries = countries
        self.hold_sec = hold_sec
        self.history_sec = history_sec
        self.ready = False
        self.judged = 0
        self.calls: Dict[str, Dict[str, Place]] = {}
        self._entity: Dict[str, Optional[str]] = {}
        self._fields: Dict[Tuple[str, str], Set[str]] = defaultdict(set)
        # (call, mode, slot) → {(frequency, message): receivers}
        self._slots: Dict[tuple, Dict[tuple, Set[str]]] = {}
        self._waiting: Dict[str, List[_Waiting]] = {}
        self._flagged: Dict[tuple, float] = {}
        self._now = 0.0
        self._pruned = 0.0

    # ── what we know ────────────────────────────────────────────────────

    def merge_history(self, rows: Iterable[tuple]) -> None:
        """Rows of (tx_call, grid, receivers, slots, first, last)."""
        for call, grid, rxs, slots, first, last in rows:
            call = str(call).strip().upper()
            place = self.calls.setdefault(call, {}).setdefault(grid4(grid), Place())
            place.rxs.update(list(rxs)[:CAP])
            place.slots += int(slots)
            place.last = max(place.last, _epoch(last))
            # So that one of these, uploaded again, is not a new hearing.
            place.recent |= {_round(_epoch(first), 7.5), _round(_epoch(last), 7.5)}
            self._learn_field(call, grid4(grid), place)
        self.ready = True

    def _country(self, call: str) -> Optional[str]:
        if call not in self._entity:
            self._entity[call] = self.countries.entity(call)
        return self._entity[call]

    def _learn_field(self, call: str, grid: str, place: Place) -> None:
        """Fields where several well-heard calls of a country transmit are
        normal for it: Alaska and Hawaii sit far from its centre."""
        country = self._country(call) if grid and place.certain else None
        if country:
            seen = self._fields[(country, grid[:2])]
            if len(seen) < FIELD_CALLS:
                seen.add(base_call(call))

    def _fits_country(self, call: str, grid: str) -> bool:
        country = self._country(call)
        if country is None:
            return True                       # no country to disagree with
        if len(self._fields.get((country, grid[:2]), ())) >= FIELD_CALLS:
            return True
        return distance_km(centre(grid), self.countries.centres[country]) \
            <= NEAR_COUNTRY_KM

    def _known(self, call: str) -> bool:
        """Heard by two receivers, or in two slots, whatever the grid."""
        places = self.calls.get(call, {}).values()
        if len(set().union(*(p.rxs for p in places))) >= 2:
            return True
        # One slot read with two grids is one hearing.
        twice = (sum(len(p.recent) for p in places)
                 - len(set().union(*(p.recent for p in places))))
        return sum(p.slots for p in places) - twice >= 2

    def learn(self, rows: Iterable) -> None:
        """Add late rows to the history without judging them."""
        for r in rows:
            self._learn(r)

    # ── the check ───────────────────────────────────────────────────────

    def observe(self, rows: Iterable) -> List[Outcome]:
        """Learn from a batch, then judge it.  The whole batch is learned
        first, so receivers that heard one transmission confirm each other
        whatever order their rows arrived in."""
        rows = list(rows)
        touched = set()
        for r in rows:
            self._learn(r)
            touched.add(_call(r))
        self._now = max([self._now] + [r.ingested_at.timestamp() for r in rows])
        if not self.ready:
            return []
        out: List[Outcome] = []
        for call in touched & self._waiting.keys():
            self._recheck(call, out)
        for r in rows:
            if r.mode in JUDGED_MODES:
                self.judged += 1
                self._judge(r, out)
        self._expire(out)
        self._prune()
        return out

    def _learn(self, r) -> None:
        call, grid = _call(r), grid4(r.grid)
        slot = _slot(r)
        place = self.calls.setdefault(call, {}).setdefault(grid, Place())
        place.add(r.rx_sign, slot)
        self._learn_field(call, grid, place)
        heard = self._slots.setdefault((call, r.mode, slot), {})
        heard.setdefault((r.frequency, _plain(r.message)), set()).add(r.rx_sign)

    def _judge(self, r, out: List[Outcome]) -> None:
        call, grid = _call(r), grid4(r.grid)
        why = self._question(r, call, grid)
        if why:
            self._waiting.setdefault(call, []).append(
                _Waiting(r, why[0], why[1], self._now))
        elif grid:
            self._note(r, call, grid, out)

    def _question(self, r, call: str, grid: str) -> Optional[Tuple[str, str]]:
        if not looks_like_call(call):
            return "not_a_call", ""
        against = self._contradiction(r, call) if grid else ""
        if against:
            return "contradicted", against
        if not self._known(call):
            doubt = self._first_hearing_doubt(r, call, grid)
            return ("first_hearing", doubt) if doubt else None
        if grid and not self.calls[call][grid].confirmed:
            jump = self._jump(call, grid, _slot(r), lambda p: p.strong)
            if jump:
                return "grid_jump", jump
            if not self._fits_country(call, grid):
                return "grid_country", f"{grid} is outside {self._country(call)}"
        return None

    def _first_hearing_doubt(self, r, call: str, grid: str) -> str:
        if _DOUBT.search(r.message or ""):
            return "marked ?"
        if not _FORM.match(base_call(call)):
            return "form"
        if self._country(call) is None and not _AT_LARGE & set(call.split("/")):
            return "prefix"
        if grid and not self._fits_country(call, grid):
            return f"{grid} is outside {self._country(call)}"
        if not grid and not (r.message or "").startswith("CQ"):
            return "no grid or CQ"
        return ""

    def _jump(self, call: str, grid: str, when: float, trust) -> str:
        """The trusted grid this one cannot be reached from in time, if any."""
        here = centre(grid)
        for other, p in self.calls[call].items():
            if not other or other == grid or not trust(p):
                continue
            km = distance_km(here, centre(other))
            hours = abs(when - p.last) / 3600.0
            if km - SLACK_KM > MAX_KMH * hours:
                return f"{other} {km:.0f} km {hours * 60:.0f} min"
        return ""

    def _contradiction(self, r, call: str) -> str:
        """Only the GRID can be contradicted.  Special-event stations send
        several messages in one slot, so a different message proves nothing
        by itself, and PSKReporter is told only the call and the grid."""
        mine, grid = _plain(r.message), grid4(r.grid)
        if not mine or self.calls[call][grid].confirmed:
            return ""
        heard = self._slots.get((call, r.mode, _slot(r)), {})
        agree: Set[str] = set()
        others: Dict[str, Set[str]] = defaultdict(set)
        for (freq, msg), rxs in heard.items():
            if abs(freq - r.frequency) > SAME_SIGNAL_HZ or not msg:
                continue
            if _agrees(mine, msg):
                agree |= rxs
            else:
                others[msg] |= rxs
        if len(agree) > 1 or not others:
            return ""
        msg, rxs = max(others.items(), key=lambda kv: (len(kv[1]), kv[0]))
        return f"{len(rxs)} receivers: {msg}" if len(rxs) >= 2 else ""

    def _note(self, r, call: str, grid: str, out: List[Outcome]) -> None:
        if not self.calls[call][grid].certain:
            return
        jump = self._jump(call, grid, _slot(r), lambda p: p.certain)
        if jump:
            self._flag(r, "two_places", jump, tuple(sorted((grid, jump[:4]))), out)
        if not self._fits_country(call, grid):
            self._flag(r, "grid_country",
                       f"{grid} is outside {self._country(call)}", grid, out)

    def _flag(self, r, reason: str, detail: str, key, out: List[Outcome]) -> None:
        k = (reason, _call(r), key)
        if self._now - self._flagged.get(k, -1e18) >= 86400:   # once a day
            self._flagged[k] = self._now
            out.append(Outcome(r, "flagged", reason, detail))

    # ── waiting ─────────────────────────────────────────────────────────

    def _confirmed_now(self, w: _Waiting, call: str) -> bool:
        if w.reason == "not_a_call":
            return False
        grid = grid4(w.row.grid)
        place = self.calls.get(call, {}).get(grid)
        if place is not None and place.confirmed:
            return True
        if w.reason != "first_hearing" or not self._known(call):
            return False
        # Known now, but from another grid: that does not vouch for this one.
        return not grid or not any(g and g != grid for g in self.calls[call])

    def _recheck(self, call: str, out: List[Outcome]) -> None:
        still = []
        for w in self._waiting[call]:
            if self._confirmed_now(w, call):
                out.append(Outcome(w.row, "released", w.reason, w.detail,
                                   int(self._now - w.since)))
            else:
                still.append(w)
        self._set_waiting(call, still)

    def _expire(self, out: List[Outcome]) -> None:
        for call in list(self._waiting):
            still = []
            for w in self._waiting[call]:
                waited = self._now - w.since
                if waited >= self.hold_sec:
                    out.append(Outcome(w.row, "withheld", w.reason, w.detail,
                                       int(waited)))
                else:
                    still.append(w)
            self._set_waiting(call, still)

    def _set_waiting(self, call: str, still: List[_Waiting]) -> None:
        if still:
            self._waiting[call] = still
        else:
            self._waiting.pop(call, None)

    def waiting(self, reason: Optional[str] = None) -> int:
        return sum(1 for ws in self._waiting.values() for w in ws
                   if reason in (None, w.reason))

    def close(self) -> List[Outcome]:
        out = [Outcome(w.row, "unresolved", w.reason, w.detail,
                       int(self._now - w.since))
               for ws in self._waiting.values() for w in ws]
        self._waiting.clear()
        return out

    def _prune(self) -> None:
        if self._now - self._pruned < 300:
            return
        self._pruned = self._now
        cut = self._now - SLOT_MEMORY_SEC
        self._slots = {k: v for k, v in self._slots.items() if k[2] >= cut}
        cut = self._now - self.history_sec
        for call in list(self.calls):
            places = {g: p for g, p in self.calls[call].items() if p.last >= cut}
            if places:
                self.calls[call] = places
            elif call not in self._waiting:
                del self.calls[call]
                self._entity.pop(call, None)
        self._flagged = {k: t for k, t in self._flagged.items()
                         if self._now - t < 86400}


# ── row helpers ─────────────────────────────────────────────────────────────

def _epoch(t: datetime) -> float:
    if t.tzinfo is None:                      # ClickHouse: naive means UTC
        return (t - datetime(1970, 1, 1)).total_seconds()
    return t.timestamp()


def _call(r) -> str:
    return r.tx_call.strip().upper().strip("<>")


def _slot(r) -> float:
    """Start of the transmission slot.  FT4 slots begin on half seconds and
    `time` holds whole ones, so round to the nearest slot."""
    n = JUDGED_MODES.get(r.mode, 15.0)
    return _round(_epoch(r.time), n)


def _round(t: float, n: float) -> float:
    return round(t / n) * n


def _plain(message: Optional[str]) -> str:
    return " ".join(_MARKS.sub("", message or "").split())


def _agrees(a: str, b: str) -> bool:
    """The same message, allowing a callsign one decoder could only show as
    <...> and the other had the hash for."""
    x, y = a.split(), b.split()
    return len(x) == len(y) and all(
        p == q or "<...>" in (p, q) or p.strip("<>") == q.strip("<>")
        for p, q in zip(x, y))
