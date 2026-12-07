"""What a station needs done, one line per action, for the board's "Needs
attention" column.

A station's drift report counts every way it differs from the newest blessed
release.  Most of those items, while a roll is under way, say only that the
station has not caught up yet, which the release column already shows; the
rest mix harmless local differences with faults that want fixing.  The board
wants to say what lags and how to catch it up, without clutter.

So actions() groups by the fix: every item that one command would clear goes
on one line, which names up to three of them and counts the rest.  The lines
are:

- the catch-up line, when the station's release is behind the newest blessed
  one ("catch up v3.95.6 to v3.96", fixed by `smd align --apply`);
- each fault, under its fix;
- a Proxmox host that differs from its VM (`pm-align --apply`).

Faults that share the catch-up command join its line.  What remains (overrides,
accepted strays, checkouts managed locally) counts as local differences: the
board gives the number and points at `smd align --report` on the station.

The page is public.  Fault details and fix text can hold paths and operator
prose, and stay private (board._public_alarm), so a line publishes only a fix
from a fixed set of command shapes, the item's kind and a subject of plain
token shape.  Anything else becomes "see smd align --report on the station".
"""
from __future__ import annotations

import re

APPLY = "smd align --apply"
PM_ALIGN = "pm-align --apply"
REPORT = "see smd align --report on the station"
NAMED = 3

_KINDS = ("source", "build", "unit", "override", "stray", "host")
# A component or unit name: no dot but one systemd suffix, no "@" or ":", so it
# cannot spell an address, a hostname, a user@host or a path.
_TOKEN = r"(?=.{1,64}$)[A-Za-z0-9][A-Za-z0-9_-]*(\.(service|timer|socket|path|target|mount))?"
_FIXES = (
    re.compile(r"smd align --apply( --install-missing| --allow-rollback)?"),
    re.compile(r"smd admin native-build --apply " + _TOKEN),
    re.compile(r"smd start " + _TOKEN),
    re.compile(r"pm-align --apply"),
)
_SUBJECT = re.compile(_TOKEN)
# Version states in which source drift only says the station is not on the newest release.
_LAG_STATES = ("behind", "ahead", "candidate")


def public_fix(fix) -> str:
    """The fix as published: a known command shape (a trailing "(...)" aside
    dropped), else REPORT."""
    if not isinstance(fix, str):
        return REPORT
    fix = fix.split(" (", 1)[0].strip()
    return fix if any(p.fullmatch(fix) for p in _FIXES) else REPORT


def _what(item: dict) -> str:
    kind = item.get("kind")
    kind = kind if kind in _KINDS else "item"
    subject = item.get("subject")
    if isinstance(subject, str) and _SUBJECT.fullmatch(subject):
        return "%s %s" % (kind, subject)
    return kind


def _count(counts, kind: str) -> int:
    try:
        return max(0, int((counts or {}).get(kind, {}).get("drift", 0)))
    except (AttributeError, TypeError, ValueError):
        return 0


def actions(release, version_state: str, latest, faults, counts, n_drift, *, baseline: str = "blessed"):
    """(lines, n_local) for one station.

    release: the station's aligned release; version_state: release.version_state's
    word; latest: the newest blessed tag; faults: the report's fault dicts;
    counts: the report's counts_json ({kind: {severity: n}}), {} when unknown;
    n_drift: the report's drift count, None when the station never reported.
    baseline: the report's baseline ("blessed" | "candidate" | "none").

    Each line: {"fix", "what" (up to NAMED names), "more" (names left out),
    "fault" (any fault on the line)}."""
    if n_drift is None:
        return [], None
    groups: dict[str, dict] = {}
    names: dict[str, list] = {}

    def add(fix, what, is_fault):
        g = groups.setdefault(fix, {"fix": fix, "fault": False})
        g["fault"] = g["fault"] or is_fault
        names.setdefault(fix, []).append(what)

    n_source = _count(counts, "source")
    source_is_lag = version_state in _LAG_STATES
    if version_state == "behind" and release and latest:
        add(APPLY, "catch up %s to %s" % (release, latest), False)
    elif not source_is_lag and baseline != "blessed" and n_source:
        # A candidate record at (or below) the blessed tag, or no record at all:
        # the checkouts differ from the blessed pins, but the counts cannot say
        # which way, so a plain align or one with --allow-rollback.  The report says.
        source_is_lag = True
        add(REPORT, "%d component%s from %s" % (
            n_source, " differs" if n_source == 1 else "s differ",
            "blessed " + latest if latest else "the release"), False)
    for it in faults or ():
        if isinstance(it, dict):
            add(public_fix(it.get("fix")), _what(it), True)
    n_host = _count(counts, "host")
    if n_host:
        add(PM_ALIGN, "Proxmox host differs from its VM", False)

    lines = []
    for fix, g in groups.items():
        what = names[fix]
        lines.append({"fix": fix, "what": what[:NAMED], "more": max(0, len(what) - NAMED),
                      "fault": g["fault"]})

    n_local = int(n_drift) - n_host
    if source_is_lag:
        n_local -= n_source
    return lines, max(0, n_local)
