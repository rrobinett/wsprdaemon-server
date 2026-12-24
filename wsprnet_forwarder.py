#!/usr/bin/env python3
"""wsprnet.org forwarder — post a station's WSPR spots on its behalf.

Runs on each wd{10,20,30}.  Polls `wsprdaemon.spots` for rows a station
asked us to forward, collapses multi-receiver duplicates, renders
wsprnet.org MEPT lines and POSTs them to /meptspots.php.  Only the
elected leader actually posts (forward_election.py: both gateways'
electors, wd30 > wd20 > wd10); the others idle but keep their watermark
fresh, and a promoted server starts from its predecessor's posted point.  Mirrors
`pskreporter_forwarder.py` in every structural respect.

WHY THIS EXISTS, AND WHY IT SAVES MORE THAN IT LOOKS

A station today sends its WSPR spots TWICE: once inside the .tbz to the
WD servers, and again, separately, to wsprnet.org.  Same observations,
two connections, two formats, two transmissions.  For a site on a
metered or high-latency link the second copy is pure waste.

Everything a MEPT line needs is already in the extended row:

    date,time <- time          sync <- sync_quality    snr   <- snr
    dt        <- dt            freq <- frequency_mhz   call  <- tx_sign
    grid      <- tx_loc        pwr  <- power           drift <- drift
    ntype     <- code

So the wsprnet submission is DERIVABLE from data the server already
holds.  The station stops computing it, stops formatting it, stops
opening a connection for it, and stops sending it.  The duplicate copy
is not compressed -- it ceases to exist.

⛔ THE EXTENDED ROWS ARE NEVER DEDUPLICATED, AND THAT IS NOT AN OVERSIGHT.
A site running several receivers records each receiver's own view of the
same transmission, and that per-receiver detail IS the science -- it is
why `wsprdaemon.spots` exists as something richer than wsprnet.  Only
the DERIVED wsprnet product is collapsed, at the moment of posting.  One
transmission, two products, each built where it is needed.

⛔ DEDUP KEY MUST MATCH THE CLIENT'S.  hs_uploader's
`dedup_records_for_wsprnet` keys on (date, time, callsign, freq rounded
to 1e-4 MHz) and keeps the largest SNR, so that the producer-side audit
and the transport agree on counts.  This file reimplements that key
EXACTLY, because a server that deduped differently would post a
different set than the station's own audit expects and nobody could
reconcile the two.  Change one, change both.
"""
from __future__ import annotations

import argparse
import logging
import os
import re
import signal
import socket
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger("wsprnet_forwarder")

VERSION = "1.5.0"

sys.path.insert(0, str(Path(__file__).resolve().parent))
import forward_election as fe  # noqa: E402
import forward_cursor as fc  # noqa: E402

SERVICE = "wsprnet"
DEFAULT_WATERMARK_PATH = Path("/var/lib/wsprdaemon/wsprnet_forwarder/watermark")
DEFAULT_REPORTERS_PATH = Path("/etc/wsprdaemon/wsprnet_reporters.json")
DEFAULT_DB_HOST = "localhost"
DEFAULT_DB_NATIVE_PORT = 9000
DEFAULT_POLL_SEC = 30
DEFAULT_LEADER_POLL_SEC = 60
# ⛔ wsprnet is SLOW, and its own reply measures it: "Processing took 9033
# milliseconds" for 101 spots — about 89 ms per spot, so a full
# MAX_SPOTS_PER_UPLOAD upload is ~90 s of work on their side.  A timeout
# shorter than that does NOT fail safe: wsprnet ingests the spots anyway,
# we never see the reply, the watermark is held, and the next pass
# re-posts a batch wsprnet already has.  The backlog then grows, the next
# POST is bigger and times out sooner — self-reinforcing.  wd30 spent
# 2026-10-27 doing exactly that, at 4.3x the traffic for zero extra spots.
# Keep at least 2x the measured worst case (test_the_timeout_must_outlast_
# wsprnets_OWN_measured_processing_rate pins it).
#
# ⛔ 2026-11-13: wsprnet got far slower than that — 255 s for 123 spots from
# K9TRV-5 (2.1 s per spot), 157 s for 54 — and the 180 s timeout fired 353
# times in 24 h on 999-spot posts.  Each timeout held the watermark while
# wsprnet often went on recording, the next pass re-posted, and overlapping
# requests put ~0.3 % duplicates on wsprnet while the backlog grew to 2-3 h.
# So: post DEFAULT_MAX_PER_UPLOAD (250) at a time, wait up to 600 s, and after
# any failure hold off RETRY_HOLDOFF_SEC before posting again (run_loop).
# test_a_CHUNK_finishes_inside_the_timeout_at_wsprnets_SLOWEST_measured_rate
# pins the chunk/timeout pair to that measurement.
DEFAULT_HTTP_TIMEOUT = 600
RETRY_HOLDOFF_SEC = 300
DEFAULT_URL = "http://wsprnet.org/meptspots.php"
DEFAULT_COLD_START_MINUTES = 5

# wsprnet.org's documented per-transaction cap, matching
# wd-upload-wsprnet's MAX_SPOTS and hs_uploader's MAX_SPOTS_PER_UPLOAD.
# Larger uploads are silently truncated by the far end, which is the
# worst possible failure: it looks like success.
MAX_SPOTS_PER_UPLOAD = 999
# What we actually post per transaction: well under the cap, so one upload
# finishes inside DEFAULT_HTTP_TIMEOUT even when wsprnet is at its slowest
# (see DEFAULT_HTTP_TIMEOUT).  A smaller transaction also means a failure
# re-posts 250 spots, not 999.  Same figure as WD's client (8a48999).
DEFAULT_MAX_PER_UPLOAD = 250
# ⚡ HOW MANY REPORTERS POST AT ONCE.  Measured on wd30 2026-11-19: a
# 250-spot POST takes ~40 s, against a 30 ms round trip — all of it
# wsprnet's own per-spot processing (~160 ms/spot).  Posted one reporter
# after another that caps the forwarder at ~22k spots/h, while proxied
# stations were already sending 15-23k/h and growing as sigmond sites
# move over: the watermark fell 5 h behind.  Before proxying, every one of
# these stations posted to wsprnet ON ITS OWN, concurrently, so posting
# reporters side by side asks of wsprnet only what the stations did.
# Each reporter's chunks stay serial (see _post_group).
DEFAULT_PARALLEL_POSTS = 8
# Sized against the batching window below: one 5-minute window across this
# fleet is ~8,000 rows (2.3 M WSPR spots/day), so a 2,000-row cap would have
# meant four passes per window and a forwarder that falls permanently behind
# the moment the fleet grows.
DEFAULT_BATCH = 20000         # rows pulled per fetch, before dedup

# ⚡ HOW OFTEN WE ACTUALLY POST, as opposed to how often we look.
#
# Measured on this fleet 2026-10-27: a wsprnet transaction costs ~1.5 kB of
# connection setup over plain HTTP and ~8.9 kB over HTTPS, against 74 B per
# spot.  Posting once per 2-minute cycle, as the stations do, means 79 % of a
# small site's upload is overhead — and it means this proxy posts exactly as
# OFTEN as the 85 clients it replaced, so the fleet-wide saving comes only
# from skipping TLS and would vanish the day we enable it.  Batching several
# cycles into one transaction is the saving that does not depend on that:
# 683.7 -> 179.6 MB/day fleet-wide at this interval.
#
# The cost is latency: a spot reaches wsprnet up to this long after its
# cycle.  wsprnet stores the spot's OWN timestamp, so nothing is distorted
# by the delay — only its appearance is later.  Set 0 to post every poll.
DEFAULT_POST_INTERVAL_SEC = 300

# ⚡ HOW LONG A ROW WAITS FOR ITS SIBLINGS.  A site whose receivers are
# decoded on DIFFERENT hosts sends one spot's reports in different tars,
# which reach us at different times.  Measured on wd30 2026-12-03 for the
# KFS merge (four receivers, three hosts): KFS/OMNI's rows land ~148 s after
# the cycle, the other three's ~210 s -- a 63 s spread.  Before 1.3.0 a
# fetch that fell inside that gap posted OMNI's report ALONE, and the
# better report that arrived a minute later was skipped as "already on
# wsprnet": 3,812 of 44,579 KFS spots (8.6 %) went to wsprnet with a lower
# SNR than KFS had measured, by up to 45 dB.  First arrival won, not best.
#
# The fix has two halves, both in `pool_with_siblings`:
#   * fetch only rows ingested at least this long ago, then pull their
#     siblings that arrived SINCE that cutoff into the best-SNR pick, so a
#     report up to this late still wins if it is better;
#   * drop a row whose sibling was already handled by an EARLIER pass, so
#     a late report never posts the same spot a second time.
# Must exceed the arrival spread between one site's hosts.  The cost is
# latency only -- wsprnet stores the spot's own time.  0 restores 1.2.0
# behaviour exactly: no delay, no sibling query.
DEFAULT_SETTLE_SEC = 120
DEFAULT_CATCHUP_AFTER_SEC = 1800
DEFAULT_BACKLOG_BATCH = 5000

# Byte-identical to wd-upload-wsprnet and hs_uploader.transports.wsprnet.
_BOUNDARY = b"--------WD4MeptBoundary"
_CRLF = b"\r\n"
_HASH_UNRESOLVED = "<...>"

_STOP = False


def _install_signal_handlers() -> None:
    def _handle(signum, frame):
        global _STOP
        _STOP = True
        logger.info("signal %s received → shutdown requested", signum)
    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)


# ── Leader source ───────────────────────────────────────────────────────────

@dataclass
class LeaderState:
    elected: Optional[str] = None
    last_fetch: float = 0.0
    last_error: Optional[str] = None
    vote: fe.Vote = field(default_factory=fe.Vote)


def fetch_documents(urls: List[str], *, timeout: float = DEFAULT_HTTP_TIMEOUT) -> List[dict]:
    """Every reachable, fresh elector document (forward_election.py)."""
    return fe.fetch_documents(urls, now=time.time(), timeout=timeout,
                              log=logger.warning)


def is_self_leader(state: LeaderState, *, this_host: str,
                   pin: Optional[str] = None) -> bool:
    """Are we the elected leader?

    ⛔ NO LEADER INFORMATION MEANS NOT LEADER.  Losing contact with the
    elector is precisely when we must not have three servers each
    deciding they are in charge: wsprnet would get every spot three
    times, from three addresses, and no amount of its own dedup makes
    that a defensible thing to have done.
    """
    if pin is not None:
        return pin.strip().lower() == this_host.lower()
    if state.elected is None:
        return False
    return state.elected.lower() == this_host.lower()


# ── Watermark persistence ────────────────────────────────────────────────────

def read_watermark(path: Path) -> Optional[datetime]:
    try:
        raw = path.read_text().strip()
    except (FileNotFoundError, IsADirectoryError):
        return None
    except OSError as exc:
        logger.warning("watermark read failed (%s); cold-starting", exc)
        return None
    if not raw:
        return None
    try:
        ts = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        logger.warning("watermark not ISO 8601 (%r); cold-starting", raw)
        return None
    return (ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def write_watermark(path: Path, ts: datetime) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(ts.astimezone(timezone.utc).isoformat() + "\n")
    tmp.replace(path)


# ── Rows ─────────────────────────────────────────────────────────────────────

@dataclass
class SpotRow:
    """One wsprdaemon.spots row, normalised for the forwarder hot path."""
    time: datetime
    ingested_at: datetime
    rx_sign: str
    rx_loc: str
    rx_id: str
    tx_sign: str
    tx_loc: str
    frequency_mhz: float
    snr: Optional[float]
    drift: Optional[int]
    power: Optional[int]
    sync_quality: Optional[float]
    dt: Optional[float]
    code: Optional[int]
    version: Optional[str] = None


SELECT_COLUMNS = ("time, ingested_at, rx_sign, rx_loc, rx_id, tx_sign, tx_loc, "
                  "frequency_mhz, snr, drift, power, sync_quality, dt, code, "
                  "version")


def fetch_pending(ch_client, *, since: datetime, batch_size: int,
                  until: Optional[datetime] = None, desc: bool = False,
                  db: str = "wsprdaemon", table: str = "spots") -> List[SpotRow]:
    """Rows newer than ``since`` that a station asked us to forward.

    The selector is `proxy_upload = 1`.  That column already exists and
    is already populated end to end — the WsprDaemon client sets field
    33 of the enhanced spot line, and the server parses it — so nothing
    here needs a schema migration, and a station that has not opted in
    is invisible to this query.

    `until`, when given, also bounds ingested_at from above (the settle
    cutoff, see DEFAULT_SETTLE_SEC).  The watermark still only ever moves
    to the newest row FETCHED, so rows past `until` are not skipped: the
    next pass's `since` is below them.

    `desc` reads newest first: the backlog's order (forward_cursor.py).
    Callers pass the result through forward_cursor.trim_group before
    moving a cursor over it.
    """
    order = ("ORDER BY ingested_at DESC, time DESC, rx_sign, frequency_mhz "
             if desc else "ORDER BY ingested_at, time, rx_sign, frequency_mhz ")
    sql = (
        f"SELECT {SELECT_COLUMNS} FROM {db}.{table} "
        f"WHERE proxy_upload = 1 AND ingested_at > %(since)s "
        + ("AND ingested_at <= %(until)s " if until is not None else "")
        + order + "LIMIT %(lim)s"
    )
    params = {"since": since, "lim": batch_size}
    if until is not None:
        params["until"] = until
    return _to_spot_rows(ch_client.execute(sql, params))


def fetch_siblings(ch_client, rows: List[SpotRow], *, since: datetime,
                   until: datetime, db: str = "wsprdaemon",
                   table: str = "spots") -> List[SpotRow]:
    """Opted-in rows from the same minutes as `rows` but OUTSIDE their window.

    Two kinds come back, told apart by ingested_at:
      * `<= since`: an earlier pass already handled them;
      * `>  until`: they arrived after this pass's settle cutoff.
    `pool_with_siblings` uses the first to avoid posting a spot twice and
    the second to let a late, better report win.  No rx_sign filter: a
    merged site's receivers carry different rx_signs (KFS/NW, KFS/OMNI) and
    only `reporter_for` knows they post as one.
    """
    times = sorted({r.time for r in rows})
    if not times:
        return []
    sql = (
        f"SELECT {SELECT_COLUMNS} FROM {db}.{table} "
        f"WHERE proxy_upload = 1 AND time IN %(times)s "
        f"AND (ingested_at <= %(since)s OR ingested_at > %(until)s) "
        f"ORDER BY ingested_at, time, rx_sign, frequency_mhz"
    )
    return _to_spot_rows(ch_client.execute(
        sql, {"times": tuple(times), "since": since, "until": until}))


def _to_spot_rows(result) -> List[SpotRow]:
    out: List[SpotRow] = []
    for r in result:
        (t, ing, rxs, rxl, rxid, txs, txl, fmhz,
         snr, drift, power, sync, dt, code, ver) = r
        if not txs or not rxs:
            continue
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
        if ing.tzinfo is None:
            ing = ing.replace(tzinfo=timezone.utc)
        out.append(SpotRow(
            time=t, ingested_at=ing,
            rx_sign=str(rxs), rx_loc=str(rxl or ""), rx_id=str(rxid or ""),
            tx_sign=str(txs).strip(), tx_loc=str(txl or "").strip(),
            frequency_mhz=float(fmhz or 0.0),
            snr=float(snr) if snr is not None else None,
            drift=int(drift) if drift is not None else None,
            power=int(power) if power is not None else None,
            sync_quality=float(sync) if sync is not None else None,
            dt=float(dt) if dt is not None else None,
            code=int(code) if code is not None else None,
            version=str(ver) if ver else None,
        ))
    return out


# ── Dedup: collapse multi-receiver views of ONE transmission ────────────────

def dedup_for_wsprnet(rows: List[SpotRow]) -> List[SpotRow]:
    """One row per (date, time, callsign, freq@1e-4 MHz), best SNR wins.

    ⛔⛔ CALL THIS WITH ONE REPORTER'S ROWS ONLY.  The key carries no
    receiver identity, because on a station there is only one reporter and
    the duplicates being collapsed are its own receivers hearing one
    transmission.  Hand it a mixed batch — which is ALL this server ever
    reads from `wsprdaemon.spots` — and the first site to hear a
    transmission silences every other site's independent report of it.
    Measured on wd30, 2026-10-27: 2,752 real rows from 55 sites in one
    4-minute window collapsed to 388, an 86 % loss of exactly the
    multi-receiver coverage the network exists to produce, and wsprnet
    would have shown one receiver per transmission for the whole
    proxied fleet.  `forward_rows` therefore groups FIRST and dedups
    inside each group.

    ⛔ THIS KEY IS A SHARED CONTRACT, NOT A LOCAL CHOICE.  It is the key
    hs_uploader.transports.wsprnet.dedup_records_for_wsprnet uses, so the
    station's own audit and this server's posting agree on how many spots
    a cycle should yield.  Dedup differently here and the two counts
    diverge with no way to tell which is right.

    The quantisation is deliberate in both directions: 1e-4 MHz (~100 Hz)
    is finer than WSPR's bandwidth, so two transmitters genuinely on
    different carriers stay distinct; and coarser than wsprd's float
    output, so one transmitter seen by two receivers with negligible
    drift collapses to one spot.

    Ties on SNR keep the FIRST row seen, matching the audit table's
    INSERT-OR-IGNORE first-write-wins semantics.
    """
    best: Dict[Tuple, Tuple[int, SpotRow, float]] = {}
    passthrough: List[Tuple[int, SpotRow]] = []
    for pos, row in enumerate(rows):
        key = _dedup_key(row)
        if key is None:
            passthrough.append((pos, row))
            continue
        snr = row.snr if row.snr is not None else float("-inf")
        prev = best.get(key)
        if prev is None or snr > prev[2]:
            best[key] = (prev[0] if prev else pos, row, snr)
    merged = [(p, r) for (p, r, _s) in best.values()] + passthrough
    merged.sort(key=lambda pr: pr[0])
    return [r for _p, r in merged]


def _dedup_key(row: SpotRow) -> Optional[Tuple]:
    """dedup_for_wsprnet's key, or None for a row it passes through."""
    if not row.tx_sign or not row.frequency_mhz:
        return None
    return (row.time.strftime("%y%m%d"), row.time.strftime("%H%M"),
            row.tx_sign, round(row.frequency_mhz, 4))


def pool_with_siblings(rows: List[SpotRow], siblings: List[SpotRow], *,
                       since: datetime, overrides: Dict[str, Dict[str, str]]
                       ) -> Tuple[List[SpotRow], int, int]:
    """Make one spot's reports meet, whichever pass each arrived in.

    `rows` is this pass's fetch; `siblings` is what `fetch_siblings` found
    for the same minutes outside it.  "Same spot" is the key forward_rows
    itself dedups on: the reporter identity (call, grid) plus
    dedup_for_wsprnet's key.  Version is NOT part of it: receivers merged
    under one call may run different software, and their reports of one
    transmission are still one spot (see group_by_identity).
    Returns (rows to forward, dropped, late).

    * A row whose spot an EARLIER pass already handled (a sibling with
      ingested_at <= since) is dropped.  It arrived too late to win, and
      posting it would put the spot on wsprnet twice.
    * A sibling that arrived AFTER the cutoff joins the pool for a spot
      this pass is posting, so forward_rows' best-SNR pick sees it.  It
      goes after every fetched row, so a tie keeps the fetched one, and it
      carries the ingested_at of the fetched row it competes with: the
      watermark and the duplicate-cutoff point must stay inside this
      pass's window.  The next pass fetches it for real and drops it by
      the first rule.
    * A late sibling of a spot not in this pass waits for its own pass.
    """
    def ident(row):
        call, grid = reporter_for(row, overrides)
        key = _dedup_key(row)
        return None if key is None else (call, grid, key)

    done = set()
    late: Dict[Tuple, List[SpotRow]] = {}
    for s in siblings:
        k = ident(s)
        if k is None:
            continue
        if s.ingested_at <= since:
            done.add(k)
        else:
            late.setdefault(k, []).append(s)

    kept: List[SpotRow] = []
    anchor: Dict[Tuple, datetime] = {}
    dropped = 0
    for r in rows:
        k = ident(r)
        if k is not None and k in done:
            dropped += 1
            continue
        kept.append(r)
        if k is not None:
            anchor.setdefault(k, r.ingested_at)

    extra = [replace(s, ingested_at=anchor[k])
             for k, group in late.items() if k in anchor for s in group]
    return kept + extra, dropped, len(extra)


# ── MEPT rendering ───────────────────────────────────────────────────────────

# wsprdaemon.spots `code` (the station's pkt_mode) -> wsprnet's MEPT mode
# column.  The scales agree for WSPR-2 and FST4W-120 only: wsprdaemon numbers
# FST4W by period in minutes plus one, wsprnet by the period.  Same table as
# hs_uploader.wspr_modes.  A code not listed passes through as WSPR.
_WD_TO_WSPRNET_MODE = {2: 2, 3: 3, 6: 5, 16: 15, 31: 30}


def row_to_mept(row: SpotRow) -> Optional[str]:
    """One wsprnet.org MEPT line, byte-compatible with wd-upload-wsprnet.

        "%-6s %4s %5.2f %3d %5.2f %12.7f %-14s %-6s %2d %2d %4d"
        date   time sync  snr  dt    freq       call   grid pwr drift ntype

    "<...>" is wsprd's placeholder for a hash callsign it could NOT
    resolve; posting it would attribute a reception to a station nobody
    can identify, so it is dropped.  An angle-bracketed RESOLVED
    callsign passes through — wsprnet accepts those and strips the
    brackets itself.
    """
    call = (row.tx_sign or "").strip()
    if not call or call == _HASH_UNRESOLVED:
        return None
    if not row.frequency_mhz:
        return None
    code = row.code if row.code is not None else 0
    head = (row.time.strftime("%y%m%d"), row.time.strftime("%H%M"),
            row.sync_quality if row.sync_quality is not None else 0.0)
    tail = (row.dt if row.dt is not None else 0.0, row.frequency_mhz, call,
            (row.tx_loc or "").strip(),
            row.power if row.power is not None else 0)
    snr = row.snr if row.snr is not None else 0
    ntype = _WD_TO_WSPRNET_MODE.get(code)
    if ntype is None or ntype == 2:
        return "%-6s %4s %5.2f %3d %5.2f %12.7f %-14s %-6s %2d %2d %4d" % (
            *head, int(round(snr)), *tail,
            row.drift if row.drift is not None else 0, code)
    # wd-decode's F-mode line: SNR %3.0f, drift written as 0.
    return "%-6s %4s %5.1f %3.0f %5.2f %12.7f %-14s %-6s %2d  0 %4d" % (
        *head, float(snr), *tail, ntype)


def build_multipart(*, version: str, call: str, grid: str,
                    allmept: bytes) -> bytes:
    """The multipart/form-data body wd-upload-wsprnet sends, byte for byte."""
    def text_field(name: str, value: str) -> bytes:
        return (b"--" + _BOUNDARY + _CRLF
                + b'Content-Disposition: form-data; name="' + name.encode() + b'"'
                + _CRLF + _CRLF + value.encode("utf-8") + _CRLF)
    return (text_field("version", version)
            + text_field("call", call)
            + text_field("grid", grid)
            + b"--" + _BOUNDARY + _CRLF
            + b'Content-Disposition: form-data; name="allmept"; '
            + b'filename="spots.txt"' + _CRLF
            + b"Content-Type: text/plain" + _CRLF + _CRLF
            + allmept + _CRLF
            + b"--" + _BOUNDARY + b"--" + _CRLF)


# ── Reporter identity ────────────────────────────────────────────────────────

WSPRNET_VERSION_UNKNOWN = "WD_unknown"


def wsprnet_version(row: SpotRow) -> str:
    """The software version wsprnet is told produced this spot.

    ⛔ THE STATION'S VERSION, NEVER THIS FORWARDER'S.  wsprnet uses this
    field for software-population statistics, and a station that moves to
    server-side posting must not silently start reporting as something
    else — every proxied site would collapse into one bogus version and
    the real spread across the fleet would disappear from wsprnet's view.
    wsprdaemon stations send `WD_<version>`, and the version each tar
    declared is already stored per row, so we reproduce exactly what the
    station itself would have sent.

    A station that DECLARES its software (CLIENT_SOFTWARE in
    uploads_config.txt; SigMonD since spot-software-name-sigmond) has its
    rows stored as `<name>_<version>` at ingest (`declared_spot_version`),
    and that string goes out as it stands: `SigMonD_3.99`, which is what
    hs-uploader on that station posts directly too.  Only such a stored
    value passes through; a bare version, or one that already begins
    `WD_`, gets the `WD_` prefix exactly as before.

    ⚠ Unknown is reported as unknown, not guessed.  Filling in a
    plausible "4.0" would be a false claim about someone else's software.
    In practice opting in requires an hs-uploader that always declares a
    version, so a missing one means something upstream changed.
    """
    v = (row.version or "").strip()
    if not v:
        return WSPRNET_VERSION_UNKNOWN
    if _DECLARED_VERSION_RE.match(v) and not v.startswith("WD_"):
        return v
    return f"WD_{v}"


# `<name>_<version>` as ingest stores a declared software: a name that
# starts with a letter, then a version that starts with a digit.  A bare
# wsprdaemon version ("3.3.1", "4.0") starts with a digit and never matches.
_DECLARED_VERSION_RE = re.compile(r"^[A-Za-z][A-Za-z0-9-]{0,15}_[0-9][0-9A-Za-z.+-]{0,15}$")


def reporter_key(row: SpotRow) -> str:
    """The precise key naming ONE receiver: `<rx_sign>/<rx_id>`.

    ⛔ rx_id ALONE IS NOT A KEY.  It is a receiver name local to its
    station — `KA9Q_DXE`, `rx888-1` — so two unrelated sites routinely
    carry the same one, and an override filed under a bare rx_id would
    silently reassign another operator's spots to this site's callsign.
    Always qualify it with the rx_sign.
    """
    return f"{row.rx_sign}/{row.rx_id}"


def reporter_for(row: SpotRow, overrides: Dict[str, Dict[str, str]]
                 ) -> Tuple[str, str]:
    """The (call, grid) this site posts to wsprnet UNDER.

    ⛔ NOT ALWAYS THE SPOT'S rx_sign.  An operator running several
    receivers may report them to wsprnet under ONE identity, which can
    differ from any individual receiver's call.  That mapping is the one
    thing a MEPT line cannot be derived from the extended row, so it is
    carried per receiver rather than guessed.

    Default — and correct for every single-receiver site — is the row's
    own rx_sign/rx_loc.  Lookup is by `<rx_sign>/<rx_id>` first (one
    receiver) then `<rx_sign>` (every receiver at that site).
    """
    for key in (reporter_key(row), row.rx_sign):
        if key and key in overrides:
            o = overrides[key]
            return (o.get("call") or row.rx_sign, o.get("grid") or row.rx_loc)
    return (row.rx_sign, row.rx_loc)


def group_by_reporter(rows: List[SpotRow], overrides: Dict[str, Dict[str, str]]
                      ) -> Dict[Tuple[str, str, str], List[SpotRow]]:
    """Rows bucketed by (call, grid, version) — one POST each.

    call, grid AND version are all multipart FORM fields, not per-line
    fields, so two rows that disagree on any of them cannot share a
    transaction without one of them being misreported.  Two reporters in
    one POST misattributes the spots; two versions in one POST tells
    wsprnet the wrong software produced half of them.

    ⛔ SPLIT ONLY AFTER DEDUP.  This buckets rows for POSTing; it must
    never decide which rows are the same spot.  A merged site's receivers
    can run different software (KPH, KFS: one host on SigMonD, another
    still on wsprdaemon 4.0), and deduping inside these buckets posted
    every spot they both heard twice under one call -- wsprnet keeps both,
    because the version field differs.  forward_rows dedups per
    group_by_identity first and buckets the survivors here.
    """
    out: Dict[Tuple[str, str, str], List[SpotRow]] = {}
    for row in rows:
        call, grid = reporter_for(row, overrides)
        out.setdefault((call, grid, wsprnet_version(row)), []).append(row)
    return out


def group_by_identity(rows: List[SpotRow], overrides: Dict[str, Dict[str, str]]
                      ) -> Dict[Tuple[str, str], List[SpotRow]]:
    """Rows bucketed by the (call, grid) they post under -- the DEDUP unit.

    One wsprnet reporter is one identity, whatever software each of its
    receivers runs.  2026-12-24: KPH1 declared SigMonD while KPH2 still
    sent wsprdaemon 4.0; grouped by version, both merged into "KPH" and
    each posted its own copy of every spot they shared (4,974 duplicates
    in one day on wspr.rocks).  Before any receiver declared its software
    every copy said WD_4.0 and wsprnet discarded the second as an exact
    duplicate, which hid the defect.
    """
    out: Dict[Tuple[str, str], List[SpotRow]] = {}
    for row in rows:
        out.setdefault(reporter_for(row, overrides), []).append(row)
    return out


def load_reporter_overrides(path: Path) -> Dict[str, Dict[str, str]]:
    """Per-site wsprnet identities, or {} when the file is absent.

    Absent is the normal case and must not be an error: every
    single-receiver site is handled correctly by the rx_sign default.
    A BROKEN file, though, is different from an absent one — it means
    someone intended an override and we would silently post under the
    wrong callsign.  That logs at ERROR and the overrides are empty, so
    the failure is loud rather than wrong-and-quiet.
    """
    import json
    try:
        raw = json.loads(path.read_text())
    except FileNotFoundError:
        return {}
    except Exception as exc:                        # noqa: BLE001
        logger.error("reporter overrides %s unreadable (%s) — posting under "
                     "each spot's own rx_sign", path, exc)
        return {}
    if not isinstance(raw, dict):
        logger.error("reporter overrides %s is not an object — ignoring", path)
        return {}
    return {k: v for k, v in raw.items() if isinstance(v, dict)}


def load_declared_identities(ch_client, *, db: str = "wsprdaemon",
                             table: str = "wsprnet_reporter"
                             ) -> Dict[str, Dict[str, str]]:
    """Identities STATIONS declared, via `routing.json` at ingest.

    This is the normal path: the operator of a station knows which
    callsign it reports under, and says so once in routing.json; the
    server records it here.  `load_reporter_overrides` stays as the
    server operator's manual escape hatch and is layered ON TOP, because
    a wd admin fixing a misattribution at 02:00 must not be undone by
    the next tar from the station that caused it.

    A query failure returns {} rather than raising: the fallback is each
    row's own rx_sign, which is right for every single-receiver site, so
    the degraded behaviour is correct for most sites and merely wrong in
    the way it was before anyone declared anything.
    """
    sql = (f"SELECT `key`, argMax(`call`, updated_at), "
           f"argMax(grid, updated_at) FROM {db}.{table} GROUP BY `key`")
    try:
        rows = ch_client.execute(sql)
    except Exception as exc:                        # noqa: BLE001
        logger.warning("declared identities unreadable (%s) — posting under "
                       "each spot's own rx_sign", exc)
        return {}
    out: Dict[str, Dict[str, str]] = {}
    for key, call, grid in rows:
        if key and call:
            out[str(key)] = {"call": str(call), "grid": str(grid or "")}
    return out


# ── Skip what wsprnet already holds (wspr.rx) ────────────────────────────────
#
# ⚡ WHY: a POST that times out on OUR side is usually ingested on wsprnet's
# anyway.  The watermark then (correctly) holds, and every later pass
# re-posts those rows.  wsprnet reads 100, finds 100 duplicates, hits its
# cutoff, and the cursor creeps forward by 100 rows per window.  Measured
# on wd30 2026-10-30: 9,005 pending rows, 4,102 already on wsprnet, about
# 7 hours to drain at one window per 5 minutes.  wd30 scrapes wsprnet's
# own public record into wspr.rx, so the forwarder can ask before posting.
#
# ⛔ THE FILTER IS A SAVING, NEVER A GATE.  If the lookup fails, the batch
# goes out unfiltered, exactly as before.  If the scraper lags, a spot just
# posted is not found yet and is posted again, as before.  Both cost only
# a missed saving.  The only way to LOSE a spot is a false match, so the
# key is exact and errs towards "not found".

# How far wspr.rx's `frequency` may sit from ours and still count as the same
# spot.  wsprnet keeps 6 decimals of MHz (1 Hz) and the scraper truncates
# int(mhz * 1e6), so a spot we posted as 14.0971234 comes back as 14097123
# or 14097122.  10 Hz covers that with margin, stays far below the 100 Hz
# dedup quantum, and keeps every band apart.
WSPR_RX_FREQ_TOLERANCE_HZ = 10


def _minute_epoch(t: datetime) -> int:
    """The spot's time as wsprnet stores it: the MEPT line's YYMMDD HHMM."""
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return int(t.replace(second=0, microsecond=0).timestamp())


class WsprRxLookup:
    """Which of a batch's spots wsprnet already holds, per wspr.rx.

    The match key is (reporter call, tx_sign, minute, frequency ±10 Hz):

    * reporter call -- the `call` FORM FIELD we post under (after any
      override), because that is what wsprnet stores as Reporter.  The
      row's own rx_sign would look under a name wsprnet never saw.
    * tx_sign -- compared VERBATIM.  The scraper stores wsprnet's Reporter
      and CallSign as given, with no upper() and no suffix strip, so any
      normalisation here could only manufacture matches.  A bracketed
      "<CALL>" never matches, since wsprnet strips the brackets; that
      costs a duplicate, never a spot.
    * minute -- the YYMMDD HHMM the MEPT line carried, compared as epoch
      seconds so neither side's timezone setting can shift it.
    * frequency -- stands in for band.  wspr.rx's `band` is wsprnet's own
      code and wsprdaemon.spots' is metres, with no shared mapping in this
      repo; a 10 Hz window is tighter than any band and implies it.

    The query uses wspr.rx's sorting key prefix (rx_sign IN ...) and its
    partition column (time BETWEEN the batch's own first and last minute),
    so it reads only those reporters' granules in those months.

    A failure returns None and warns once per failure streak; the caller
    then posts unfiltered.
    """

    def __init__(self, ch_client, *, db: str = "wspr", table: str = "rx",
                 tolerance_hz: int = WSPR_RX_FREQ_TOLERANCE_HZ):
        self.ch = ch_client
        self.db, self.table = db, table
        self.tolerance_hz = tolerance_hz
        self.failing = False

    def __call__(self, probes: List[Tuple[str, SpotRow]]
                 ) -> Optional[List[bool]]:
        if not probes:
            return []
        minutes = [_minute_epoch(r.time) for _c, r in probes]
        sql = (f"SELECT rx_sign, tx_sign, toUnixTimestamp(time), frequency "
               f"FROM {self.db}.{self.table} "
               f"WHERE rx_sign IN %(calls)s "
               f"AND time BETWEEN toDateTime(%(t0)s) AND toDateTime(%(t1)s)")
        params = {"calls": tuple(sorted({c for c, _r in probes})),
                  "t0": min(minutes), "t1": max(minutes)}
        try:
            held: Dict[Tuple[str, str, int], List[int]] = {}
            for rxs, txs, epoch, freq in self.ch.execute(sql, params):
                held.setdefault((str(rxs), str(txs), int(epoch)),
                                []).append(int(freq))
        except Exception as exc:                    # noqa: BLE001
            if not self.failing:
                logger.warning("wspr.rx lookup failed (%s) — posting every "
                               "batch unfiltered until it recovers", exc)
            self.failing = True
            return None
        if self.failing:
            logger.info("wspr.rx lookup recovered — skipping spots wsprnet "
                        "already holds again")
            self.failing = False
        out = []
        for (call, row), minute in zip(probes, minutes):
            hz = round(row.frequency_mhz * 1e6)
            out.append(any(abs(f - hz) <= self.tolerance_hz
                           for f in held.get((call, row.tx_sign, minute), ())))
        return out


# ── Posting ──────────────────────────────────────────────────────────────────

_ADDED_RE = re.compile(r"(\d+)\s+out of\s+(\d+)\s+spot", re.I)
# ⛔ wsprnet's OWN words, captured from a real reply on wd30 2026-10-27:
#     "Upload limit of 1000 spots or 100 dupes reached.<br>
#      0 out of 100 spot(s) added<br>"
# It is not a spot cap — 999 per transaction is fine.  It is a DUPLICATE
# cutoff: after 100 dupes wsprnet abandons the rest of the upload, and the
# spots it never reached are NOT processed.  It still answers HTTP 200.
# Advancing the watermark over that tail loses it with no record anywhere,
# which is the exact failure shape this file has already been bitten by
# twice (dry-run, and the cross-site dedup).
_LIMIT_RE = re.compile(r"Upload limit of[^<.]*reached", re.I)


def _wsprnet_cut(text: str) -> Optional[int]:
    """How many spots wsprnet processed before giving up, or None.

    None means it read the whole upload.  A number means it stopped there
    and the remainder of that chunk was never looked at.
    """
    if not _LIMIT_RE.search(text):
        return None
    pairs = _ADDED_RE.findall(text)
    return sum(int(b) for _, b in pairs) if pairs else 0


def _wsprnet_verdict(text: str,
                     expected: Optional[int] = None) -> str:
    """wsprnet's answer, reduced to the one line that means anything.

    It replies with a full HTML page, so logging it raw puts a web page in
    the journal every cycle and buries the forwarder's own lines.  The
    sentence that matters is "N out of M spot(s) added": M is what we sent,
    N is what was new, and M-N is wsprnet de-duplicating against what the
    station or another receiver already reported.

    ⚠ `added=0` is NOT by itself a failure — re-posting after a watermark
    rewind legitimately adds nothing.  But a run of `0 out of M` when no
    one else is posting those spots means we are talking to wsprnet and
    being ignored, which looks identical to success at the HTTP layer.
    That is why the numbers are surfaced rather than just "HTTP 200".
    """
    pairs = _ADDED_RE.findall(text)
    if not pairs:
        return " ".join(text.split())[:160] or "(empty response)"
    # ⛔ SUM EVERY BLOCK.  wsprnet answers a large upload with one such
    # sentence PER BLOCK, so reading only the first under-reports by the
    # block size: a 999-spot upload that landed in full read back as
    # "0 of 100" and looked like a total duplicate rejection.
    added = sum(int(a) for a, _ in pairs)
    counted = sum(int(b) for _, b in pairs)
    verdict = f"{added} of {counted} spots added"
    if _LIMIT_RE.search(text):
        verdict += (f" — \u26a0 wsprnet STOPPED EARLY at {counted}"
                    + (f" of {expected}" if expected is not None else "")
                    + " (duplicate cutoff); the rest was NOT processed")
    elif expected is not None and counted != expected:
        # HTTP 200, a cheerful verdict, and a tail wsprnet never
        # acknowledged.  Nothing downstream can see this but us.
        verdict += (f" — \u26a0 SENT {expected}, wsprnet accounted for "
                    f"only {counted}")
    return verdict


def post_mept(url: str, body: bytes, *, timeout: float,
              expected: Optional[int] = None,
              opener=None) -> Tuple[bool, str, Optional[int]]:
    """POST one multipart body.  Returns (ok, detail)."""
    req = urllib.request.Request(
        url, data=body,
        headers={"Content-Type":
                 "multipart/form-data; boundary=" + _BOUNDARY.decode(),
                 "Content-Length": str(len(body))})
    try:
        _open = opener or urllib.request.urlopen
        with _open(req, timeout=timeout) as resp:
            code = getattr(resp, "status", None) or resp.getcode()
            text = resp.read().decode("utf-8", errors="replace")
        return ((200 <= int(code) < 300),
                f"HTTP {code}: {_wsprnet_verdict(text, expected)}",
                _wsprnet_cut(text))
    except urllib.error.HTTPError as exc:
        return False, f"HTTP {exc.code}", None
    except Exception as exc:                        # noqa: BLE001
        return False, f"{type(exc).__name__}: {exc}", None


def _post_group(call: str, grid: str, ver: str, pairs, *, url: str,
                timeout: float, max_per_upload: int, opener=None
                ) -> Tuple[int, int, Optional[datetime]]:
    """POST one reporter's spots, chunk by chunk, IN ORDER.

    Returns (posted, failed, stopped_at) for this reporter alone; the
    caller combines reporters.  Chunks stay serial within a reporter: a
    cut at chunk k means chunks after k would hit the same cutoff, and the
    cut point is only meaningful if everything before it was read.
    """
    posted = failed = 0
    lines = [ln for _r, ln in pairs]
    for i in range(0, len(lines), max_per_upload):
        chunk = lines[i:i + max_per_upload]
        body = build_multipart(
            version=ver, call=call, grid=grid,
            allmept=("\n".join(chunk) + "\n").encode())
        t0 = time.monotonic()
        ok, detail, cut = post_mept(url, body, timeout=timeout,
                                    expected=len(chunk), opener=opener)
        took = time.monotonic() - t0
        if not ok:
            failed += len(chunk)
            logger.warning("POST failed for %s/%s (%s, %d spots, %.1f s): %s",
                           call, grid, ver, len(chunk), took, detail)
            continue
        posted += len(chunk) if cut is None else cut
        logger.info("posted %d spot(s) as %s/%s (%s) in %.1f s — %s",
                    len(chunk), call, grid, ver, took, detail)
        if cut is None:
            continue
        # ⛔ wsprnet gave up partway.  Everything after row i+cut in THIS
        # group was never processed, so the watermark must stop there — and
        # there is no point posting this group's later chunks, which would
        # hit the same cutoff and add only duplicates.
        if cut <= 0:
            # It read none of this chunk.  There is no safe point to
            # advance to, so say FAILED and let the watermark hold
            # outright — the existing, already-tested path.
            failed += len(chunk)
            return posted, failed, None
        return posted, failed, pairs[min(i + cut - 1, len(pairs) - 1)][0].ingested_at
    return posted, failed, None


def forward_rows(rows: List[SpotRow], *, url: str, version: str = "",
                 overrides: Dict[str, Dict[str, str]],
                 timeout: float = DEFAULT_HTTP_TIMEOUT,
                 max_per_upload: int = DEFAULT_MAX_PER_UPLOAD,
                 opener=None,
                 on_wsprnet=None,
                 parallel: int = DEFAULT_PARALLEL_POSTS,
                 latest_cut: bool = False
                 ) -> Tuple[int, int, Optional[datetime]]:
    """Dedup, group by reporter, POST — up to `parallel` reporters at once.

    Returns (posted, failed, stopped_at).  `stopped_at` is None when every
    chunk was read in full.  Otherwise it is the `ingested_at` of the LAST
    row wsprnet actually processed — the furthest the watermark may safely
    advance, because everything after it was never looked at.

    ⚠ `version` is NOT what gets POSTed.  Each group reports the
    STATION's own version (see wsprnet_version); this argument is kept
    only so callers that logged it still work.

    ⛔ CHUNKED AT max_per_upload.  wsprnet SILENTLY TRUNCATES a larger
    transaction, which is the worst failure shape available: it returns
    success and drops the tail, so nothing anywhere reports a loss.

    `on_wsprnet`, when given, is a WsprRxLookup.  Spots it finds already on
    wsprnet are not posted and count as delivered: they raise neither
    `posted` nor `failed`, so the caller's watermark passes over them as
    over accepted spots.  It returning None (lookup failed) posts all.
    """
    posted = failed = 0
    stopped_at: Optional[datetime] = None
    # ⛔ GROUP FIRST, THEN DEDUP WITHIN THE GROUP.  The dedup key has no
    # receiver in it (see dedup_for_wsprnet), so deduping the mixed batch
    # first would let one site's spot delete 54 other sites' independent
    # reports of the same transmission.
    #
    # ⛔ DEDUP PER IDENTITY, NOT PER VERSION.  Receivers merged under one
    # call can run different software; deduping inside each version's
    # group posted their shared spots once per version (see
    # group_by_identity).  So: best SNR across the whole identity, THEN
    # split the survivors by version, because version is a FORM field.
    #
    # Each row stays paired with its line, so a cut at line k names row k:
    # the rows posted, not the rows fetched, are what wsprnet counted.
    prepared = []
    for (call, grid), group in group_by_identity(rows, overrides).items():
        winners = dedup_for_wsprnet(group)
        by_ver: Dict[str, list] = {}
        for r in winners:
            ln = row_to_mept(r)
            if ln:
                by_ver.setdefault(wsprnet_version(r), []).append((r, ln))
        for ver, pairs in by_ver.items():
            prepared.append((call, grid, ver, pairs))

    if on_wsprnet is not None and prepared:
        probes = [(call, r) for call, _g, _v, pairs in prepared
                  for r, _ln in pairs]
        known = on_wsprnet(probes)
        if known is not None:
            flags = iter(known)
            prepared = [(c, g, v, [p for p in pairs if not next(flags)])
                        for c, g, v, pairs in prepared]
            logger.info("%d of %d already on wsprnet (wspr.rx); posting "
                        "the rest", sum(known), len(probes))

    work = [(c, g, v, pairs) for c, g, v, pairs in prepared if pairs]
    if not work:
        return posted, failed, stopped_at

    def _one(item):
        c, g, v, pairs = item
        return _post_group(c, g, v, pairs, url=url, timeout=timeout,
                           max_per_upload=max_per_upload, opener=opener)

    # ⚡ ONE REPORTER PER WORKER, ITS OWN CHUNKS IN ORDER.  See
    # DEFAULT_PARALLEL_POSTS for why the reporters run side by side.
    workers = max(1, min(int(parallel or 1), len(work)))
    if workers == 1:
        results = [_one(item) for item in work]
    else:
        with ThreadPoolExecutor(max_workers=workers,
                                thread_name_prefix="wsprnet-post") as pool:
            results = list(pool.map(_one, work))
    for p, f, here in results:
        posted += p
        failed += f
        # Take the EARLIEST cut across groups: one cursor serves them all,
        # so the safe answer is the most conservative one.  Rows posted
        # newest first (`latest_cut`, the backlog) read downward, so there
        # the most conservative cut is the LATEST.
        if here is not None and (stopped_at is None or (
                here > stopped_at if latest_cut else here < stopped_at)):
            stopped_at = here
    return posted, failed, stopped_at


# ── Run loop ─────────────────────────────────────────────────────────────────

@dataclass
class ForwarderConfig:
    this_host: str
    elector_urls: List[str] = field(default_factory=lambda: fe.elector_urls(SERVICE))
    pin_leader: Optional[str] = None
    watermark_path: Path = DEFAULT_WATERMARK_PATH
    reporters_path: Path = DEFAULT_REPORTERS_PATH
    db_host: str = DEFAULT_DB_HOST
    db_port: int = DEFAULT_DB_NATIVE_PORT
    db_user: str = "default"
    db_password: str = ""
    url: str = DEFAULT_URL
    poll_sec: int = DEFAULT_POLL_SEC
    leader_poll_sec: int = DEFAULT_LEADER_POLL_SEC
    batch: int = DEFAULT_BATCH
    post_interval_sec: int = DEFAULT_POST_INTERVAL_SEC
    http_timeout: float = DEFAULT_HTTP_TIMEOUT
    max_per_upload: int = DEFAULT_MAX_PER_UPLOAD
    parallel_posts: int = DEFAULT_PARALLEL_POSTS
    retry_holdoff_sec: float = RETRY_HOLDOFF_SEC
    dry_run: bool = False
    once: bool = False
    # Skip spots wspr.rx shows wsprnet already holds (see WsprRxLookup).
    skip_known: bool = True
    # Wait this long for a spot's late sibling reports (see DEFAULT_SETTLE_SEC).
    settle_sec: int = DEFAULT_SETTLE_SEC
    # Newest-first catch-up (forward_cursor.py): behind by more than this,
    # set the gap aside and post it newest first after the live rows.
    # 0 = off (oldest first, as before 1.5.0).  Off in this object, ON
    # (DEFAULT_CATCHUP_AFTER_SEC) from the command line the service uses.
    catchup_after_sec: int = 0
    # Backlog rows per pass: small enough that live rows wait at most a few
    # minutes behind it (wsprnet takes ~10 min per 5,000 when busy).
    backlog_batch: int = DEFAULT_BACKLOG_BATCH


def _interruptible_sleep(seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while not _STOP and time.monotonic() < deadline:
        time.sleep(min(1.0, deadline - time.monotonic()))


def run_loop(cfg: ForwarderConfig, *, ch_client_factory=None) -> int:
    """Poll, forward when leader, keep the watermark fresh when not.

    ⛔ A NON-LEADER STILL ADVANCES ITS WATERMARK.  If the idle servers
    let their watermark go stale, the moment one is promoted it would
    re-post every spot since the last time it led — wsprnet would get
    hours of duplicates from a new address at the worst possible moment.
    Failover has to be gap-free in BOTH directions: no hole, no replay.
    """
    _install_signal_handlers()
    if ch_client_factory is None:                   # pragma: no cover
        from clickhouse_driver import Client
        def ch_client_factory():
            return Client(host=cfg.db_host, port=cfg.db_port,
                          user=cfg.db_user, password=cfg.db_password)

    client = ch_client_factory()
    state = LeaderState()
    status = fe.Heartbeat(ch_client_factory, SERVICE, cfg.this_host, VERSION,
                          log=logger.warning).start()
    role_path = cfg.watermark_path.with_name("role")
    last_role = fe.read_role(role_path)
    backlog = fc.Backlog.load(cfg.watermark_path.with_name("backlog.json"),
                              log=logger.error)
    if backlog:
        logger.warning("backlog to catch up, newest first: %s",
                       backlog.rows_pending_hint())
    # ⛔ Until the first clean pass, "last good" is the start: None read as
    # "never" and made every freshly restarted leader look stalled since
    # 1970 (first live probe, 2026-12-18).
    last_ok: Optional[datetime] = datetime.now(timezone.utc)
    last_error = ""
    # One instance for the life of the loop, so a failing lookup warns once
    # per failure streak rather than once per pass.
    on_wsprnet = WsprRxLookup(client) if cfg.skip_known else None
    logger.info("skip spots already on wsprnet (wspr.rx): %s",
                "ON" if on_wsprnet else "OFF")
    logger.info("settle: rows wait %d s for sibling reports%s", cfg.settle_sec,
                "" if cfg.settle_sec else " (OFF — first arrival wins)")
    since = read_watermark(cfg.watermark_path)
    if since is None:
        since = datetime.now(timezone.utc) - timedelta(
            minutes=DEFAULT_COLD_START_MINUTES)
        logger.info("cold start — watermark set to %s", since.isoformat())

    was_leader: Optional[bool] = None
    # Post on the first pass, then once per window.
    last_post = time.monotonic() - cfg.post_interval_sec
    # Set after a pass with failed POSTs: no posting before this moment.
    not_before = 0.0
    if cfg.post_interval_sec:
        logger.info("batching: fetch and post once per %d s "
                    "(polling every %d s)", cfg.post_interval_sec, cfg.poll_sec)
    while not _STOP:
        now = time.monotonic()
        # A pinned host answers the leader question by itself.  Probing the
        # elector anyway costs a network round trip per poll -- and, when
        # gw1 is unreachable, a full HTTP timeout per poll -- to compute an
        # answer the pin has already decided.
        if cfg.pin_leader is None and now - state.last_fetch >= cfg.leader_poll_sec:
            docs = fetch_documents(cfg.elector_urls, timeout=cfg.http_timeout)
            if not docs:
                # ⛔ NO ELECTOR: KEEP THE LAST DECISION.  Both gateways
                # unreachable from here is a network fault on our side or
                # theirs; flipping to idle would stop all posting, and
                # flipping to leader could start a second poster.
                state.last_error = "no elector reachable"
                logger.warning("no elector document — staying %s",
                               "leader" if was_leader else "idle")
            elif state.vote.update(docs):
                logger.warning("election: leader %s -> %s (%d elector(s))",
                               state.vote.previous, state.vote.leader, len(docs))
            state.elected = state.vote.leader
            state.last_fetch = now

        leader = is_self_leader(state, this_host=cfg.this_host,
                                pin=cfg.pin_leader)
        if leader != was_leader:
            logger.info("role: %s (elected=%s)",
                        "LEADER — forwarding" if leader else "idle",
                        cfg.pin_leader or state.elected)
            if leader and cfg.pin_leader is None and not cfg.dry_run:
                start, why = fe.promotion_start(
                    state.vote, this_host=cfg.this_host, last_role=last_role,
                    own=since, now=datetime.now(timezone.utc))
                if start != since:
                    logger.warning("promoted: starting at %s, %s (own "
                                   "watermark was %s)", start.isoformat(),
                                   why, since.isoformat())
                    since = start
                    write_watermark(cfg.watermark_path, since)
                if last_role != "leader":
                    # A backlog left from an earlier term is covered by the
                    # start just chosen; keeping it would post it twice.
                    backlog.clear()
            role = ("dry-run" if cfg.dry_run else "leader") if leader else "idle"
            if role != last_role:
                fe.write_role(role_path, role, log=logger.warning)
                last_role = role
            was_leader = leader
        # The posted point is the OLDEST unfinished bound: a successor
        # starting there misses nothing this host had not yet posted.
        oldest = backlog.oldest()
        status.update(role=last_role or "idle",
                      posted=(min(oldest, since) if oldest else since)
                      if last_role == "leader" else None,
                      ok=last_ok, error=last_error)

        # ⚡ THE BATCHING WINDOW.  We keep POLLING at poll_sec — that is
        # how the role stays current and how a shutdown stays responsive —
        # but only FETCH AND POST once per post_interval_sec.
        #
        # ⛔ The window is enforced by not QUERYING, never by holding rows
        # in memory.  Rows wait in ClickHouse, where they are already
        # durable, and the watermark is the only cursor.  An accumulator
        # would put minutes of unposted spots in a process that can be
        # restarted by a deploy, and they would be lost with the log line
        # that promised them — the same shape of failure the dry-run
        # watermark bug had.
        if now - last_post < cfg.post_interval_sec or now < not_before:
            _interruptible_sleep(cfg.poll_sec)
            continue
        last_post = now

        until = (datetime.now(timezone.utc)
                 - timedelta(seconds=cfg.settle_sec)
                 if cfg.settle_sec > 0 else None)
        posting = leader and not cfg.dry_run
        if posting:
            # ⚡ NEWEST FIRST WHEN BEHIND.  Set the gap aside and jump the
            # live cursor to the present; the backlog step below posts the
            # gap newest first, after each pass's live rows.
            split = fc.floor_second(until or datetime.now(timezone.utc))
            if fc.should_set_aside(since, split, cfg.catchup_after_sec) \
                    and backlog.set_aside(since, split):
                logger.warning("behind by %s: set aside %s..%s to post newest "
                               "first; live rows go first from here",
                               split - since, since.isoformat(), split.isoformat())
                since = split
                write_watermark(cfg.watermark_path, since)

        def whole_group(t, _until=until):
            return fetch_pending(client, since=t - fc.ONE_SECOND,
                                 batch_size=10 ** 7, until=t)
        try:
            rows = fetch_pending(client, since=since, batch_size=cfg.batch,
                                 until=until)
            # ⛔ Never move the cursor into the middle of one ingested_at
            # value (forward_cursor.py): the rest of it would be skipped.
            rows, drained_full, _bound = fc.trim_group(
                rows, cfg.batch, fetch_group=whole_group)
        except Exception as exc:                    # noqa: BLE001
            logger.error("ClickHouse query failed: %s", exc)
            rows, drained_full = [], False
            last_error = "ClickHouse query failed: %s" % exc
        else:
            if not rows and posting:
                last_ok, last_error = datetime.now(timezone.utc), ""
        head_failed = False

        if rows:
            high = max(r.ingested_at for r in rows)
            if leader and not cfg.dry_run:
                # Station declarations first, operator file on top.
                overrides = load_declared_identities(client)
                overrides.update(load_reporter_overrides(cfg.reporters_path))
                # ⛔ `high` above is from the FETCH, never from `to_post`:
                # late siblings ride along with a borrowed ingested_at and
                # must not move the cursor past rows not yet fetched.
                to_post = rows
                if until is not None:
                    try:
                        sibs = fetch_siblings(client, rows, since=since,
                                              until=until)
                        to_post, dropped, n_late = pool_with_siblings(
                            rows, sibs, since=since, overrides=overrides)
                        if dropped or n_late:
                            logger.info(
                                "siblings: %d late report(s) pooled for "
                                "best SNR, %d row(s) dropped as already "
                                "handled by an earlier pass", n_late, dropped)
                    except Exception as exc:        # noqa: BLE001
                        # A saving, never a gate: post what we fetched,
                        # exactly as 1.2.0 did.
                        logger.warning("sibling lookup failed (%s) — posting "
                                       "this pass without it", exc)
                posted, failed, stopped_at = forward_rows(
                    to_post, url=cfg.url, version=VERSION,
                    overrides=overrides, timeout=cfg.http_timeout,
                    max_per_upload=cfg.max_per_upload,
                    on_wsprnet=on_wsprnet,
                    parallel=cfg.parallel_posts)
                # ⛔ ADVANCE ONLY ON A CLEAN PASS.  Advancing past spots
                # that failed to post loses them with no record anywhere;
                # re-posting a duplicate is harmless, since wsprnet
                # de-duplicates on its own side.  Favour the duplicate.
                if failed == 0 and stopped_at is not None:
                    # ⛔ wsprnet hit its 100-duplicate cutoff and abandoned
                    # the rest of the upload — while still answering 200.
                    # Advance only as far as it actually READ, never to
                    # `high`: the tail it never looked at must come back
                    # on the next pass, not be marked done.
                    # ⛔ And to just BELOW the cut row's second, not to it:
                    # `> stopped_at` would skip the unread rest of that
                    # ingested_at value.  Its read part comes back too;
                    # the hold-off lets the scraper see it first, so
                    # skip-known drops it instead of re-posting.
                    since = stopped_at - fc.ONE_SECOND
                    write_watermark(cfg.watermark_path, since)
                    not_before = time.monotonic() + cfg.retry_holdoff_sec
                    head_failed = True
                    logger.warning(
                        "wsprnet stopped early (duplicate cutoff) — "
                        "watermark advanced only to %s, not %s, so the "
                        "unread tail is retried rather than skipped",
                        since.isoformat(), high.isoformat())
                elif failed == 0:
                    since = high
                    write_watermark(cfg.watermark_path, since)
                if not failed:
                    last_ok, last_error = datetime.now(timezone.utc), ""
                else:
                    head_failed = True
                    last_error = "%d spot(s) failed to post" % failed
                    # ⛔ HOLD OFF BEFORE THE RETRY.  A timed-out POST is often
                    # still being recorded by wsprnet, and re-posting while it
                    # is is exactly how both copies end up on wsprnet (wd30,
                    # 2026-11-13: 353 timeouts/day, ~0.3 % duplicates).  Wait
                    # long enough for it to finish; then the spots it did take
                    # are either skipped (wspr.rx) or refused as duplicates.
                    not_before = time.monotonic() + cfg.retry_holdoff_sec
                    logger.warning("%d spot(s) failed — holding the watermark "
                                   "and retrying in %d s, once wsprnet has "
                                   "finished with them", failed,
                                   cfg.retry_holdoff_sec)
            elif cfg.dry_run:
                # ⛔ DRY RUN MUST NOT ADVANCE THE WATERMARK.  It is the same
                # process that goes live later, and the unit file tells
                # operators to stage this way — so advancing here means the
                # flip to live silently skips exactly the spots they just
                # watched it promise to post.  Measured on wd30 2026-10-27:
                # 40 AC0G/B4 spots from cycle 03:06 were logged "would
                # forward", the watermark moved past them, and the live
                # restart never saw them again.
                logger.info("DRY RUN: would forward %d row(s) — watermark "
                            "HELD at %s so going live still posts them",
                            len(rows), since.isoformat())
            else:
                # Idle (not leader): keep the cursor fresh so a promotion is
                # gap-free.  This one MUST advance — a stale idle watermark
                # makes a newly promoted server replay hours of spots at the
                # worst possible moment.
                since = high
                write_watermark(cfg.watermark_path, since)

        # ⚡ ONE BACKLOG STEP, after the live rows and only after a clean
        # live pass (a failure means wsprnet needs the hold-off).
        if posting and backlog and not head_failed:
            ok, more = _backlog_step(client, cfg, backlog, on_wsprnet)
            if ok:
                last_ok, last_error = datetime.now(timezone.utc), ""
            else:
                last_error = "backlog batch failed to post"
                not_before = time.monotonic() + cfg.retry_holdoff_sec
            if ok and more:
                drained_full = True

        if cfg.once:
            break
        if drained_full:
            # ⛔ A FULL BATCH MEANS THERE IS MORE.  Waiting the whole window
            # again would let the backlog grow by a window every window, and
            # the only symptom would be spots reaching wsprnet later and
            # later — never an error.  Go straight back for the rest.
            last_post = time.monotonic() - cfg.post_interval_sec
        _interruptible_sleep(cfg.poll_sec)
    status.stop()
    return 0


def _backlog_step(client, cfg: ForwarderConfig, backlog: "fc.Backlog",
                  on_wsprnet) -> Tuple[bool, bool]:
    """Post one batch of the newest backlog range, newest first.

    Returns (ok, more).  Siblings are not pooled here: a backlog row's
    siblings were ingested with it, and dedup inside the batch picks the
    best SNR among them."""
    r = backlog.ranges[0]

    def whole_group(t):
        return fetch_pending(client, since=t - fc.ONE_SECOND,
                             batch_size=10 ** 7, until=t)
    try:
        rows = fetch_pending(client, since=r.low, until=r.high,
                             batch_size=cfg.backlog_batch, desc=True)
        rows, full, bound = fc.trim_group(rows, cfg.backlog_batch, desc=True,
                                          fetch_group=whole_group)
    except Exception as exc:                        # noqa: BLE001
        logger.error("backlog query failed: %s", exc)
        return False, True
    if not rows:
        backlog.finish_current()
        logger.warning("backlog range %s..%s done", r.low.isoformat(),
                       r.high.isoformat())
        return True, bool(backlog)
    overrides = load_declared_identities(client)
    overrides.update(load_reporter_overrides(cfg.reporters_path))
    posted, failed, stopped_at = forward_rows(
        rows, url=cfg.url, version=VERSION, overrides=overrides,
        timeout=cfg.http_timeout, max_per_upload=cfg.max_per_upload,
        on_wsprnet=on_wsprnet, parallel=cfg.parallel_posts, latest_cut=True)
    if failed:
        logger.warning("backlog: %d spot(s) failed — range held at %s",
                       failed, r.high.isoformat())
        return False, True
    if stopped_at is not None:
        # Read down to stopped_at's second; that second comes back whole.
        backlog.done_through(stopped_at)
        logger.warning("backlog: wsprnet stopped early (duplicate cutoff) "
                       "— range now ends at %s", stopped_at.isoformat())
        return False, True
    # Complete down through `bound`; next time start just below it.
    nxt = bound - fc.ONE_SECOND if full else None
    lowest = min(x.ingested_at for x in rows)
    if nxt is None:
        backlog.finish_current()
    else:
        backlog.done_through(nxt)
    logger.info("backlog: posted %d row(s) down to %s; %s", len(rows),
                lowest.isoformat(),
                "pending: " + backlog.rows_pending_hint() if backlog else "caught up")
    return True, bool(backlog)


def _env_flag(name: str) -> bool:
    """A staging switch readable from the unit's EnvironmentFile.

    ⚠ Only an explicit affirmative turns it on.  An operator who means
    to disable dry-run writes `=0` or `=false` far more often than they
    delete the line, and if those read as true the forwarder would keep
    silently posting nothing long after someone believed it was live.
    """
    return (os.environ.get(name) or "").strip().lower() in (
        "1", "true", "yes", "on")


def _env_flag_default_on(name: str) -> bool:
    """A switch that is ON unless the EnvironmentFile explicitly says no.

    The mirror of _env_flag, for a setting whose safe default is on: only
    `0`, `false`, `no` or `off` disables it, so a blank or garbled line
    leaves the default in place.
    """
    return (os.environ.get(name) or "").strip().lower() not in (
        "0", "false", "no", "off")


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--elector", action="append", default=None,
                   help="gateway elector address, repeat (default: "
                        + " ".join(fe.DEFAULT_ELECTOR_HOSTS)
                        + "; env WSPRNET_FORWARDER_ELECTORS, space-separated)")
    p.add_argument("--pin-leader", default=os.environ.get(
        "WSPRNET_FORWARDER_PIN_LEADER") or None,
        help="static leader override for staging; at most one host may set it")
    p.add_argument("--this-host", default=socket.gethostname().split(".")[0])
    p.add_argument("--watermark", type=Path, default=DEFAULT_WATERMARK_PATH)
    p.add_argument("--reporters", type=Path, default=DEFAULT_REPORTERS_PATH)
    p.add_argument("--clickhouse-host", default=DEFAULT_DB_HOST)
    p.add_argument("--clickhouse-port", type=int, default=DEFAULT_DB_NATIVE_PORT)
    p.add_argument("--clickhouse-user", default="default")
    p.add_argument("--clickhouse-password", default="")
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--poll-sec", type=int, default=DEFAULT_POLL_SEC)
    p.add_argument("--batch", type=int, default=DEFAULT_BATCH)
    p.add_argument("--post-interval-sec", type=int,
                   default=int(os.environ.get(
                       "WSPRNET_FORWARDER_POST_INTERVAL_SEC")
                       or DEFAULT_POST_INTERVAL_SEC),
                   help="seconds between wsprnet transactions; several WSPR "
                        "cycles ride one POST (0 = post every poll). "
                        "Env: WSPRNET_FORWARDER_POST_INTERVAL_SEC")
    p.add_argument("--dry-run", action="store_true",
                   default=_env_flag("WSPRNET_FORWARDER_DRY_RUN"),
                   help="read and log, POST nothing "
                        "(or set WSPRNET_FORWARDER_DRY_RUN=1)")
    p.add_argument("--skip-known", action=argparse.BooleanOptionalAction,
                   default=_env_flag_default_on("WSPRNET_FORWARDER_SKIP_KNOWN"),
                   help="before each POST, drop spots wspr.rx shows wsprnet "
                        "already holds (default on; "
                        "WSPRNET_FORWARDER_SKIP_KNOWN=0 disables)")
    p.add_argument("--parallel-posts", type=int,
                   default=int(os.environ.get(
                       "WSPRNET_FORWARDER_PARALLEL_POSTS")
                       or DEFAULT_PARALLEL_POSTS),
                   help="reporters POSTed concurrently (1 = one at a time). "
                        "Env: WSPRNET_FORWARDER_PARALLEL_POSTS")
    p.add_argument("--settle-sec", type=int,
                   default=int(os.environ.get(
                       "WSPRNET_FORWARDER_SETTLE_SEC")
                       or DEFAULT_SETTLE_SEC),
                   help="post a row only once it is this many seconds old, "
                        "and let a spot's later reports from other hosts "
                        "compete for best SNR (0 = 1.2.0 behaviour). "
                        "Env: WSPRNET_FORWARDER_SETTLE_SEC")
    p.add_argument("--catchup-after-sec", type=int,
                   default=int(os.environ.get(
                       "WSPRNET_FORWARDER_CATCHUP_AFTER_SEC")
                       or DEFAULT_CATCHUP_AFTER_SEC),
                   help="behind by more than this, post the gap newest "
                        "first after the live rows (0 = oldest first). "
                        "Env: WSPRNET_FORWARDER_CATCHUP_AFTER_SEC")
    p.add_argument("--once", action="store_true")
    p.add_argument("-v", "--verbose", action="count", default=0)
    a = p.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if a.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s:%(name)s:%(message)s")
    # -v raises OUR level, not the world's.  clickhouse-driver logs a line
    # per column per block at DEBUG: on a real batch that is thousands of
    # lines in which the forwarder's own handful cannot be found, so the
    # flag meant for diagnosing a problem is what hides it.
    for noisy in ("clickhouse_driver", "urllib3", "tzlocal"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    cfg = ForwarderConfig(
        this_host=a.this_host.lower(),
        elector_urls=fe.elector_urls(SERVICE, a.elector or (
            os.environ.get("WSPRNET_FORWARDER_ELECTORS") or "").split()
            or fe.DEFAULT_ELECTOR_HOSTS),
        pin_leader=a.pin_leader, watermark_path=a.watermark,
        reporters_path=a.reporters, db_host=a.clickhouse_host,
        db_port=a.clickhouse_port, db_user=a.clickhouse_user,
        db_password=a.clickhouse_password, url=a.url,
        poll_sec=a.poll_sec, batch=a.batch,
        post_interval_sec=max(0, a.post_interval_sec),
        parallel_posts=max(1, a.parallel_posts),
        dry_run=a.dry_run, once=a.once, skip_known=a.skip_known,
        settle_sec=max(0, a.settle_sec),
        catchup_after_sec=max(0, a.catchup_after_sec))
    logger.info("wsprnet_forwarder %s on %s → %s (leader: %s)",
                VERSION, cfg.this_host, cfg.url,
                "pinned " + cfg.pin_leader if cfg.pin_leader
                else "elected by " + " ".join(cfg.elector_urls))
    return run_loop(cfg)


if __name__ == "__main__":
    sys.exit(main())
