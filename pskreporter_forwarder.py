#!/usr/bin/env python3
"""PSKReporter forwarder (Phase 2 PR 2).

Runs on each wd{10,20,30} alongside wsprdaemon_server.  Polls
``psk.spots`` for rows the client wants forwarded to PSKReporter
(``forward_to_pskreporter = 1``) and ships them via the existing
ftlib-pskreporter library — same wire format the clients use
themselves on the direct path.

Leadership
----------
To avoid 3× delivery (one per wd server), only the elected leader
forwards.  An elector on each gateway (``forward_elector.py``) publishes
every candidate's health; this forwarder reads both and takes the first
candidate every reachable elector calls healthy, in the order wd30, wd20,
wd10 (``forward_election.py``).  Non-leaders idle but keep their watermark
synced with the source clock; a promoted server starts from its
predecessor's posted point when the electors know it, else its own.

Watermark
---------
Per-host file at ``/var/lib/wsprdaemon/pskreporter_forwarder/watermark``
stores one ISO-8601 UTC timestamp.  Each pass queries::

    SELECT ... FROM psk.spots
    WHERE forward_to_pskreporter = 1
      AND ingested_at > '<watermark>'
    ORDER BY ingested_at, mode, rx_sign, time, frequency
    LIMIT <batch>

Once a batch is enqueued into PskReporter, the watermark advances to
the batch's max ``ingested_at``.  PSKReporter de-dups on its end so
a small overlap window during failover (operator forces a leader
change) is harmless — Phil's dedup keys on time+freq+call+grid.

Wire format
-----------
``ftlib-pskreporter``'s ``PskReporter`` class takes a (callsign, grid,
antenna) station identity.  We instantiate one per (rx_sign, rx_loc)
seen in the batch, so PSKReporter sees the spots attributed to the
real receivers, not to wsprdaemon-server.  ``antenna`` is tagged
``"wsprdaemon-forwarded"`` so the audit trail is clear.
"""
from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import threading
import time
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

logger = logging.getLogger("pskreporter-forwarder")


VERSION = "0.5.0"


# ── Constants / defaults ────────────────────────────────────────────────────

sys.path.insert(0, str(Path(__file__).resolve().parent))
import forward_election as fe  # noqa: E402
import forward_cursor as fc  # noqa: E402
import psk_plausibility as pp  # noqa: E402

SERVICE = "pskreporter"
DEFAULT_WATERMARK_PATH = Path("/var/lib/wsprdaemon/pskreporter_forwarder/watermark")
DEFAULT_DB_HOST = "localhost"
DEFAULT_DB_NATIVE_PORT = 9000
# ⛔ Was 500.  wd30 ingests ~600,000 forwardable rows an hour (Dec 2026),
# up to 14,926 of them sharing one ingested_at; 500 per 30 s poll could
# never keep up, and (before forward_cursor.trim_group) every pass skipped
# the rest of the group it stopped in: 82 % of spots never left.
DEFAULT_BATCH = 20000            # rows per fetch
DEFAULT_CATCHUP_AFTER_SEC = 600  # newest-first catch-up beyond this lag
# Longest the stop path waits for the final uploads.  Must stay well under
# the unit's TimeoutStopSec (180 s) or systemd kills us mid-flush.
FLUSH_ON_STOP_SEC = 120
DEFAULT_BACKLOG_BATCH = 20000
DEFAULT_POLL_SEC = 30            # poll cadence when leader
DEFAULT_LEADER_POLL_SEC = 60     # leader-flag refresh cadence
DEFAULT_HTTP_TIMEOUT = 5
# How far back to look on the very first run when no watermark exists.
# Five minutes is enough to capture any in-flight cycle without
# back-flooding PSKReporter with day-old spots from a stale db.
COLD_START_LOOKBACK_SEC = 300

# ⛔ PSKReporter's rule (pskreporter.info/pskdev.html, Philip Gladstone):
# "The datagrams should be sent at a rate of no more than one every five
# minutes (unless the packet becomes full)."  ftlib's PskReporter uploads
# every 180 s (+0..15 s jitter) and hard-codes that in a CLASS attribute,
# so the forwarder sets it.  PSKREPORTER_FORWARDER_UPLOAD_SEC may lengthen
# it; anything shorter than five minutes is raised to five minutes.
MIN_UPLOAD_SEC = 300
DEFAULT_UPLOAD_SEC = 300


def upload_interval_sec() -> int:
    """Seconds between PSKReporter uploads per reporter: env, floored at 300."""
    raw = os.environ.get("PSKREPORTER_FORWARDER_UPLOAD_SEC", "").strip()
    if not raw:
        return DEFAULT_UPLOAD_SEC
    try:
        val = int(float(raw))
    except ValueError:
        logger.warning("PSKREPORTER_FORWARDER_UPLOAD_SEC=%r is not a number "
                       "— using %d s", raw, DEFAULT_UPLOAD_SEC)
        return DEFAULT_UPLOAD_SEC
    if val < MIN_UPLOAD_SEC:
        logger.warning("PSKREPORTER_FORWARDER_UPLOAD_SEC=%d is under "
                       "PSKReporter's five-minute minimum — using %d s",
                       val, MIN_UPLOAD_SEC)
        return MIN_UPLOAD_SEC
    return val


# Mode normalization: psk.spots stores lowercase "ft8"/"ft4"; PSKReporter
# expects uppercase mode tags. Anything we don't recognize is logged + skipped.
_MODE_MAP = {
    "ft8":    "FT8",
    "ft4":    "FT4",
    "msk144": "MSK144",
}


# ── Stop signal ─────────────────────────────────────────────────────────────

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
    """Cached result of the most recent leader probe."""
    elected: Optional[str] = None      # short hostname, e.g. "wd10"
    last_fetch: float = 0.0
    last_error: Optional[str] = None
    vote: "fe.Vote" = field(default_factory=lambda: fe.Vote())


def fetch_documents(urls, *, timeout: float = DEFAULT_HTTP_TIMEOUT):
    """Every reachable, fresh elector document (forward_election.py)."""
    return fe.fetch_documents(urls, now=time.time(), timeout=timeout,
                              log=logger.warning)


def is_self_leader(state: LeaderState, *, this_host: str,
                   pin: Optional[str] = None) -> bool:
    """Are we currently the elected leader?

    If ``pin`` is set (via PSKREPORTER_FORWARDER_PIN_LEADER env or
    --pin-leader flag), use it as a static override — useful for
    single-server staging deployments where we haven't yet stood up
    the gw1 elector + HTTP serving infrastructure.  Caller is
    responsible for ensuring at most one wd has its pin set.

    Otherwise fall back to the gw1-elected URL state.  On the
    conservative side: if we have NO valid leader info (cold start
    failed, gw1 unreachable, etc.), default to NOT-leader.  Loss of
    contact with gw1 is exactly when we DON'T want N servers each
    deciding they're in charge.
    """
    if pin is not None:
        return pin.strip().lower() == this_host.lower()
    if state.elected is None:
        return False
    return state.elected.lower() == this_host.lower()


# ── Watermark persistence ────────────────────────────────────────────────────

def read_watermark(path: Path) -> Optional[datetime]:
    """Return the persisted UTC datetime or None on first-run / corrupt
    file.  Caller decides the cold-start fallback (typically `now - 5 min`).
    """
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
        logger.warning("watermark contents not ISO 8601 (%r); cold-starting", raw)
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def write_watermark(path: Path, ts: datetime) -> None:
    """Atomically replace the watermark file with the given UTC timestamp."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(ts.astimezone(timezone.utc).isoformat() + "\n")
    tmp.replace(path)


# ── Spot fetch + forwarding ─────────────────────────────────────────────────

@dataclass
class PskRow:
    """A single psk.spots row, normalized for the forwarder hot path."""
    time: datetime
    ingested_at: datetime
    mode: str
    rx_sign: str
    rx_loc: str
    tx_call: str
    grid: str
    frequency: int        # Hz (absolute)
    snr_db: Optional[int]
    dt: Optional[float]
    message: str = ""


def fetch_pending(
    ch_client,
    *,
    since: datetime,
    batch_size: int,
    until: Optional[datetime] = None,
    desc: bool = False,
    db: str = "psk",
    table: str = "spots",
) -> List[PskRow]:
    """Pull up to `batch_size` rows from psk.spots newer than `since`.

    Filter: ``forward_to_pskreporter = 1``.  Rows missing rx_sign or
    tx_call are quietly skipped — those aren't sendable to PSKReporter
    (no station-of-origin or no caller).  Time-ordering keeps the
    watermark advance simple.

    `until` bounds ingested_at from above, inclusive; `desc` reads newest
    first (the backlog, forward_cursor.py).  The result's `.fetched` is
    the row count BEFORE the skip above: whether a fetch hit its LIMIT is
    decided on that, never on what survived the skip (a pass that dropped
    one unsendable row looked short, and the loop slept instead of
    draining).

    jt9's a7 decodes (message ends in " a7") are never sent: until a
    station has HamSCI/psk-recorder#8, its a7 pass uses the wrong history
    and reports stations that were not there.  Remove the filter when
    stations send a7 decodes that can be trusted.
    """
    order = ("ORDER BY ingested_at DESC, mode, rx_sign, time, frequency "
             if desc else "ORDER BY ingested_at, mode, rx_sign, time, frequency ")
    sql = (
        f"SELECT time, ingested_at, mode, rx_sign, rx_loc, tx_call, "
        f"grid, frequency, snr_db, dt, message "
        f"FROM {db}.{table} "
        f"WHERE forward_to_pskreporter = 1 "
        f"  AND ingested_at > %(since)s "
        f"  AND NOT endsWith(message, ' a7') "
        + ("  AND ingested_at <= %(until)s " if until is not None else "")
        + order + "LIMIT %(lim)s"
    )
    params = {"since": since, "lim": batch_size}
    if until is not None:
        params["until"] = until
    rows = ch_client.execute(sql, params)
    out = _Fetched()
    out.fetched = len(rows)
    if rows:
        last = rows[-1][1]
        out.last_ingested = last if last.tzinfo else last.replace(tzinfo=timezone.utc)
    for r in rows:
        (rtime, ringested, rmode, rxs, rxl, txc,
         grid, freq, snr, dt) = r[:10]
        if not rxs or not txc:
            continue
        # ch-driver returns naive datetimes assuming the column's TZ
        # (DateTime is UTC by our schema); normalize to UTC-aware for
        # downstream arithmetic.
        if rtime.tzinfo is None:
            rtime = rtime.replace(tzinfo=timezone.utc)
        if ringested.tzinfo is None:
            ringested = ringested.replace(tzinfo=timezone.utc)
        out.append(PskRow(
            time=rtime, ingested_at=ringested, mode=str(rmode or "").lower(),
            rx_sign=str(rxs), rx_loc=str(rxl or ""),
            tx_call=str(txc), grid=str(grid or ""),
            frequency=int(freq or 0),
            snr_db=int(snr) if snr is not None else None,
            dt=float(dt) if dt is not None else None,
            message=str(r[10] or "") if len(r) > 10 else "",
        ))
    return out


class _Fetched(list):
    """Rows, plus how many the query returned and the last one's
    ingested_at, both counted before unsendable rows were skipped."""
    fetched: int = 0
    last_ingested: Optional[datetime] = None


def newest_ingested(ch_client, *, since: datetime, db: str = "psk",
                    table: str = "spots") -> Optional[datetime]:
    """The newest forwardable ingested_at after `since`, or None."""
    got = ch_client.execute(
        f"SELECT max(ingested_at) FROM {db}.{table} "
        f"WHERE forward_to_pskreporter = 1 AND ingested_at > %(since)s",
        {"since": since})
    t = got[0][0] if got and got[0] else None
    if t is None or getattr(t, "year", 1970) <= 1970:
        return None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


PSK_REPORTER_DB    = "psk"
PSK_REPORTER_TABLE = "reporter"


def load_declared_identities(ch_client, *, db: str = PSK_REPORTER_DB,
                             table: str = PSK_REPORTER_TABLE
                             ) -> Dict[str, Dict[str, str]]:
    """PSKReporter identities STATIONS declared, via `routing.json` at ingest.

    Keyed on `rx_sign`, which in `psk.spots` already names ONE receiver
    (`AC0G/B4`, `W3USR/02`) rather than a site — unlike `wsprdaemon.spots`,
    where the receiver is a separate `rx_id`.

    A query failure returns {} rather than raising.  The fallback is each
    row's own rx_sign and grid, which is the identity the station would
    have used posting directly, so a degraded read cannot MOVE anyone's
    credit — it can only fail to honour a requested merge.
    """
    sql = (f"SELECT `key`, argMax(`call`, updated_at), "
           f"argMax(grid, updated_at) FROM {db}.{table} GROUP BY `key`")
    try:
        rows = ch_client.execute(sql)
    except Exception as exc:                        # noqa: BLE001
        logger.warning("declared PSKReporter identities unreadable (%s) — "
                       "reporting under each row's own rx_sign", exc)
        return {}
    out: Dict[str, Dict[str, str]] = {}
    for key, call, grid in rows:
        if key and call:
            out[str(key)] = {"call": str(call), "grid": str(grid or "")}
    if out:
        logger.info("%d declared PSKReporter identit%s loaded",
                    len(out), "y" if len(out) == 1 else "ies")
    return out


def reporter_for(row: "PskRow",
                 overrides: Optional[Dict[str, Dict[str, str]]] = None
                 ) -> Tuple[str, str]:
    """The (callsign, grid) this row is reported to PSKReporter UNDER.

    ⛔ THE DEFAULT IS THE ROW'S OWN IDENTITY, UNMERGED.  Posting through
    this server must not change who gets the credit or where they are
    placed on the map; a station that moves onto the proxy keeps exactly
    the identity it used posting directly.

    ⛔ MERGING IS A DECLARATION, NEVER AN INFERENCE.  Two receivers merge
    because their operator declared the SAME identity for both — that is
    what "merge, and merge with what?" means as data.  It is never
    derived from a shared callsign prefix: `AC0G/B4` is in Missouri and
    `AC0G/ND` is in North Dakota, 1,100 km apart, and on 2026-10-27
    psk.spots additionally carried ND at B4's grid — so a (base-call,
    grid) rule collapsed two separate sites into one reporter at one
    location and de-duplicated one against the other.

    `PSKREPORTER_FORWARDER_MERGE_BASE=1` restores the old fleet-wide
    strip-the-suffix behaviour for receivers that declared nothing.  It
    defaults OFF and is kept only as an operator escape hatch.
    """
    decl = (overrides or {}).get(row.rx_sign)
    if decl and decl.get("call"):
        return decl["call"], (decl.get("grid") or row.rx_loc)
    if _merge_base_enabled():
        return row.rx_sign.split("/", 1)[0], row.rx_loc
    return row.rx_sign, row.rx_loc


def _merge_base_enabled() -> bool:
    return os.environ.get(
        "PSKREPORTER_FORWARDER_MERGE_BASE", "0"
    ).strip().lower() in ("1", "true", "yes", "on")



PSK_SOFTWARE_TABLE = "software"


def load_declared_software(ch_client, *, db: str = PSK_REPORTER_DB,
                           table: str = PSK_SOFTWARE_TABLE) -> Dict[str, str]:
    """decodingSoftware strings STATIONS declared, keyed on `rx_sign`.

    Written at ingest from the tar's CLIENT_SOFTWARE declaration
    (`psk.software`, spot-software-name-sigmond): a SigMonD station's
    receivers read `SigMonD 3.99`.  A receiver with no row keeps
    forward_software().  A query failure returns {}, which is exactly the
    behaviour before the table existed.
    """
    sql = (f"SELECT `key`, argMax(software, updated_at) "
           f"FROM {db}.{table} GROUP BY `key`")
    try:
        rows = ch_client.execute(sql)
    except Exception as exc:                        # noqa: BLE001
        logger.warning("declared PSKReporter software unreadable (%s) — "
                       "reporting %s for every receiver", exc, forward_software())
        return {}
    return {str(k): str(v) for k, v in rows if k and v}


def forward_software() -> str:
    """The decoding-software name PSKReporter shows for forwarded spots.
    Without it ftlib reports its own default, "N1DQ-KA9Q-Radio/1.4"."""
    return os.environ.get("PSKREPORTER_FORWARD_SOFTWARE", "WD_4.0")


def _report_software(inst, software: str) -> None:
    """Make an older ftlib (software name hardcoded in
    Uploader.getReceiverInformation) report ``software`` instead.  Builds
    the same receiver record that ftlib does, from the uploader's own
    helpers, with only the software string changed."""
    uploader = getattr(inst, "uploader", None)
    if uploader is None or not hasattr(uploader, "encodeString"):
        logger.warning("ftlib PskReporter has no uploader; reporting its default software name")
        return
    uploader_cls = type(uploader)

    def getReceiverInformation():
        st = uploader.station
        body = [
            b
            for s in [st["callsign"], st["grid"], software, st.get("antenna", "")]
            for b in uploader.encodeString(s or "")
        ]
        body = uploader.pad(body, 4)
        return bytes(
            uploader_cls.receiverDelimiter + list((len(body) + 4).to_bytes(2, "big")) + body
        )

    uploader.getReceiverInformation = getReceiverInformation

def _pskreporter_for_station(
    cache: Dict[Tuple[str, str], object],
    *,
    rx_sign: str,
    rx_loc: str,
    dummy: bool,
    software: Optional[str] = None,
):
    """Get or create the ftlib PskReporter instance for this rx station.

    ``software`` is the receiver's DECLARED decodingSoftware
    (load_declared_software), or None for forward_software().  ftlib fixes
    the string per instance, so a declared one is part of the cache key:
    a station that moves to a new release gets a new instance.  An
    undeclared receiver keeps the (callsign, grid) key it always had.

    One instance per (callsign, grid) — the library is keyed on the
    reporter's identity.  Two receivers share an instance only when they
    resolve to the SAME identity, which is what a declared merge means;
    ftlib's spotEquals then de-duplicates across them, and that pooling
    is exactly why an ACCIDENTAL shared identity is destructive.

    Antenna tag identifies the forwarder path explicitly so the audit
    trail is unambiguous.
    """
    # ⛔ The identity is RESOLVED BY THE CALLER (see reporter_for) and
    # arrives here already decided.  This function must not re-derive it:
    # the old code stripped the callsign suffix itself, which is how
    # AC0G/B4 (Missouri) and AC0G/ND (North Dakota) came to share one
    # instance — and therefore one map pin and one dedup pool.
    key = (rx_sign, rx_loc) if not software else (rx_sign, rx_loc, software)
    inst = cache.get(key)
    if inst is None:
        from pskreporter import PskReporter   # ftlib-pskreporter
        PskReporter.interval = upload_interval_sec()
        kwargs = dict(
            callsign=rx_sign,
            grid=rx_loc,
            antenna="wsprdaemon-forwarded",
            dummy=dummy,
            # TCP path: ftlib's tcp_upload() opens a session per upload
            # and reports server-side errors back (UDP is silent on
            # rejection).  Matches what the producer's hs-uploader
            # PskReporterTcp transport uses, so server-side dedup on
            # PSKReporter's end has identical session-id behavior.
            tcp=True,
        )
        software = software or forward_software()
        try:
            inst = PskReporter(software=software, **kwargs)
        except TypeError:
            # ftlib before pjsg/ftlib-pskreporter#18 has no software=
            # (and newer ftlib dropped the dt= field this module sends).
            inst = PskReporter(**kwargs)
            _report_software(inst, software)
        cache[key] = inst
    return inst


def flush_on_stop(cache: Dict[Tuple[str, str], object], *,
                  deadline_sec: float = FLUSH_ON_STOP_SEC) -> Tuple[int, int]:
    """Send every reporter's queued spots now; return (sent, unsent).

    ⛔ ftlib holds spots IN MEMORY for up to one upload interval (300 s)
    on non-daemon threading.Timer threads, and the watermark moved when
    they were ENQUEUED.  So a stop that does not flush loses them for
    good, and the next leader starts after them.  Worse, those timers kept
    the interpreter alive after run_loop returned, so systemd SIGKILLed us
    at its stop timeout: every stop was a kill (wd30, 2026-12-20: 34,339
    rows enqueued, 0 uploaded).  close() cancels the timer and uploads.

    The instances upload in parallel on daemon threads, bounded by
    deadline_sec, so one unreachable PSKReporter connection cannot hold
    the stop past systemd's timeout.
    """
    def pending(inst) -> int:
        return len(getattr(inst, "spots", None) or [])

    insts = list(cache.values())
    queued = sum(pending(i) for i in insts)
    if not insts:
        return 0, 0
    logger.warning("stop: flushing %d queued spot(s) from %d reporter(s)",
                   queued, len(insts))

    def close(inst):
        try:
            if hasattr(inst, "close"):
                inst.close()
            else:   # very old ftlib
                inst.cancelTimer()
                inst.upload()
        except Exception:
            logger.exception("stop: flush failed for %s",
                             getattr(inst, "station", inst))

    threads = [threading.Thread(target=close, args=(i,), daemon=True,
                                name="psk-flush") for i in insts]
    for t in threads:
        t.start()
    end = time.monotonic() + deadline_sec
    for t in threads:
        t.join(max(0.0, end - time.monotonic()))
    stuck = sum(t.is_alive() for t in threads)
    unsent = sum(pending(i) for i in insts)
    if stuck or unsent:
        logger.error("stop: %d spot(s) NOT sent to PSKReporter%s; they are "
                     "lost (the watermark is past them)", unsent,
                     f", {stuck} reporter(s) still uploading after "
                     f"{deadline_sec:.0f} s" if stuck else "")
    else:
        logger.warning("stop: flushed %d spot(s)", queued)
    return queued - unsent, unsent


def software_for_identity(call: str,
                          overrides: Optional[Dict[str, Dict[str, str]]],
                          software: Optional[Dict[str, str]]) -> Optional[str]:
    """The ONE declared decodingSoftware a reporter identity reports as.

    ⛔ ONE PER IDENTITY, NEVER ONE PER RECEIVER.  The software is part of
    the PskReporter instance key (ftlib fixes it per instance), and ftlib
    de-duplicates only inside an instance.  Receivers merged under one call
    that declare different software -- KFS on 2026-12-24, some hosts on
    SigMonD and one still on wsprdaemon 4.0 -- would each get an instance
    and PSKReporter would get every shared spot once per instance.

    Chosen from the declarations of EVERY receiver that resolves to `call`
    (not from this pass's rows), so the choice holds from pass to pass and
    the instance does not flip.  Mixed declarations pick the highest string,
    which is deterministic; mixed releases inside one site are a transient
    of an upgrade.  None means no receiver of `call` declared any, and the
    instance keeps its classic (call, grid) key.
    """
    if not software:
        return None
    cands = set()
    for rx, sw in software.items():
        if not sw:
            continue
        decl = (overrides or {}).get(rx)
        if decl and decl.get("call"):
            rx_call = decl["call"]
        elif _merge_base_enabled():
            rx_call = rx.split("/", 1)[0]
        else:
            rx_call = rx
        if rx_call == call:
            cands.add(sw)
    return max(cands) if cands else None


def forward_rows(
    rows: Sequence[PskRow],
    *,
    psk_cache: Dict[Tuple[str, str], object],
    overrides: Optional[Dict[str, Dict[str, str]]] = None,
    dummy: bool = False,
    software: Optional[Dict[str, str]] = None,
) -> int:
    """Enqueue rows into PskReporter (ftlib).  Returns count enqueued.

    ``software`` maps a row's own rx_sign to its station's declared
    decodingSoftware (load_declared_software).  Each reporter identity
    reports ONE of them (software_for_identity), so merged receivers share
    one instance and one dedup pool; an identity none of whose receivers
    declared reports forward_software(), as before.

    Skips rows with an unrecognized mode and rows missing the spot
    timestamp.  Doesn't block on actual delivery — the library has
    its own background timer that fans out to UDP.
    """
    enq = 0
    sw_by_call: Dict[str, Optional[str]] = {}
    for row in rows:
        mode_up = _MODE_MAP.get(row.mode)
        if mode_up is None:
            logger.debug("skipping unrecognized mode %r", row.mode)
            continue
        try:
            call, grid = reporter_for(row, overrides)
            if call not in sw_by_call:
                sw_by_call[call] = software_for_identity(
                    call, overrides, software)
            inst = _pskreporter_for_station(
                psk_cache, rx_sign=call, rx_loc=grid, dummy=dummy,
                software=sw_by_call[call],
            )
            inst.spot(
                callsign=row.tx_call,
                frequency=row.frequency,
                mode=mode_up,
                timestamp=row.time.timestamp(),
                db=row.snr_db,
                locator=row.grid or None,
                dt=row.dt,
            )
            enq += 1
        except Exception:
            logger.exception("PskReporter enqueue failed for %s/%s",
                             row.rx_sign, row.tx_call)
    return enq


# ── Plausibility check (report only) ────────────────────────────────────────

CHECK_MODES = ("off", "report")
CHECK_TABLE = "psk.spot_check"
CHECK_SUMMARY_SEC = 3600
CHECK_RETRY_SEC = 300
CHECK_CLOSE_SEC = 5        # wait for the last write; systemd allows 180 in all
CHECK_MAX_UNWRITTEN = 50000
_HERE = Path(__file__).resolve().parent


def check_mode(raw: Optional[str]) -> str:
    mode = (raw or "off").strip().lower()
    if mode not in CHECK_MODES:
        logger.warning("spot check: %r is not one of %s; leaving it off",
                       raw, "/".join(CHECK_MODES))
        return "off"
    return mode


class SpotCheck:
    """Runs psk_plausibility beside the posting and records what it would
    have withheld in psk.spot_check.

    ⛔ It never decides what is posted, and no failure of its own may reach
    the posting loop: every entry point catches, warns, and gives up.  All
    its database work, the history read and the writes, runs on its own
    threads and connections, so a hung database cannot hold up posting.
    Spots seen before the history is in are learned from but not judged.
    """

    def __init__(self, ch_client_factory, *, hold_sec: int = pp.HOLD_SEC,
                 history_sec: int = pp.HISTORY_SEC,
                 retry_sec: float = CHECK_RETRY_SEC,
                 close_sec: float = CHECK_CLOSE_SEC) -> None:
        self._factory = ch_client_factory
        self._retry_sec = retry_sec
        self._closed = threading.Event()
        self._hold_sec = hold_sec
        self._history_sec = history_sec
        self._history: Optional[list] = None
        self._close_sec = close_sec
        self._unwritten: List[dict] = []
        self._lost = 0
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._writer: Optional[threading.Thread] = None
        self._counts: Dict[Tuple[str, str], int] = {}
        self._summary_at = time.monotonic() + CHECK_SUMMARY_SEC
        self.checker: Optional[pp.Checker] = None
        self.thread: Optional[threading.Thread] = None

    def start(self, *, until: datetime) -> None:
        try:
            self.checker = pp.Checker(
                pp.Countries.load(_HERE / "data" / "cty.dat"),
                hold_sec=self._hold_sec, history_sec=self._history_sec)
            self.thread = threading.Thread(
                target=self._load, args=(until,), name="spot-check-history",
                daemon=True)
            self.thread.start()
            self._writer = threading.Thread(
                target=self._write_loop, name="spot-check-writer", daemon=True)
            self._writer.start()
        except Exception:                           # noqa: BLE001
            self._off("could not start")

    def _load(self, until: datetime) -> None:
        """Read the history, trying again until it works or we stop."""
        warned = False
        while not self._closed.is_set():
            try:
                self._history = self._read_history(until)
                return
            except Exception as exc:                # noqa: BLE001
                (logger.debug if warned else logger.warning)(
                    "spot check: history unreadable (%s); nothing is judged "
                    "until it is; trying again every %d s", exc, self._retry_sec)
                warned = True
            self._closed.wait(self._retry_sec)

    def _read_history(self, until: datetime) -> list:
        ch = self._factory()
        ddl = (_HERE / "schema" / "psk_spot_check.sql").read_text()
        ch.execute("\n".join(ln for ln in ddl.splitlines()
                             if not ln.lstrip().startswith("--")).strip().rstrip(";"))
        t0 = time.monotonic()
        rows = ch.execute(
            "SELECT upper(tx_call) AS call, upper(substring(grid, 1, 4)) AS g, "
            f"groupUniqArray({pp.CAP})(rx_sign), "
            "uniq(toStartOfInterval(time, INTERVAL 5 SECOND)), "
            "min(time), max(time) FROM psk.spots "
            "WHERE time > %(low)s AND ingested_at <= %(until)s "
            "AND forward_to_pskreporter = 1 AND tx_call != '' "
            "GROUP BY call, g",
            {"low": until - timedelta(seconds=self._history_sec),
             "until": until})
        logger.info("spot check: history of %d callsign/grid pairs read in "
                    "%.1f s", len(rows), time.monotonic() - t0)
        return rows

    def observe(self, rows: Sequence[PskRow]) -> None:
        """Judge rows that were just posted."""
        if self.checker is None:
            return
        try:
            if self._history is not None:
                self.checker.merge_history(self._history)
                self._history = None
            self._record(self.checker.observe(rows))
            if time.monotonic() >= self._summary_at:
                self._summary_at = time.monotonic() + CHECK_SUMMARY_SEC
                logger.info("spot check (report only): %s", self.summary())
                self._counts = {}
        except Exception:                           # noqa: BLE001
            self._off("failed")

    def learn(self, rows: Sequence[PskRow]) -> None:
        """Backlog rows: history, not judged (they come newest first)."""
        if self.checker is None:
            return
        try:
            self.checker.learn(rows)
        except Exception:                           # noqa: BLE001
            self._off("failed")

    def summary(self) -> str:
        n = "; ".join(f"{o} {r} {k}" for (o, r), k in sorted(self._counts.items()))
        return (f"{self.checker.judged} judged since start, "
                f"{self.checker.waiting()} waiting; {n or 'nothing questioned'}"
                + (f"; {len(self._unwritten)} not written yet"
                   if self._unwritten else "")
                + (f"; {self._lost} LOST, the table is missing them"
                   if self._lost else ""))

    def close(self) -> None:
        """Record what still waits, then forget everything."""
        checker, self.checker = self.checker, None
        try:
            if checker is not None:
                self._record(checker.close())
        except Exception as exc:                    # noqa: BLE001
            logger.warning("spot check: close failed: %s", exc)
        self._closed.set()
        self._wake.set()
        if self._writer is not None:
            self._writer.join(self._close_sec)
        if self._unwritten:
            logger.warning("spot check: stopped with %d outcome(s) not written",
                           len(self._unwritten))

    def _record(self, outcomes: Sequence["pp.Outcome"]) -> None:
        """Queue outcomes for the writer thread."""
        if not outcomes:
            return
        now = datetime.now(timezone.utc).replace(microsecond=0)
        rows = [{
            "time": o.row.time, "checked_at": now, "mode": o.row.mode,
            "rx_sign": o.row.rx_sign, "tx_call": o.row.tx_call,
            "grid": o.row.grid, "frequency": o.row.frequency,
            "snr_db": o.row.snr_db, "message": o.row.message,
            "outcome": o.outcome, "reason": o.reason, "detail": o.detail,
            "waited_s": o.waited_s, "mode_run": "report", "version": VERSION,
        } for o in outcomes]
        for o in outcomes:
            k = (o.outcome, o.reason)
            self._counts[k] = self._counts.get(k, 0) + 1
        with self._lock:
            room = max(0, CHECK_MAX_UNWRITTEN - len(self._unwritten))
            self._unwritten += rows[:room]
            self._lost += len(rows) - len(rows[:room])
        self._wake.set()

    def _write_loop(self) -> None:
        """Write queued outcomes, keeping them until ClickHouse has them."""
        ch, warned = None, False
        while True:
            self._wake.wait()
            self._wake.clear()
            while self._unwritten:
                with self._lock:
                    rows = list(self._unwritten)
                try:
                    if ch is None:
                        ch = self._factory()
                    ch.execute(f"INSERT INTO {CHECK_TABLE} "
                               f"({', '.join(rows[0])}) VALUES", rows)
                    with self._lock:
                        del self._unwritten[:len(rows)]
                    warned = False
                except Exception as exc:            # noqa: BLE001
                    ch = None
                    (logger.debug if warned else logger.warning)(
                        "spot check: %d outcome(s) not written yet (%s); "
                        "trying again every %s s", len(rows), exc, self._retry_sec)
                    warned = True
                    if self._closed.wait(self._retry_sec):
                        return
            if self._closed.is_set():
                return

    def _off(self, what: str) -> None:
        self.checker = None
        logger.exception("spot check %s; it is off until the next start. "
                         "Posting is not affected.", what)


# ── Main loop ───────────────────────────────────────────────────────────────

@dataclass
class ForwarderConfig:
    this_host: str
    elector_urls: List[str] = field(default_factory=lambda: fe.elector_urls(SERVICE))
    watermark_path: Path = DEFAULT_WATERMARK_PATH
    ch_host: str = DEFAULT_DB_HOST
    ch_port: int = DEFAULT_DB_NATIVE_PORT
    ch_user: str = "default"
    ch_password: str = ""
    batch_size: int = DEFAULT_BATCH
    poll_sec: int = DEFAULT_POLL_SEC
    leader_poll_sec: int = DEFAULT_LEADER_POLL_SEC
    dummy: bool = False
    # Optional static leader override — when set, skips the gw1 URL
    # fetch entirely and treats this_host as the leader iff it matches
    # this value.  Used during the wd30-only staging rollout before
    # the gw1 elector is stood up.
    pin_leader: Optional[str] = None
    psk_cache: Dict[Tuple[str, str], object] = field(default_factory=dict)
    # Newest-first catch-up (forward_cursor.py); 0 = off.  Off in this
    # object, DEFAULT_CATCHUP_AFTER_SEC from the command line.
    catchup_after_sec: int = 0
    backlog_batch: int = DEFAULT_BACKLOG_BATCH
    check: str = "off"                # CHECK_MODES


def run_loop(cfg: ForwarderConfig, *, ch_client_factory=None) -> int:
    """Main polling loop.  Returns the exit code on a clean stop."""
    if ch_client_factory is None:
        from clickhouse_driver import Client as _Cl
        def ch_client_factory():
            return _Cl(
                host=cfg.ch_host, port=cfg.ch_port,
                user=cfg.ch_user, password=cfg.ch_password,
                send_receive_timeout=60,
            )

    ch = ch_client_factory()
    watermark = read_watermark(cfg.watermark_path)
    if watermark is None:
        watermark = datetime.now(timezone.utc) - timedelta(seconds=COLD_START_LOOKBACK_SEC)
        logger.info("cold start: watermark seeded to %s", watermark.isoformat())

    leader = LeaderState()
    status = fe.Heartbeat(ch_client_factory, SERVICE, cfg.this_host, VERSION,
                          log=logger.warning).start()
    role_path = cfg.watermark_path.with_name("role")
    last_role = fe.read_role(role_path)
    backlog = fc.Backlog.load(cfg.watermark_path.with_name("backlog.json"),
                              log=logger.error)
    if backlog:
        logger.warning("backlog to catch up, newest first: %s",
                       backlog.rows_pending_hint())
    # Until the first clean pass, "last good" is the start (see wsprnet's).
    last_ok: Optional[datetime] = datetime.now(timezone.utc)
    was_leader: Optional[bool] = None
    spot_check: Optional[SpotCheck] = None
    if cfg.pin_leader is not None:
        logger.info(
            "leader: static pin to %r — gw1 elector URL fetch skipped",
            cfg.pin_leader,
        )
    while not _STOP:
        now = time.monotonic()
        # In pin mode, skip the URL fetch entirely; is_self_leader honors
        # cfg.pin_leader as the source of truth.
        if cfg.pin_leader is None and (
            now - leader.last_fetch >= cfg.leader_poll_sec
            or leader.elected is None
        ):
            docs = fetch_documents(cfg.elector_urls)
            if not docs:
                # No elector reachable: keep the last decision (see
                # forward_election.py).
                leader.last_error = "no elector reachable"
                logger.warning("no elector document; current=%r", leader.elected)
            elif leader.vote.update(docs):
                logger.warning("election: leader %r → %r (%d elector(s))",
                               leader.vote.previous, leader.vote.leader, len(docs))
            leader.elected = leader.vote.leader
            leader.last_fetch = now

        is_leader = is_self_leader(leader, this_host=cfg.this_host,
                                   pin=cfg.pin_leader)
        if is_leader != was_leader:
            if is_leader and cfg.pin_leader is None and not cfg.dummy:
                # ⛔ fallback 0: PSKReporter has no skip-known filter, so an
                # unknown predecessor means our own cursor, never a replay.
                start, why = fe.promotion_start(
                    leader.vote, this_host=cfg.this_host, last_role=last_role,
                    own=watermark, now=datetime.now(timezone.utc), fallback_s=0)
                if start != watermark:
                    logger.warning("promoted: starting at %s, %s (own "
                                   "watermark was %s)", start.isoformat(),
                                   why, watermark.isoformat())
                    watermark = start
                    write_watermark(cfg.watermark_path, watermark)
                if last_role != "leader":
                    backlog.clear()
            if spot_check is not None:
                spot_check.close()
                spot_check = None
            role = ("dry-run" if cfg.dummy else "leader") if is_leader else "idle"
            if role != last_role:
                fe.write_role(role_path, role, log=logger.warning)
                last_role = role
            was_leader = is_leader
        oldest = backlog.oldest()
        status.update(role=last_role or "idle",
                      posted=(min(oldest, watermark) if oldest else watermark)
                      if last_role == "leader" else None,
                      ok=last_ok, error=leader.last_error or "")

        if not is_leader:
            # Idle.  Keep watermark fresh so failover finds a small
            # lookback window, not a year-old replay.
            # ⛔ To the NEWEST row.  This used fetch_pending(batch_size=1),
            # which is the OLDEST row after the cursor: an idle server
            # crept forward one row per poll while ~10,000 arrived a
            # minute (wd10/wd20, 2026-12-18).
            try:
                new_wm = newest_ingested(ch, since=watermark)
                if new_wm is not None and new_wm > watermark:
                    watermark = new_wm
                    write_watermark(cfg.watermark_path, watermark)
            except Exception as exc:
                logger.warning("idle-watermark refresh failed: %s", exc)
            _interruptible_sleep(cfg.poll_sec)
            continue

        # Leader path.  ⚡ Newest first when behind: set the gap aside and
        # post live rows first, then one backlog batch (forward_cursor.py).
        split = fc.floor_second(datetime.now(timezone.utc) - timedelta(seconds=60))
        if fc.should_set_aside(watermark, split, cfg.catchup_after_sec) \
                and backlog.set_aside(watermark, split):
            logger.warning("behind by %s: set aside %s..%s to send newest "
                           "first; live rows go first from here",
                           split - watermark, watermark.isoformat(),
                           split.isoformat())
            watermark = split
            write_watermark(cfg.watermark_path, watermark)

        # After the split, so the history covers a gap just set aside.
        if spot_check is None and cfg.check == "report":
            spot_check = SpotCheck(ch_client_factory)
            spot_check.start(until=watermark)

        def whole_group(t):
            return fetch_pending(ch, since=t - fc.ONE_SECOND,
                                 batch_size=10 ** 7, until=t)
        try:
            raw = fetch_pending(ch, since=watermark, batch_size=cfg.batch_size)
            # ⛔ Never stop the cursor inside one ingested_at value.
            rows, full, bound = fc.trim_group(
                raw, cfg.batch_size, fetched=getattr(raw, "fetched", None),
                edge=getattr(raw, "last_ingested", None),
                fetch_group=whole_group)
        except Exception as exc:
            logger.exception("fetch_pending failed: %s", exc)
            _interruptible_sleep(cfg.poll_sec)
            continue
        last_ok = datetime.now(timezone.utc)
        if rows:
            overrides = load_declared_identities(ch)
            declared_sw = load_declared_software(ch)
            enq = forward_rows(rows, psk_cache=cfg.psk_cache,
                               overrides=overrides, dummy=cfg.dummy,
                               software=declared_sw)
            logger.info("leader: enqueued %d/%d rows; watermark now %s",
                        enq, len(rows), (bound or max(r.ingested_at for r in rows)).isoformat())
        new_wm = bound if full else (max(r.ingested_at for r in rows) if rows else None)
        if new_wm is not None and new_wm > watermark:
            watermark = new_wm
            write_watermark(cfg.watermark_path, watermark)
        # After posting, so a slow check can delay nothing already queued.
        if spot_check is not None and rows:
            spot_check.observe(rows)
        if backlog:
            more = _backlog_step(ch, cfg, backlog, spot_check)
            full = full or more
        # If we got a full batch, loop again immediately to drain.
        if full:
            continue
        _interruptible_sleep(cfg.poll_sec)
    status.stop()
    logger.info("stop requested; exiting")
    flush_on_stop(cfg.psk_cache)
    if spot_check is not None:
        spot_check.close()
    return 0


def _backlog_step(ch, cfg: ForwarderConfig, backlog: "fc.Backlog",
                  spot_check: Optional[SpotCheck] = None) -> bool:
    """Send one batch of the newest backlog range, newest first.  True
    while more backlog remains."""
    r = backlog.ranges[0]

    def whole_group(t):
        return fetch_pending(ch, since=t - fc.ONE_SECOND,
                             batch_size=10 ** 7, until=t)
    try:
        raw = fetch_pending(ch, since=r.low, until=r.high,
                            batch_size=cfg.backlog_batch, desc=True)
        rows, full, bound = fc.trim_group(
            raw, cfg.backlog_batch, desc=True,
            fetched=getattr(raw, "fetched", None),
            edge=getattr(raw, "last_ingested", None), fetch_group=whole_group)
    except Exception as exc:
        logger.warning("backlog fetch failed: %s", exc)
        return False
    if not full and not rows:
        backlog.finish_current()
        logger.warning("backlog range %s..%s done", r.low.isoformat(),
                       r.high.isoformat())
        return bool(backlog)
    overrides = load_declared_identities(ch)
    enq = forward_rows(rows, psk_cache=cfg.psk_cache, overrides=overrides,
                       dummy=cfg.dummy) if rows else 0
    if spot_check is not None and rows:
        spot_check.learn(rows)
    # Complete down through `bound`; next time start just below it.
    nxt = bound - fc.ONE_SECOND if full else None
    if nxt is None:
        backlog.finish_current()
    else:
        backlog.done_through(nxt)
    logger.info("backlog: enqueued %d/%d rows, newest first; %s", enq,
                len(rows), "pending: " + backlog.rows_pending_hint()
                if backlog else "caught up")
    return bool(backlog)


def _interruptible_sleep(seconds: float) -> None:
    """Sleep in small chunks so SIGTERM unblocks within ~1 s."""
    end = time.monotonic() + seconds
    while not _STOP and time.monotonic() < end:
        time.sleep(min(1.0, end - time.monotonic()))


# ── CLI ─────────────────────────────────────────────────────────────────────

def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(
        description="PSKReporter forwarder (Phase 2 PR 2)")
    p.add_argument("--this-host", required=True,
                   help="this server's short hostname (e.g. wd10, wd20, wd30); "
                        "compared case-insensitively to the leader file")
    p.add_argument("--elector", action="append", default=None,
                   help="gateway elector address, repeat (default: "
                        + " ".join(fe.DEFAULT_ELECTOR_HOSTS)
                        + "; env PSKREPORTER_FORWARDER_ELECTORS, space-separated)")
    p.add_argument("--watermark-path", default=str(DEFAULT_WATERMARK_PATH),
                   type=Path,
                   help=f"watermark file (default: {DEFAULT_WATERMARK_PATH})")
    p.add_argument("--clickhouse-host", default=DEFAULT_DB_HOST)
    p.add_argument("--clickhouse-port", type=int, default=DEFAULT_DB_NATIVE_PORT)
    p.add_argument("--clickhouse-user", default="default")
    p.add_argument("--clickhouse-password", default="")
    p.add_argument("--batch-size", type=int, default=DEFAULT_BATCH)
    p.add_argument("--poll-sec", type=int, default=DEFAULT_POLL_SEC)
    p.add_argument("--leader-poll-sec", type=int, default=DEFAULT_LEADER_POLL_SEC)
    p.add_argument("--dummy", action="store_true",
                   help="don't actually POST to PSKReporter (test mode); the "
                        "ftlib PskReporter prints spots to stdout instead")
    p.add_argument("--pin-leader", default=os.environ.get(
                       "PSKREPORTER_FORWARDER_PIN_LEADER"),
                   help="static leader override (short hostname): skip "
                        "the gw1 URL fetch entirely; treat THIS_HOST as "
                        "leader iff it matches this value. Used during "
                        "single-server staging rollouts before the gw1 "
                        "elector is in place. Also reads "
                        "PSKREPORTER_FORWARDER_PIN_LEADER env var.")
    p.add_argument("--catchup-after-sec", type=int,
                   default=int(os.environ.get(
                       "PSKREPORTER_FORWARDER_CATCHUP_AFTER_SEC")
                       or DEFAULT_CATCHUP_AFTER_SEC),
                   help="behind by more than this, send the gap newest "
                        "first after the live rows (0 = oldest first). "
                        "Env: PSKREPORTER_FORWARDER_CATCHUP_AFTER_SEC")
    p.add_argument("--check",
                   default=os.environ.get("PSKREPORTER_FORWARDER_CHECK"),
                   help="off (default) or report: judge each spot's "
                        "plausibility and record in psk.spot_check what would "
                        "be withheld.  Every spot is posted either way. "
                        "Env: PSKREPORTER_FORWARDER_CHECK")
    p.add_argument("--version", action="version", version=f"%(prog)s {VERSION}")
    p.add_argument("-v", "--verbose", action="count", default=0)
    args = p.parse_args(argv)

    level = logging.INFO if args.verbose == 0 else logging.DEBUG
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    _install_signal_handlers()

    cfg = ForwarderConfig(
        this_host=args.this_host.lower(),
        elector_urls=fe.elector_urls(SERVICE, args.elector or (
            os.environ.get("PSKREPORTER_FORWARDER_ELECTORS") or "").split()
            or fe.DEFAULT_ELECTOR_HOSTS),
        watermark_path=args.watermark_path,
        ch_host=args.clickhouse_host,
        ch_port=args.clickhouse_port,
        ch_user=args.clickhouse_user,
        ch_password=args.clickhouse_password,
        batch_size=args.batch_size,
        poll_sec=args.poll_sec,
        leader_poll_sec=args.leader_poll_sec,
        dummy=args.dummy,
        catchup_after_sec=max(0, args.catchup_after_sec),
        pin_leader=args.pin_leader,
        check=check_mode(args.check),
    )
    try:
        return run_loop(cfg)
    except BaseException:
        # A crash must not take the queued spots with it either.
        logger.exception("run_loop failed; flushing before exit")
        flush_on_stop(cfg.psk_cache)
        raise


if __name__ == "__main__":
    sys.exit(main())
