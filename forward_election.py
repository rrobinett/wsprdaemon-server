"""Who forwards: health rules, the electors' document, and the forwarders' vote.

Shared by forward_elector.py (gw1 and gw2) and both forwarders (wd10, wd20,
wd30).  Standard library only: the gateways run it on the system python.

WHY.  Dec 17-18 2026 wd30's root disk fell under the reflector's 25%-free
rule, both gateways queued everything meant for it, and wd30 stored nothing
for 16 h.  wd30 was the only forwarder (leadership pinned), so every proxied
station vanished from wsprnet, though wd10 and wd20 held every spot.  The old
elector would not have helped: it asked only whether wd30's ClickHouse port
answered, and it did, all night.

THE SHAPE.
  * An elector runs on EACH gateway.  Every PROBE_SEC it judges every
    candidate on three things and publishes them all, not just a winner:
      1. data reaches it: the gateway's own reflector queue to it is not
         stuck (oldest queued file younger than QUEUE_MAX_AGE_S);
      2. it stores the data: its newest forwardable row is no more than
         INGEST_BEHIND_S older than the freshest candidate's;
      3. its forwarder runs, and a leader makes progress.
    2 and 3 come from one row each forwarder writes to its own ClickHouse
    every poll (wsprdaemon.forwarder_status), read through the public
    read-only HTTP port, which can read wsprdaemon.* but not psk.*.
    A candidate turns unhealthy after FAIL_AFTER failed probes in a row and
    healthy again after RECOVER_AFTER passes: a flapping disk must not
    bounce wsprnet between servers.
  * Each forwarder reads every elector it can reach.  A candidate counts as
    healthy only if EVERY reachable elector says so (stations upload to
    both gateways, so a server one gateway cannot feed is missing that
    gateway's stations).  The leader is the first healthy candidate in
    PREFERENCE order.  All three forwarders read the same documents and so
    reach the same answer without talking to each other.
  * No elector reachable: keep the last decision.  A brief overlap of two
    leaders costs duplicates, which skip-known (wspr.rx) and wsprnet's own
    dedup absorb; a hole costs spots.
  * Handover: a newly promoted forwarder starts from the previous leader's
    POSTED point (its status row, as the electors publish it), never from
    its own idle watermark, which ran ahead of what the old leader posted.
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

# Rob, 2026-12-18: wd30 has the best upload bandwidth; wd20 next, wd10 last.
PREFERENCE = ("wd30", "wd20", "wd10")
SERVICES = ("wsprnet", "pskreporter")

PROBE_SEC = 60
FAIL_AFTER = 5          # ~5 min of failing probes demotes
RECOVER_AFTER = 30      # ~30 min of passing probes restores
QUEUE_MAX_AGE_S = 600   # reflector rsyncs every few seconds when healthy
INGEST_BEHIND_S = 900   # newest forwardable row vs the freshest candidate's
STATUS_STALE_S = 600    # a forwarder writes its row every poll
# A leader with work pending and no clean pass this long.  ⛔ Above the
# slowest PASS, not the slowest post: catch-up passes of 20,000 spots ran
# 18-41 min on wd30 2026-12-18 and report success only when they end.
LEADER_STALL_S = 2 * 3600
LEADER_BEHIND_S = 1800  # ...counts as stalled only once this far behind
DOC_STALE_S = 300       # an elector document older than this is ignored
HANDOVER_MAX_S = 48 * 3600
HANDOVER_FALLBACK_S = 24 * 3600
ELECTOR_PORT = 8098
DEFAULT_ELECTOR_HOSTS = ("10.112.0.1", "10.112.0.2")
STATUS_TABLE = "wsprdaemon.forwarder_status"

# service -> (table, the condition that marks a forwardable row); the
# forwarder reports the newest such row it sees in its status row.
SOURCES = {
    "wsprnet": ("wsprdaemon.spots", "proxy_upload = 1"),
    "pskreporter": ("psk.spots", "forward_to_pskreporter = 1"),
}

STATUS_DDL = (
    f"CREATE TABLE IF NOT EXISTS {STATUS_TABLE} ("
    "service LowCardinality(String), host LowCardinality(String), "
    "role LowCardinality(String), posted_through Nullable(DateTime64(3, 'UTC')), "
    "last_ok_at Nullable(DateTime('UTC')), "
    "newest_source Nullable(DateTime64(3, 'UTC')), last_error String, "
    "version String, updated_at DateTime('UTC')) "
    "ENGINE = ReplacingMergeTree(updated_at) ORDER BY (service, host) "
    "TTL updated_at + INTERVAL 30 DAY"
)


def elector_urls(service: str, hosts: Iterable[str] = DEFAULT_ELECTOR_HOSTS) -> List[str]:
    return [f"http://{h}:{ELECTOR_PORT}/{service}.json" for h in hosts]


def _iso(t: Optional[float]) -> Optional[str]:
    if t is None:
        return None
    return datetime.fromtimestamp(t, timezone.utc).isoformat()


def _epoch(v) -> Optional[float]:
    if v in (None, "", 0):
        return None
    if isinstance(v, (int, float)):
        return float(v) or None
    try:
        t = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except ValueError:
        return None
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return t.timestamp()


# ── What an elector observes ─────────────────────────────────────────────────

@dataclass
class Observation:
    """One probe of one candidate for one service.  Times are epoch seconds."""
    reachable: bool = True              # its ClickHouse answered
    error: str = ""
    queue_files: Optional[int] = None   # None: this gateway has no queue for it
    queue_oldest_age_s: Optional[float] = None
    newest_ingest: Optional[float] = None
    status_role: str = ""               # leader | idle | dry-run | "" (no row)
    status_updated: Optional[float] = None
    posted_through: Optional[float] = None
    last_ok_at: Optional[float] = None


def queue_state(queue_dir: Path, now: float):
    """(files, age of the oldest) of a reflector queue; (None, None) when absent."""
    try:
        entries = [e for e in queue_dir.iterdir() if e.name.endswith(".tbz")]
    except FileNotFoundError:
        return None, None
    # ⛔ The reflector ships and removes files while we look: one that is
    # gone by the stat() was not stuck.  Letting FileNotFoundError out
    # failed the whole probe (gw2, 2026-12-20 22:59Z).
    mtimes = []
    for e in entries:
        try:
            mtimes.append(e.stat().st_mtime)
        except FileNotFoundError:
            pass
    if not mtimes:
        return 0, 0.0
    return len(mtimes), max(0.0, now - min(mtimes))


def problems(obs: Observation, freshest_ingest: Optional[float], now: float) -> List[str]:
    """Why a candidate cannot lead this probe; empty when it can."""
    out = []
    if obs.queue_oldest_age_s is not None and obs.queue_oldest_age_s > QUEUE_MAX_AGE_S:
        out.append("gateway queue stuck: %d file(s), oldest %d min"
                   % (obs.queue_files or 0, obs.queue_oldest_age_s // 60))
    if not obs.reachable:
        out.append("ClickHouse did not answer: %s" % (obs.error or "?"))
        return out
    if freshest_ingest is not None and (
            obs.newest_ingest is None or freshest_ingest - obs.newest_ingest > INGEST_BEHIND_S):
        behind = (freshest_ingest - obs.newest_ingest) if obs.newest_ingest else None
        out.append("stores no new rows" if behind is None
                   else "newest row %d min behind the freshest server" % (behind // 60))
    if obs.status_updated is None or now - obs.status_updated > STATUS_STALE_S:
        out.append("forwarder not running (no status row in %d min)" % (STATUS_STALE_S // 60))
    elif obs.status_role == "leader" and obs.newest_ingest and obs.posted_through \
            and obs.last_ok_at:
        # No last_ok_at at all: an older forwarder, or one not yet past its
        # first pass.  Unknown is not stalled; staleness of the row covers
        # a dead forwarder.
        behind = obs.newest_ingest - obs.posted_through
        quiet = now - (obs.last_ok_at or 0)
        if behind > LEADER_BEHIND_S and quiet > LEADER_STALL_S:
            out.append("leader stalled: %d min behind, no good post for %d min"
                       % (behind // 60, quiet // 60))
    return out


@dataclass
class Health:
    healthy: bool = True
    streak: int = 0                     # consecutive probes against the current state
    reasons: List[str] = field(default_factory=list)
    since: Optional[float] = None


def step_health(h: Health, reasons: List[str], now: float) -> Health:
    """Hysteresis: FAIL_AFTER bad probes to fall, RECOVER_AFTER good ones to rise."""
    bad = bool(reasons)
    if bad == (not h.healthy):
        return Health(h.healthy, 0, reasons, h.since)
    streak = h.streak + 1
    need = FAIL_AFTER if h.healthy else RECOVER_AFTER
    if streak >= need:
        return Health(not h.healthy, 0, reasons, now)
    return Health(h.healthy, streak, reasons, h.since)


def build_document(service: str, elector: str, now: float,
                   health: Dict[str, Health], obs: Dict[str, Observation],
                   preference: Sequence[str] = PREFERENCE,
                   pin: Optional[str] = None) -> dict:
    cands = {}
    for c in preference:
        h, o = health.get(c, Health()), obs.get(c, Observation(reachable=False))
        cands[c] = {
            "healthy": h.healthy, "reasons": h.reasons, "streak": h.streak,
            "since": _iso(h.since), "role": o.status_role,
            "posted_through": _iso(o.posted_through), "newest_ingest": _iso(o.newest_ingest),
            "queue_files": o.queue_files, "queue_oldest_age_s": o.queue_oldest_age_s,
        }
    leader = pin or next((c for c in preference if cands[c]["healthy"]), None)
    return {"service": service, "elector": elector, "generated_at": _iso(now),
            "preference": list(preference), "pin": pin, "leader": leader,
            "candidates": cands}


# ── What a forwarder decides ─────────────────────────────────────────────────

def fetch_documents(urls: Sequence[str], *, now: float, timeout: float = 5.0,
                    urlopen=urllib.request.urlopen, log=None) -> List[dict]:
    """Every elector document that answered and is fresh."""
    out = []
    for url in urls:
        try:
            with urlopen(url, timeout=timeout) as resp:
                doc = json.loads(resp.read().decode("utf-8", "replace"))
        except Exception as exc:            # noqa: BLE001
            if log:
                log("elector %s unreachable: %s" % (url, exc))
            continue
        made = _epoch(doc.get("generated_at"))
        if made is None or now - made > DOC_STALE_S:
            if log:
                log("elector %s document stale (%s)" % (url, doc.get("generated_at")))
            continue
        out.append(doc)
    return out


def decide(docs: Sequence[dict], preference: Sequence[str] = PREFERENCE) -> Optional[str]:
    """The leader every reachable elector agrees can lead, first by preference.
    None when no document was read or nobody is healthy anywhere (the caller
    keeps its last decision).  A
    pin in any document wins (the operator's override); two pins that
    disagree are ignored, as a mistake."""
    if not docs:
        return None
    pins = {d.get("pin") for d in docs if d.get("pin")}
    if len(pins) == 1:
        return pins.pop()
    for c in preference:
        views = [d["candidates"][c] for d in docs if c in d.get("candidates", {})]
        if views and all(v.get("healthy") for v in views):
            return c
    # Nobody passes everywhere (one gateway cut off from all three, say):
    # a server some gateway calls healthy still beats posting nothing.
    for c in preference:
        if any(d.get("candidates", {}).get(c, {}).get("healthy") for d in docs):
            return c
    return None


def handover_since(docs: Sequence[dict], previous: Optional[str], own: Optional[datetime],
                   now: datetime, fallback_s: int = HANDOVER_FALLBACK_S) -> datetime:
    """Where a newly promoted forwarder starts.

    The previous leader's posted point, as the electors last saw it (the
    earliest of their views), but never later than our own watermark and
    never more than HANDOVER_MAX_S back.  Unknown: HANDOVER_FALLBACK_S back,
    and skip-known keeps what wsprnet already holds from being posted twice."""
    seen = []
    for d in docs:
        c = d.get("candidates", {}).get(previous or "", {})
        t = _epoch(c.get("posted_through"))
        if t:
            seen.append(t)
    floor = now - timedelta(seconds=HANDOVER_MAX_S)
    if seen:
        start = datetime.fromtimestamp(min(seen), timezone.utc)
    else:
        start = now - timedelta(seconds=fallback_s)
    if own is not None and own < start:
        start = own
    return max(start, floor)


@dataclass
class Vote:
    """A forwarder's view of leadership across polls."""
    leader: Optional[str] = None
    previous: Optional[str] = None      # the leader before the last change
    docs: List[dict] = field(default_factory=list)

    def update(self, docs: List[dict], preference: Sequence[str] = PREFERENCE) -> bool:
        """Read this poll's documents; True when the leader changed."""
        if not docs:
            return False
        self.docs = docs
        new = decide(docs, preference)
        if new is None or new == self.leader:
            return False
        self.previous, self.leader = self.leader, new
        return True


def read_role(path: Path) -> str:
    try:
        return path.read_text().strip()
    except OSError:
        return ""


def write_role(path: Path, role: str, log=None) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(role + "\n")
        tmp.replace(path)
    except OSError as exc:
        if log:
            log("role file not written (%s)" % exc)


def promotion_start(vote: "Vote", *, this_host: str, last_role: str,
                    own: datetime, now: datetime,
                    fallback_s: int = HANDOVER_FALLBACK_S) -> Tuple[datetime, str]:
    """Where a forwarder that just became leader starts, and why.

    ⛔ NOT FROM ITS OWN IDLE WATERMARK.  An idle server's cursor tracks what
    has ARRIVED, the old leader's tracks what it POSTED; when the old leader
    fell behind before it died (Dec 17-18 2026: 16 h), starting from the
    idle cursor would skip exactly the backlog the failover exists to
    deliver.  Start from the predecessor's posted point; re-posts of what
    wsprnet already holds are dropped by skip-known (wspr.rx).  A service
    with no such filter passes fallback_s=0: unknown predecessor, own cursor."""
    if last_role == "leader":
        return own, "this host was already leader"
    prev = vote.previous if vote.previous and vote.previous != this_host else None
    if prev is None:
        # Restarted while idle, or first election: whoever the electors
        # last saw leading, latest posted point first.
        best = None
        for d in vote.docs:
            for c, v in d.get("candidates", {}).items():
                if c == this_host or v.get("role") != "leader":
                    continue
                t = v.get("posted_through") or ""
                if best is None or t > best[1]:
                    best = (c, t)
        prev = best[0] if best else None
    start = handover_since(vote.docs, prev, own, now, fallback_s)
    return start, ("from %s's posted point" % prev if prev else
                   "previous leader unknown, %d h back" % (fallback_s // 3600))



STATUS_COLUMNS = ("service", "host", "role", "posted_through", "last_ok_at",
                  "newest_source", "last_error", "version", "updated_at")


def newest_source_sql(service: str, lookback_hours: int = 48) -> str:
    table, cond = SOURCES[service]
    return (f"SELECT max(ingested_at) FROM {table} WHERE {cond} "
            f"AND ingested_at > now() - INTERVAL {int(lookback_hours)} HOUR")


class StatusWriter:
    """Writes this forwarder's status row.  A passenger: any failure is
    logged once per streak and never touches forwarding."""

    def __init__(self, client, service: str, host: str, version: str,
                 log=None, every_s: float = 60.0, clock=time.time):
        self.client, self.service, self.host, self.version = client, service, host, version
        self.log, self.every_s, self.clock = log, every_s, clock
        self.last_write = -1e18
        self.failing = False
        self.created = False

    def maybe_write(self, role: str, posted_through: Optional[datetime],
                    last_ok_at: Optional[datetime], last_error: str = "",
                    force: bool = False) -> bool:
        now = self.clock()
        if not force and now - self.last_write < self.every_s:
            return False
        self.last_write = now
        try:
            if not self.created:
                self.client.execute(STATUS_DDL)
                self.created = True
            got = self.client.execute(newest_source_sql(self.service))
            newest = got[0][0] if got and got[0] else None
            if newest is not None and getattr(newest, "year", 1970) <= 1970:
                newest = None
            row = [self.service, self.host, role, posted_through, last_ok_at,
                   newest, (last_error or "")[:500], self.version,
                   datetime.fromtimestamp(now, timezone.utc).replace(microsecond=0)]
            self.client.execute(
                f"INSERT INTO {STATUS_TABLE} ({', '.join(STATUS_COLUMNS)}) VALUES", [row])
        except Exception as exc:            # noqa: BLE001
            if not self.failing and self.log:
                self.log("status row not written (%s); forwarding unaffected" % exc)
            self.failing = True
            return False
        if self.failing and self.log:
            self.log("status row writes recovered")
        self.failing = False
        return True


class Heartbeat:
    """Writes the status row from its own thread, on its own connection.

    ⛔ NOT FROM THE FORWARDING LOOP.  A catch-up pass of 20,000 spots takes
    ~18 min at wsprnet's speed (wd30, 2026-12-18), longer than
    STATUS_STALE_S, so a loop-driven row goes stale exactly while the
    leader is working hardest, and the electors would demote it for being
    busy.  The loop only updates `state`; this thread reports it."""

    def __init__(self, client_factory, service: str, host: str, version: str,
                 log=None, every_s: float = 60.0):
        import threading
        self.state = {"role": "idle", "posted": None, "ok": None, "error": ""}
        self.factory, self.service, self.host, self.version = client_factory, service, host, version
        self.log, self.every_s = log, every_s
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.thread = threading.Thread(target=self._run, daemon=True,
                                       name=f"{service}-status")

    def update(self, **kw) -> None:
        with self.lock:
            self.state.update(kw)

    def snapshot(self) -> dict:
        with self.lock:
            return dict(self.state)

    def start(self) -> "Heartbeat":
        self.thread.start()
        return self

    def stop(self) -> None:
        self.stop_event.set()

    def _run(self) -> None:
        writer = None
        while not self.stop_event.is_set():
            try:
                if writer is None:
                    writer = StatusWriter(self.factory(), self.service, self.host,
                                          self.version, log=self.log, every_s=0)
                st = self.snapshot()
                writer.maybe_write(st["role"], st["posted"], st["ok"], st["error"])
            except Exception as exc:        # noqa: BLE001
                if self.log:
                    self.log("status heartbeat: %s" % exc)
                writer = None
            self.stop_event.wait(self.every_s)


STATUS_QUERY = (
    "SELECT service, role, "
    "toUnixTimestamp64Milli(ifNull(posted_through, toDateTime64(0,3,'UTC')))/1000 AS posted, "
    "toUnixTimestamp(ifNull(last_ok_at, toDateTime(0,'UTC'))) AS ok, "
    "toUnixTimestamp64Milli(ifNull(newest_source, toDateTime64(0,3,'UTC')))/1000 AS newest, "
    "toUnixTimestamp(updated_at) AS updated "
    f"FROM {STATUS_TABLE} FINAL WHERE host = '{{host}}' FORMAT JSONEachRow"
)
_HOST_RE = __import__("re").compile(r"^[a-z0-9][a-z0-9-]{0,62}$")


def status_query(host: str) -> str:
    """⛔ The host is inlined, not sent as a query parameter: the public
    read-only port on wd10/wd30 refuses parameters (UNKNOWN_QUERY_PARAMETER,
    found by the first live probe, 2026-12-18).  So it must be a bare name."""
    if not _HOST_RE.match(host):
        raise ValueError("not a host name: %r" % host)
    return STATUS_QUERY.replace("{host}", host)


def observe_status(rows: Sequence[dict], service: str, obs: Observation) -> Observation:
    """Fill obs from the candidate's own status rows (parsed JSONEachRow)."""
    for r in rows:
        if r.get("service") != service:
            continue
        obs.status_role = r.get("role") or ""
        obs.status_updated = _epoch(r.get("updated"))
        obs.posted_through = _epoch(r.get("posted"))
        obs.last_ok_at = _epoch(r.get("ok"))
        obs.newest_ingest = _epoch(r.get("newest"))
    return obs
