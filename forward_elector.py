#!/usr/bin/env python3
"""Forwarder elector: runs on EACH gateway (gw1, gw2), judges wd30/wd20/wd10.

Every PROBE_SEC, for each candidate and each forwarded service (wsprnet,
pskreporter), it looks at:
  * this gateway's reflector queue to the candidate (is data reaching it?);
  * the candidate's forwarder status row, read over its public read-only
    ClickHouse HTTP port on the wd-mesh (is it storing data, is its
    forwarder running, is a leader making progress?).
It applies hysteresis and serves one JSON document per service at
    http://<this gateway's wd-mesh address>:8098/<service>.json
Forwarders read both gateways' documents and decide for themselves; see
forward_election.py for the rules and why.  Standard library only.

Pin (operator override, every forwarder obeys it):
    --pin wsprnet=wd20      or  FORWARD_ELECTOR_PIN="wsprnet=wd20 pskreporter=wd20"
Two gateways pinning different hosts cancel out (logged by the forwarders).
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Dict, List, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import forward_election as fe  # noqa: E402

logger = logging.getLogger("forward-elector")
VERSION = "1.0.0"

DEFAULT_QUEUE_DIR = Path("/var/spool/wsprdaemon/reflector")
DEFAULT_STATE_DIR = Path("/var/lib/wsprdaemon/forward_elector")
# wd-mesh addresses: reachable from both gateways, and the public read-only
# ClickHouse user answers on :80 there.
DEFAULT_CANDIDATE_ADDRS = {"wd30": "10.112.0.30", "wd20": "10.112.0.20",
                           "wd10": "10.112.0.10"}
HTTP_TIMEOUT_S = 8

_STOP = threading.Event()


def query_status(addr: str, host: str, *, timeout: float = HTTP_TIMEOUT_S,
                 urlopen=urllib.request.urlopen) -> List[dict]:
    """The candidate's own status rows.  Raises on no answer; a missing
    table (its forwarder has never run) is an empty answer, not an error."""
    q = urllib.parse.urlencode({"query": fe.status_query(host)})
    try:
        with urlopen(f"http://{addr}/?{q}", timeout=timeout) as resp:
            body = resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        text = exc.read().decode("utf-8", "replace")
        if "UNKNOWN_TABLE" in text or "Code: 60." in text:
            return []
        raise RuntimeError(f"HTTP {exc.code}: {text[:200]}") from None
    return [json.loads(line) for line in body.splitlines() if line.strip()]


class Elector:
    def __init__(self, *, gateway: str, candidates: List[str], addrs: Dict[str, str],
                 queue_dir: Path, state_dir: Path, pins: Dict[str, str],
                 services=fe.SERVICES, query=query_status, clock=time.time):
        self.gateway, self.candidates, self.addrs = gateway, candidates, addrs
        self.queue_dir, self.state_dir, self.pins = queue_dir, state_dir, pins
        self.services, self.query, self.clock = services, query, clock
        self.health: Dict[str, Dict[str, fe.Health]] = {s: {} for s in services}
        self.docs: Dict[str, dict] = {}
        self.last_posted: Dict[str, Dict[str, float]] = {}
        self.lock = threading.Lock()
        self._load()

    # Hysteresis survives a restart: a restart must not make a sick server
    # healthy, nor a recovering one wait its 30 minutes again.
    def _state_path(self) -> Path:
        return self.state_dir / "health.json"

    def _load(self) -> None:
        try:
            raw = json.loads(self._state_path().read_text())
        except (OSError, ValueError):
            return
        self.last_posted = raw.get("_last_posted", {})
        for s in self.services:
            for c, h in raw.get(s, {}).items():
                self.health[s][c] = fe.Health(bool(h.get("healthy", True)),
                                              int(h.get("streak", 0)),
                                              list(h.get("reasons", [])),
                                              h.get("since"))

    def _save(self) -> None:
        try:
            self.state_dir.mkdir(parents=True, exist_ok=True)
            tmp = self._state_path().with_suffix(".tmp")
            state = {s: {c: vars(h) for c, h in hs.items()}
                     for s, hs in self.health.items()}
            state["_last_posted"] = self.last_posted
            tmp.write_text(json.dumps(state))
            tmp.replace(self._state_path())
        except OSError as exc:
            logger.warning("cannot save state: %s", exc)

    def probe(self) -> None:
        now = self.clock()
        status: Dict[str, Optional[List[dict]]] = {}
        errors: Dict[str, str] = {}
        for c in self.candidates:
            try:
                status[c] = self.query(self.addrs.get(c, c), c)
            except Exception as exc:        # noqa: BLE001
                status[c], errors[c] = None, str(exc)[:200]
        queues = {c: fe.queue_state(self.queue_dir / c.upper(), now) for c in self.candidates}
        docs = {}
        for s in self.services:
            obs = {}
            for c in self.candidates:
                o = fe.Observation(reachable=status[c] is not None, error=errors.get(c, ""))
                o.queue_files, o.queue_oldest_age_s = queues[c]
                if status[c] is not None:
                    fe.observe_status(status[c], s, o)
                # Remember each candidate's posted point: when a leader dies
                # it is exactly the one we can no longer ask, and its
                # successor needs that point to start from.
                if o.posted_through:
                    self.last_posted.setdefault(s, {})[c] = o.posted_through
                elif o.status_role in ("", "leader"):
                    o.posted_through = self.last_posted.get(s, {}).get(c)
                obs[c] = o
            fresh = [o.newest_ingest for o in obs.values()
                     if o.newest_ingest and o.status_updated
                     and now - o.status_updated <= fe.STATUS_STALE_S]
            freshest = max(fresh) if fresh else None
            for c in self.candidates:
                reasons = fe.problems(obs[c], freshest, now)
                # First sight of a candidate: believe the probe, no hysteresis.
                old = self.health[s].get(c) or fe.Health(healthy=not reasons, since=now)
                new = fe.step_health(old, reasons, now)
                if new.healthy != old.healthy:
                    logger.warning("%s: %s now %s%s", s, c,
                                   "HEALTHY" if new.healthy else "UNHEALTHY",
                                   "" if new.healthy else " — " + "; ".join(reasons))
                self.health[s][c] = new
            doc = fe.build_document(s, self.gateway, now, self.health[s], obs,
                                    self.candidates, self.pins.get(s))
            prev = self.docs.get(s, {}).get("leader")
            if doc["leader"] != prev:
                logger.warning("%s: preferred leader %s -> %s", s, prev, doc["leader"])
            docs[s] = doc
        with self.lock:
            self.docs = docs
        self._save()

    def document(self, service: str) -> Optional[dict]:
        with self.lock:
            return self.docs.get(service)


def make_handler(elector: Elector):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            name = self.path.strip("/").split("?")[0]
            if name.endswith(".json") and name[:-5] in elector.services:
                doc = elector.document(name[:-5])
                if doc is not None:
                    body = json.dumps(doc, indent=1).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.send_header("Cache-Control", "no-store")
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_error(503, "no probe yet")
                return
            self.send_error(404)

        def log_message(self, fmt, *args):
            logger.debug("http: " + fmt, *args)
    return Handler


def mesh_address(iface: str = "wg-mesh") -> str:
    try:
        out = subprocess.run(["ip", "-4", "-o", "addr", "show", iface],
                             capture_output=True, text=True, timeout=5).stdout
        return out.split()[3].split("/")[0]
    except (OSError, IndexError, subprocess.SubprocessError):
        return "127.0.0.1"


def parse_pins(items: List[str]) -> Dict[str, str]:
    pins = {}
    for it in items:
        for part in it.split():
            svc, _, host = part.partition("=")
            if svc not in fe.SERVICES or not host:
                raise SystemExit(f"bad pin {part!r}: want <{'|'.join(fe.SERVICES)}>=<host>")
            pins[svc] = host.strip().lower()
    return pins


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--gateway", default=socket.gethostname().split(".")[0].lower())
    p.add_argument("--candidate", action="append",
                   help="candidate in preference order, repeat; default "
                        + ", ".join(fe.PREFERENCE))
    p.add_argument("--addr", action="append", default=[],
                   help="candidate=address override, e.g. wd30=10.112.0.30")
    p.add_argument("--bind", default=os.environ.get("FORWARD_ELECTOR_BIND") or "",
                   help="address to serve on (default: this gateway's wg-mesh address)")
    p.add_argument("--port", type=int, default=fe.ELECTOR_PORT)
    p.add_argument("--queue-dir", type=Path, default=DEFAULT_QUEUE_DIR)
    p.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR)
    p.add_argument("--probe-sec", type=int, default=fe.PROBE_SEC)
    p.add_argument("--pin", action="append",
                   default=[os.environ["FORWARD_ELECTOR_PIN"]]
                   if os.environ.get("FORWARD_ELECTOR_PIN") else [])
    p.add_argument("--once", action="store_true", help="probe once, print, exit")
    p.add_argument("-v", "--verbose", action="store_true")
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s:%(name)s:%(message)s")

    addrs = dict(DEFAULT_CANDIDATE_ADDRS)
    for it in a.addr:
        k, _, v = it.partition("=")
        addrs[k.strip().lower()] = v.strip()
    el = Elector(gateway=a.gateway, candidates=[c.lower() for c in (a.candidate or fe.PREFERENCE)],
                 addrs=addrs, queue_dir=a.queue_dir, state_dir=a.state_dir,
                 pins=parse_pins(a.pin))
    if a.once:
        el.probe()
        print(json.dumps(el.docs, indent=1))
        return 0

    bind = a.bind or mesh_address()
    server = ThreadingHTTPServer((bind, a.port), make_handler(el))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    logger.info("forward-elector %s on %s serving http://%s:%d/{%s}.json; order %s; pins %s",
                VERSION, a.gateway, bind, a.port, ",".join(el.services),
                " > ".join(el.candidates), el.pins or "none")
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: _STOP.set())
    while not _STOP.is_set():
        try:
            el.probe()
        except Exception:                   # noqa: BLE001
            logger.exception("probe failed")
        _STOP.wait(a.probe_sec)
    server.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
