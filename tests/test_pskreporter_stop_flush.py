"""A stop must send ftlib's queued spots, and must actually exit.

⛔ wd30, 2026-12-20: ftlib's PskReporter holds spots in memory for one
upload interval (300 s) on NON-DAEMON threading.Timer threads.  run_loop
returned within a second of SIGTERM, but the timers kept Python alive,
systemd SIGKILLed it at 90 s, and the spots went with it: one process
enqueued 34,339 rows and uploaded none.  The watermark had moved at
enqueue, so the next leader started after them.

The last test runs the REAL ftlib class (set FTLIB_PATH to the directory
holding its pskreporter.py, or install ftlib-pskreporter) in a subprocess,
because only a real process shows the hang.
"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import types as _types
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

for _mod in ("clickhouse_connect", "clickhouse_driver"):
    if _mod not in sys.modules:
        _s = _types.ModuleType(_mod)
        _s.Client = object
        _s.get_client = lambda **kw: None
        sys.modules[_mod] = _s

import forward_election as fe  # noqa: E402
import pskreporter_forwarder as pf  # noqa: E402


class _Reporter:
    """ftlib's shape: spots queue in memory until upload() or close()."""
    def __init__(self, *, callsign="K1ABC", grid="FN20", antenna="", software=None,
                 dummy=False, tcp=False, hang=None):
        self.station = {"callsign": callsign, "grid": grid}
        self.spots, self.uploaded, self.hang = [], [], hang

    def spot(self, **kw):
        self.spots.append(kw)

    def close(self):
        if self.hang is not None:
            self.hang.wait()
        self.uploaded += self.spots
        self.spots = []


def test_stop_SENDS_every_queued_spot():
    a, b = _Reporter(), _Reporter(callsign="K2XYZ")
    a.spots = [{"n": i} for i in range(5)]
    b.spots = [{"n": i} for i in range(3)]
    sent, unsent = pf.flush_on_stop({("a", "x"): a, ("b", "y"): b})
    assert (sent, unsent) == (8, 0)
    assert len(a.uploaded) == 5 and len(b.uploaded) == 3


def test_an_old_ftlib_without_close_is_flushed_too():
    class Old:
        def __init__(self):
            self.spots, self.calls = [1, 2], []
        def cancelTimer(self):
            self.calls.append("cancel")
        def upload(self):
            self.calls.append("upload")
            self.spots = []
    o = Old()
    assert pf.flush_on_stop({("o", "x"): o}) == (2, 0)
    assert o.calls == ["cancel", "upload"]


def test_a_hung_upload_cannot_hold_the_stop_past_the_deadline():
    """One unreachable connection must not hold the stop until systemd
    kills us: the others still go, and the loss is reported."""
    hang = threading.Event()
    stuck, ok = _Reporter(hang=hang), _Reporter(callsign="K2XYZ")
    stuck.spots, ok.spots = [1, 2, 3], [4]
    t0 = time.monotonic()
    try:
        sent, unsent = pf.flush_on_stop({("s", "x"): stuck, ("o", "y"): ok},
                                        deadline_sec=0.5)
    finally:
        hang.set()
    assert time.monotonic() - t0 < 3
    assert (sent, unsent) == (1, 3)
    assert ok.uploaded == [4]


def test_a_failing_reporter_does_not_stop_the_others():
    class Boom(_Reporter):
        def close(self):
            raise OSError("connection refused")
    bad, good = Boom(), _Reporter(callsign="K2XYZ")
    bad.spots, good.spots = [1], [2, 3]
    assert pf.flush_on_stop({("b", "x"): bad, ("g", "y"): good}) == (2, 1)


class _NoHB:
    def __init__(self, *a, **k): pass
    def start(self): return self
    def update(self, **k): pass
    def stop(self): pass


def test_run_loop_flushes_what_it_enqueued_when_told_to_stop():
    now = datetime.now(timezone.utc).replace(microsecond=0)
    rows = [pf.PskRow(time=now, ingested_at=now, rx_sign="K1ABC", rx_loc="FN20",
                      tx_call="W%03d" % i, frequency=14074000 + i, mode="ft8",
                      snr_db=-10, grid="EM38", dt=0.1)
            for i in range(4)]
    mod = _types.ModuleType("pskreporter")
    made = []
    mod.PskReporter = lambda **kw: made.append(_Reporter(**kw)) or made[-1]
    with tempfile.TemporaryDirectory() as tmp, \
         mock.patch.dict(sys.modules, {"pskreporter": mod}):
        wm = Path(tmp) / "watermark"
        pf.write_watermark(wm, now - timedelta(seconds=30))
        cfg = pf.ForwarderConfig(this_host="wd30", pin_leader="wd30", watermark_path=wm)
        fetched = pf._Fetched(rows)
        fetched.fetched, fetched.last_ingested = len(rows), now
        with mock.patch.object(pf, "fetch_pending", return_value=fetched), \
             mock.patch.object(pf, "load_declared_identities", return_value={}), \
             mock.patch.object(pf, "_interruptible_sleep",
                               side_effect=lambda s: setattr(pf, "_STOP", True)), \
             mock.patch.object(fe, "Heartbeat", _NoHB):
            pf._STOP = False
            try:
                pf.run_loop(cfg, ch_client_factory=lambda: object())
            finally:
                pf._STOP = False
    assert len(made) == 1
    assert made[0].spots == [] and len(made[0].uploaded) == 4


_CHILD = textwrap.dedent("""
    import sys, time
    sys.path[:0] = [sys.argv[1], sys.argv[2]]
    for m in ("clickhouse_connect", "clickhouse_driver"):
        import types; mod = types.ModuleType(m); mod.Client = object
        sys.modules[m] = mod
    import pskreporter
    import pskreporter_forwarder as pf
    sent = []
    pskreporter.Uploader.tcp_upload = lambda self, spots: sent.extend(spots) or []
    cache = {}
    inst = pf._pskreporter_for_station(cache, rx_sign="K1ABC", rx_loc="FN20", dummy=False)
    for i in range(7):
        inst.spot(callsign="W%03d" % i, frequency=14074000 + i * 50, mode="FT8",
                  timestamp=time.time() + i * 0.001, db=-10, locator="EM38", dt=0.1)
    if sys.argv[3] == "flush":
        pf.flush_on_stop(cache)
    print("SENT", len(sent), flush=True)
""")


def _ftlib_dir():
    d = os.environ.get("FTLIB_PATH")
    if d and Path(d, "pskreporter.py").exists():
        return d
    try:
        import importlib.util
        spec = importlib.util.find_spec("pskreporter")
        if spec and spec.origin and "site-packages" in spec.origin:
            return str(Path(spec.origin).parent)
    except Exception:
        pass
    return None


def _run_child(mode, timeout):
    d = _ftlib_dir()
    if d is None:
        import pytest
        pytest.skip("real ftlib-pskreporter not available (set FTLIB_PATH)")
    return subprocess.run([sys.executable, "-c", _CHILD, d, str(HERE.parent), mode],
                          capture_output=True, text=True, timeout=timeout)


def test_REAL_ftlib_the_process_EXITS_and_the_spots_GO_after_a_flush():
    t0 = time.monotonic()
    out = _run_child("flush", timeout=30)
    assert out.returncode == 0, out.stderr
    assert "SENT 7" in out.stdout
    assert time.monotonic() - t0 < 20


def test_REAL_ftlib_control_without_the_flush_the_process_HANGS():
    """The bug itself: nothing sent, and Python will not exit."""
    try:
        out = _run_child("noflush", timeout=5)
    except subprocess.TimeoutExpired as e:
        assert "SENT 0" in (e.stdout.decode() if isinstance(e.stdout, bytes)
                            else e.stdout or "")
        return
    raise AssertionError("exited without flushing: ftlib's timers are no longer "
                         "non-daemon, so this test's premise changed: " + out.stdout)
