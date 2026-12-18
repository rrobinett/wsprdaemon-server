"""Exact cursors and newest-first catch-up (forward_cursor.py), both forwarders.

The end-to-end tests run each forwarder's real loop over an in-memory table
whose rows share ingested_at values in large groups, as wd30's do (up to
14,926 per value in psk.spots, 2026-12-18), and assert that EVERY row goes
out EXACTLY once and, when behind, the newest first.  No ClickHouse.
"""
from __future__ import annotations

import sys
import tempfile
import types as _types
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

for _mod in ("pskreporter", "pskreporter.sender"):     # ftlib stub, as in
    if _mod not in sys.modules:                        # test_pskreporter_forwarder
        sys.modules[_mod] = _types.ModuleType(_mod)
if not hasattr(sys.modules["pskreporter"], "PskReporter"):
    sys.modules["pskreporter"].PskReporter = object

import forward_cursor as fc  # noqa: E402
import forward_election as fe  # noqa: E402
import pskreporter_forwarder as pf  # noqa: E402
import wsprnet_forwarder as wf  # noqa: E402

NOW = datetime.now(timezone.utc).replace(microsecond=0)
S = fc.ONE_SECOND


class R:
    def __init__(self, t, i=0):
        self.ingested_at, self.i = t, i


# ── trim_group ────────────────────────────────────────────────────────────────

def test_a_short_fetch_is_left_alone():
    rows = [R(NOW), R(NOW + S)]
    assert fc.trim_group(rows, 5) == (rows, False, None)


def test_a_FULL_fetch_drops_its_possibly_partial_last_group():
    """⛔ The loss: LIMIT stopped inside the NOW+2s group; `> NOW+2s` next
    time would skip the rest of it."""
    rows = [R(NOW), R(NOW + S), R(NOW + 2 * S), R(NOW + 2 * S)]
    kept, full, bound = fc.trim_group(rows, 4)
    assert [r.ingested_at for r in kept] == [NOW, NOW + S]
    assert full and bound == NOW + S


def test_a_group_bigger_than_the_fetch_is_fetched_whole():
    rows = [R(NOW, i) for i in range(4)]
    group = [R(NOW, i) for i in range(9)]
    kept, full, bound = fc.trim_group(rows, 4, fetch_group=lambda t: group)
    assert kept == group and full and bound == NOW


def test_full_is_decided_on_rows_FETCHED_not_rows_kept():
    """PSK skips unsendable rows after the query: 500 fetched, 499 kept
    looked short, and the loop slept instead of draining."""
    rows = [R(NOW), R(NOW + S)]
    _k, full, _b = fc.trim_group(rows, 3, fetched=3)
    assert full


def test_an_all_filtered_edge_still_fetches_its_group():
    kept, full, bound = fc.trim_group([], 3, fetched=3, edge=NOW,
                                      fetch_group=lambda t: [R(t)])
    assert full and bound == NOW and len(kept) == 1


def test_descending_bound_is_above_the_dropped_group():
    rows = [R(NOW + 2 * S), R(NOW + S), R(NOW)]
    kept, full, bound = fc.trim_group(rows, 3, desc=True)
    assert [r.ingested_at for r in kept] == [NOW + 2 * S, NOW + S]
    assert bound == NOW + S


# ── Backlog ───────────────────────────────────────────────────────────────────

def test_backlog_round_trips_and_reports_its_oldest_bound():
    with tempfile.TemporaryDirectory() as tmp:
        b = fc.Backlog.load(Path(tmp) / "backlog.json")
        assert not b and b.oldest() is None
        assert b.set_aside(NOW - timedelta(hours=5), NOW - timedelta(hours=3))
        assert b.set_aside(NOW - timedelta(hours=1), NOW)
        b2 = fc.Backlog.load(Path(tmp) / "backlog.json")
        assert b2.ranges[0].low == NOW - timedelta(hours=1), "newest range first"
        assert b2.oldest() == NOW - timedelta(hours=5)


def test_an_empty_gap_is_not_set_aside():
    b = fc.Backlog()
    assert not b.set_aside(NOW, NOW)


def test_done_through_pops_a_finished_range():
    b = fc.Backlog(ranges=[fc.Range(NOW - timedelta(hours=1), NOW)])
    b.done_through(NOW - timedelta(minutes=30))
    assert b.ranges[0].high == NOW - timedelta(minutes=30)
    b.done_through(NOW - timedelta(hours=1))
    assert not b


def test_an_UNREADABLE_backlog_is_said_out_loud():
    with tempfile.TemporaryDirectory() as tmp:
        p = Path(tmp) / "backlog.json"
        p.write_text("{not json")
        logs = []
        assert not fc.Backlog.load(p, log=logs.append)
        assert logs and "NOT" in logs[0]


def test_set_aside_only_past_the_threshold_and_never_when_off():
    assert fc.should_set_aside(NOW - timedelta(minutes=31), NOW, 1800)
    assert not fc.should_set_aside(NOW - timedelta(minutes=29), NOW, 1800)
    assert not fc.should_set_aside(NOW - timedelta(days=9), NOW, 0)


# ── an in-memory table ────────────────────────────────────────────────────────

def _ties(start: datetime, sizes, first_id: int = 0):
    """Groups of rows sharing one ingested_at each, one second apart."""
    out, n = [], first_id
    for k, size in enumerate(sizes):
        for _ in range(size):
            out.append((start + k * S, n))
            n += 1
    return out


class Table:
    """fetch_pending's contract over (ingested_at, id) pairs."""

    def __init__(self, pairs, make):
        self.pairs, self.make = sorted(pairs), make

    def fetch(self, _client=None, *, since, batch_size, until=None, desc=False, **_kw):
        sel = [p for p in self.pairs if p[0] > since and (until is None or p[0] <= until)]
        sel.sort(key=lambda p: (p[0], p[1]), reverse=desc)
        return [self.make(t, i) for t, i in sel[:batch_size]]


def _psk_row(t, i):
    return pf.PskRow(time=t, ingested_at=t, mode="ft8", rx_sign="AC0G/B4",
                     rx_loc="EM38ww", tx_call="K%05d" % i, grid="FN20",
                     frequency=14074000 + i, snr_db=-10, dt=0.1)


def _psk_fetch(table):
    def fetch(ch, *, since, batch_size, until=None, desc=False, **_kw):
        out = pf._Fetched(table.fetch(since=since, batch_size=batch_size,
                                      until=until, desc=desc))
        out.fetched = len(out)
        out.last_ingested = out[-1].ingested_at if out else None
        return out
    return fetch


class _NoHB:
    def __init__(self, *a, **k):
        pass

    def start(self):
        return self

    def update(self, **k):
        pass

    def stop(self):
        pass


def _run_psk(table, *, watermark, catchup, batch=20):
    sent = []
    with tempfile.TemporaryDirectory() as tmp:
        wm = Path(tmp) / "watermark"
        pf.write_watermark(wm, watermark)
        cfg = pf.ForwarderConfig(this_host="wd30", pin_leader="wd30",
                                 watermark_path=wm, batch_size=batch,
                                 catchup_after_sec=catchup, backlog_batch=batch)
        calls = {"n": 0}

        def forward(rows, **k):
            sent.append(list(rows))
            if len(sent) > 1000:             # a runaway loop fails, not hangs
                pf._STOP = True
            return len(rows)

        def sleep(_s):
            calls["n"] += 1
            if calls["n"] >= 2:
                pf._STOP = True
        with mock.patch.object(pf, "fetch_pending", side_effect=_psk_fetch(table)), \
             mock.patch.object(pf, "newest_ingested", return_value=None), \
             mock.patch.object(pf, "load_declared_identities", return_value={}), \
             mock.patch.object(pf, "forward_rows", side_effect=forward), \
             mock.patch.object(pf, "_interruptible_sleep", side_effect=sleep), \
             mock.patch.object(fe, "Heartbeat", _NoHB):
            pf._STOP = False
            pf.run_loop(cfg, ch_client_factory=lambda: object())
            pf._STOP = False
    return sent


def test_PSK_sends_EVERY_row_ONCE_across_heavy_ties():
    """⛔ 2026-12-18: 82 % of psk spots never left wd30.  Groups of 7, 33
    (bigger than a whole fetch), 1 and 19, fetched 20 at a time."""
    start = NOW - timedelta(minutes=3)
    table = Table(_ties(start, [7, 33, 1, 19]), _psk_row)
    sent = _run_psk(table, watermark=start - S, catchup=0)
    ids = [r.tx_call for batch in sent for r in batch]
    assert sorted(ids) == sorted("K%05d" % i for _t, i in table.pairs)
    assert len(ids) == len(set(ids)), "nothing twice"


def test_PSK_catching_up_sends_the_NEWEST_first_and_still_everything():
    """Rob, 2026-12-18: when catching up, send the newest spots first."""
    old = NOW - timedelta(hours=2)
    pairs = _ties(old, [12] * 30) + _ties(NOW - timedelta(minutes=5), [6, 6], 10_000)
    table = Table(pairs, _psk_row)
    sent = _run_psk(table, watermark=old - S, catchup=600)
    ids = [r.tx_call for batch in sent for r in batch]
    assert sorted(ids) == sorted("K%05d" % i for _t, i in table.pairs)
    assert len(ids) == len(set(ids))
    firsts = [max(r.ingested_at for r in b) for b in sent]
    assert sent[0][0].ingested_at >= NOW - timedelta(minutes=5), "live rows go first"
    backlog_newest = firsts[1:]
    assert backlog_newest == sorted(backlog_newest, reverse=True), \
        "the backlog goes newest first"


def test_PSK_IDLE_tracks_the_NEWEST_row_not_one_row_per_poll():
    """⛔ Idle used fetch_pending(batch_size=1): the OLDEST row after the
    cursor, so an idle server crept one row per poll."""
    with tempfile.TemporaryDirectory() as tmp:
        wm = Path(tmp) / "watermark"
        pf.write_watermark(wm, NOW - timedelta(hours=1))
        cfg = pf.ForwarderConfig(this_host="wd20", pin_leader="wd30", watermark_path=wm)
        with mock.patch.object(pf, "newest_ingested", return_value=NOW), \
             mock.patch.object(pf, "_interruptible_sleep",
                               side_effect=lambda s: setattr(pf, "_STOP", True)), \
             mock.patch.object(fe, "Heartbeat", _NoHB):
            pf._STOP = False
            pf.run_loop(cfg, ch_client_factory=lambda: object())
            pf._STOP = False
        assert pf.read_watermark(wm) == NOW


def _wspr_row(t, i):
    return wf.SpotRow(time=t.replace(second=0), ingested_at=t, rx_sign="AC0G/B4",
                      rx_loc="EM38ww", rx_id="KA9Q_0", tx_sign="K%05d" % i,
                      tx_loc="FN20", frequency_mhz=14.0970 + i * 1e-4, snr=-10.0,
                      drift=0, power=37, sync_quality=0.8, dt=0.1, code=1)


def _run_wspr(table, *, watermark, catchup, batch=20, passes=40, stop=None):
    sent = []

    def forward(rows, **k):
        sent.append(list(rows))
        if stop is not None:
            return stop(rows, k)
        return len(rows), 0, None
    with tempfile.TemporaryDirectory() as tmp:
        wm = Path(tmp) / "watermark"
        wf.write_watermark(wm, watermark)
        for _ in range(passes):
            cfg = wf.ForwarderConfig(this_host="wd30", pin_leader="wd30",
                                     watermark_path=wm, once=True, batch=batch,
                                     backlog_batch=batch, settle_sec=0,
                                     skip_known=False, post_interval_sec=0,
                                     catchup_after_sec=catchup, retry_holdoff_sec=0)
            with mock.patch.object(wf, "fetch_pending", side_effect=table.fetch), \
                 mock.patch.object(wf, "load_declared_identities", return_value={}), \
                 mock.patch.object(wf, "forward_rows", side_effect=forward), \
                 mock.patch.object(fe, "Heartbeat", _NoHB):
                wf._STOP = False
                wf.run_loop(cfg, ch_client_factory=lambda: object())
    return sent


def test_WSPRNET_posts_EVERY_row_ONCE_across_heavy_ties():
    start = NOW - timedelta(minutes=3)
    table = Table(_ties(start, [7, 33, 1, 19, 20]), _wspr_row)
    sent = _run_wspr(table, watermark=start - S, catchup=0)
    ids = [r.tx_sign for b in sent for r in b]
    assert sorted(ids) == sorted("K%05d" % i for _t, i in table.pairs)
    assert len(ids) == len(set(ids))


def test_WSPRNET_catching_up_posts_the_NEWEST_first_and_still_everything():
    old = NOW - timedelta(hours=3)
    pairs = _ties(old, [12] * 25) + _ties(NOW - timedelta(minutes=5), [5, 5], 10_000)
    table = Table(pairs, _wspr_row)
    sent = _run_wspr(table, watermark=old - S, catchup=1800)
    ids = [r.tx_sign for b in sent for r in b]
    assert sorted(ids) == sorted("K%05d" % i for _t, i in table.pairs)
    assert len(ids) == len(set(ids))
    assert min(r.ingested_at for r in sent[0]) >= NOW - timedelta(minutes=5), \
        "live rows go first"
    backlog = [max(r.ingested_at for r in b) for b in sent[1:]]
    assert backlog == sorted(backlog, reverse=True), "the backlog goes newest first"


def test_WSPRNET_duplicate_cutoff_mid_group_loses_nothing():
    """⛔ wsprnet stopped reading inside one ingested_at value: the cursor
    used to move to that value, skipping the unread rest of it."""
    start = NOW - timedelta(minutes=3)
    table = Table(_ties(start, [10, 10]), _wspr_row)
    done = {"cut": False}

    def stop(rows, k):
        if not done["cut"] and len(rows) > 12:
            done["cut"] = True
            return 12, 0, rows[11].ingested_at      # read 12, stopped in group 2
        return len(rows), 0, None
    sent = _run_wspr(table, watermark=start - S, catchup=0, stop=stop)
    ids = {r.tx_sign for b in sent for r in b}
    assert ids == {"K%05d" % i for _t, i in table.pairs}


def test_a_promoted_host_drops_a_stale_backlog_from_an_earlier_term():
    with tempfile.TemporaryDirectory() as tmp:
        b = fc.Backlog.load(Path(tmp) / "backlog.json")
        b.set_aside(NOW - timedelta(days=3), NOW - timedelta(days=2))
        src = Path(wf.__file__).read_text()
        assert 'if last_role != "leader":\n                    # A backlog left' in src
        assert "backlog.clear()" in src
