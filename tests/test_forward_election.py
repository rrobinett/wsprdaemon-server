"""Forwarder election: health rules, both gateways' electors, the forwarders' vote.

Drills replay the failures the design exists for, chiefly Dec 17-18 2026:
wd30's disk fell under the reflector's 25%-free rule, both gateways queued
everything for it, wd30 stored nothing for 16 h, and with leadership pinned
to wd30 every proxied station vanished from wsprnet.  No ClickHouse or
network needed.
"""
from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import urllib.error
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

import forward_election as fe  # noqa: E402
import forward_elector as fel  # noqa: E402
import wsprnet_forwarder as wf  # noqa: E402

T0 = 1_800_000_000.0


def _ok_obs(now, newest=None, role="idle", posted=None, last_ok=None):
    return fe.Observation(reachable=True, queue_files=0, queue_oldest_age_s=0.0,
                          newest_ingest=newest if newest is not None else now - 60,
                          status_role=role, status_updated=now - 30,
                          posted_through=posted, last_ok_at=last_ok)


# ── problems(): what makes a candidate unable to lead ────────────────────────

def test_a_healthy_candidate_has_no_problems():
    assert fe.problems(_ok_obs(T0), T0 - 60, T0) == []


def test_a_STUCK_GATEWAY_QUEUE_is_a_problem():
    """Dec 17 21:52Z: the first sign, on the gateway itself."""
    o = _ok_obs(T0)
    o.queue_files, o.queue_oldest_age_s = 17903, 3 * 3600
    assert any("queue stuck" in r for r in fe.problems(o, T0 - 60, T0))


def test_a_short_young_queue_is_normal():
    o = _ok_obs(T0)
    o.queue_files, o.queue_oldest_age_s = 6, 20
    assert fe.problems(o, T0 - 60, T0) == []


def test_CLICKHOUSE_UP_IS_NOT_ENOUGH():
    """⛔ The old elector's whole test.  wd30's ClickHouse answered all night
    on Dec 17-18; what it lacked was data.  Rows older than the freshest
    server's by more than INGEST_BEHIND_S must disqualify it."""
    o = _ok_obs(T0, newest=T0 - 3 * 3600)
    assert any("behind the freshest" in r for r in fe.problems(o, T0 - 60, T0))


def test_an_unreachable_candidate_is_a_problem():
    o = fe.Observation(reachable=False, error="timed out")
    assert any("did not answer" in r for r in fe.problems(o, T0, T0))


def test_no_status_row_means_no_forwarder():
    o = _ok_obs(T0)
    o.status_updated = None
    assert any("not running" in r for r in fe.problems(o, T0 - 60, T0))
    o.status_updated = T0 - fe.STATUS_STALE_S - 1
    assert any("not running" in r for r in fe.problems(o, T0 - 60, T0))


def test_a_STALLED_LEADER_is_a_problem():
    """Stores data, forwarder runs, but posts nothing: wsprnet unreachable
    from this server, say.  Another server must take over."""
    o = _ok_obs(T0, role="leader", posted=T0 - 4 * 3600, last_ok=T0 - 3 * 3600)
    assert any("stalled" in r for r in fe.problems(o, T0 - 60, T0))


def test_a_leader_catching_up_is_NOT_stalled():
    """Far behind but posting: today's catch-up after the disk gap.  Moving
    leadership would only restart the catch-up somewhere slower."""
    o = _ok_obs(T0, role="leader", posted=T0 - 10 * 3600, last_ok=T0 - 30)
    assert fe.problems(o, T0 - 60, T0) == []


def test_ONE_LONG_CATCH_UP_PASS_is_not_a_stall():
    """wd30 2026-12-18: a 20,000-spot pass took ~18 min and reports success
    only when it ends.  Hours behind, no clean pass for 25 min: busy, not
    stuck."""
    o = _ok_obs(T0, role="leader", posted=T0 - 4 * 3600, last_ok=T0 - 25 * 60)
    assert fe.problems(o, T0 - 60, T0) == []
    assert fe.LEADER_STALL_S >= 2 * 41 * 60   # slowest pass measured


def test_the_heartbeat_reports_from_its_own_thread_and_connection():
    """⛔ Not from the loop: a busy leader must still look alive."""
    import threading
    made, wrote = [], threading.Event()

    class CH(FakeCH):
        def execute(self, sql, params=None):
            r = super().execute(sql, params)
            if sql.startswith("INSERT"):
                wrote.set()
            return r

    def factory():
        made.append(threading.current_thread().name)
        return CH()
    hb = fe.Heartbeat(factory, "wsprnet", "wd30", "x", every_s=0.05)
    hb.update(role="leader", posted=NOW, ok=NOW, error="")
    hb.start()
    assert wrote.wait(2)
    hb.stop()
    assert made and made[0] == "wsprnet-status"


def test_a_quiet_leader_that_is_up_to_date_is_NOT_stalled():
    """No good post for an hour, but only minutes behind: there was little
    to post (a quiet night, or settle holding a few rows).  Not a fault."""
    o = _ok_obs(T0, role="leader", posted=T0 - 600, last_ok=T0 - 3600)
    assert fe.problems(o, T0 - 60, T0) == []


def test_a_leader_with_no_last_ok_yet_is_NOT_stalled():
    """First live probe, 2026-12-18: wd30 had just restarted, last_ok_at
    was NULL, and read as 1970 it looked stalled for 29,960,327 minutes."""
    o = _ok_obs(T0, role="leader", posted=T0 - 4 * 3600, last_ok=None)
    assert fe.problems(o, T0 - 60, T0) == []


def test_a_restarted_forwarder_reports_its_start_as_last_ok():
    with tempfile.TemporaryDirectory() as tmp:
        seen = {}

        class HB:
            def __init__(self, *a, **k):
                pass

            def start(self):
                return self

            def update(self, **kw):
                seen.update(kw)

            def stop(self):
                pass
        cfg = wf.ForwarderConfig(this_host="wd30", pin_leader="wd30",
                                 watermark_path=Path(tmp) / "wm", once=True)
        with mock.patch.object(fe, "Heartbeat", HB), \
             mock.patch.object(wf, "fetch_pending", side_effect=RuntimeError("x")):
            wf._STOP = False
            wf.run_loop(cfg, ch_client_factory=FakeCH)
        assert seen["ok"] is not None


def test_an_idle_server_is_never_stalled():
    o = _ok_obs(T0, role="idle", posted=None, last_ok=None)
    assert fe.problems(o, T0 - 60, T0) == []


# ── step_health(): hysteresis ─────────────────────────────────────────────────

def test_it_takes_FAIL_AFTER_bad_probes_to_fall():
    h = fe.Health()
    for i in range(fe.FAIL_AFTER - 1):
        h = fe.step_health(h, ["bad"], T0 + i)
        assert h.healthy
    h = fe.step_health(h, ["bad"], T0 + 99)
    assert not h.healthy and h.since == T0 + 99


def test_it_takes_RECOVER_AFTER_good_probes_to_rise():
    h = fe.Health(healthy=False)
    for i in range(fe.RECOVER_AFTER - 1):
        h = fe.step_health(h, [], T0 + i)
        assert not h.healthy
    assert fe.step_health(h, [], T0).healthy


def test_one_good_probe_resets_the_fall():
    """A flapping disk must not bounce wsprnet between servers."""
    h = fe.Health()
    for _ in range(fe.FAIL_AFTER - 1):
        h = fe.step_health(h, ["bad"], T0)
    h = fe.step_health(h, [], T0)
    for _ in range(fe.FAIL_AFTER - 1):
        h = fe.step_health(h, ["bad"], T0)
    assert h.healthy


def test_recovery_is_slower_than_failure():
    assert fe.RECOVER_AFTER > fe.FAIL_AFTER


# ── decide(): the forwarders' vote ───────────────────────────────────────────

def _doc(healthy=("wd30", "wd20", "wd10"), pin=None, posted=None, roles=None, made=T0):
    cands = {c: {"healthy": c in healthy, "role": (roles or {}).get(c, "idle"),
                 "posted_through": (posted or {}).get(c)} for c in fe.PREFERENCE}
    return {"service": "wsprnet", "elector": "gw?", "pin": pin,
            "generated_at": fe._iso(made), "candidates": cands}


def test_the_preference_order_is_robs():
    assert fe.PREFERENCE == ("wd30", "wd20", "wd10")


def test_all_healthy_elects_wd30():
    assert fe.decide([_doc(), _doc()]) == "wd30"


def test_wd30_down_elects_wd20_then_wd10():
    assert fe.decide([_doc(("wd20", "wd10"))]) == "wd20"
    assert fe.decide([_doc(("wd10",))]) == "wd10"


def test_EVERY_reachable_elector_must_agree():
    """Stations upload to both gateways.  A server gw2 cannot feed lacks
    gw2's stations' spots, so it must not post for everyone."""
    assert fe.decide([_doc(), _doc(("wd20", "wd10"))]) == "wd20"


def test_one_reachable_elector_is_enough():
    assert fe.decide([_doc(("wd20", "wd10"))]) == "wd20"


def test_no_agreement_still_elects_someone_some_gateway_trusts():
    """gw1 thinks only wd30 is fine, gw2 only wd20: posting from either
    beats posting nothing."""
    assert fe.decide([_doc(("wd30",)), _doc(("wd20",))]) == "wd30"


def test_nobody_healthy_anywhere_decides_nothing():
    assert fe.decide([_doc(())]) is None
    assert fe.decide([]) is None


def test_a_pin_wins_and_conflicting_pins_cancel():
    assert fe.decide([_doc(pin="wd10"), _doc()]) == "wd10"
    assert fe.decide([_doc(pin="wd10"), _doc(pin="wd20")]) == "wd30"


def test_the_vote_KEEPS_its_leader_without_information():
    """⛔ No document, or nobody healthy: neither stop posting (a hole) nor
    start a second poster (duplicates from a new address)."""
    v = fe.Vote()
    assert v.update([_doc()]) and v.leader == "wd30"
    assert not v.update([]) and v.leader == "wd30"
    assert not v.update([_doc(())]) and v.leader == "wd30"
    assert v.update([_doc(("wd20",))]) and (v.previous, v.leader) == ("wd30", "wd20")


def test_stale_and_unreachable_documents_are_ignored():
    fresh, stale = _doc(), _doc(made=T0 - fe.DOC_STALE_S - 1)
    bodies = {"a": fresh, "b": stale}

    def urlopen(url, timeout):
        if url == "c":
            raise urllib.error.URLError("refused")
        return io.BytesIO(json.dumps(bodies[url]).encode())
    got = fe.fetch_documents(["a", "b", "c"], now=T0, urlopen=urlopen)
    assert got == [fresh]


# ── handover ──────────────────────────────────────────────────────────────────

NOW = datetime.fromtimestamp(T0, timezone.utc)


def test_handover_starts_at_the_PREVIOUS_LEADERS_POSTED_POINT():
    """⛔ Not at our own idle cursor: that tracks ARRIVALS, and on Dec 18
    wd30 had posted 16 h less than had arrived.  Starting there would skip
    exactly the backlog the failover exists to deliver."""
    posted = fe._iso(T0 - 16 * 3600)
    own = NOW - timedelta(minutes=2)
    start = fe.handover_since([_doc(posted={"wd30": posted})], "wd30", own, NOW)
    assert start == NOW - timedelta(hours=16)


def test_handover_takes_the_EARLIEST_view_across_electors():
    docs = [_doc(posted={"wd30": fe._iso(T0 - 3600)}),
            _doc(posted={"wd30": fe._iso(T0 - 7200)})]
    assert fe.handover_since(docs, "wd30", NOW, NOW) == NOW - timedelta(hours=2)


def test_handover_without_a_posted_point_goes_back_the_fallback():
    assert fe.handover_since([_doc()], "wd30", NOW, NOW) == \
        NOW - timedelta(seconds=fe.HANDOVER_FALLBACK_S)


def test_handover_with_fallback_zero_keeps_its_own_cursor():
    """PSKReporter has no skip-known filter, so it must not replay a day."""
    own = NOW - timedelta(minutes=3)
    assert fe.handover_since([_doc()], "wd30", own, NOW, 0) == own


def test_handover_never_goes_back_more_than_HANDOVER_MAX():
    docs = [_doc(posted={"wd30": fe._iso(T0 - 30 * 86400)})]
    assert fe.handover_since(docs, "wd30", NOW, NOW) == \
        NOW - timedelta(seconds=fe.HANDOVER_MAX_S)


def test_a_host_that_was_already_leader_keeps_its_cursor():
    """A restart of the leader: its own watermark IS its posted point."""
    own = NOW - timedelta(minutes=5)
    v = fe.Vote(leader="wd30", docs=[_doc()])
    assert fe.promotion_start(v, this_host="wd30", last_role="leader",
                              own=own, now=NOW)[0] == own


def test_a_restarted_idle_host_finds_the_leader_from_the_documents():
    posted = fe._iso(T0 - 4 * 3600)
    v = fe.Vote(leader="wd20", previous=None,
                docs=[_doc(("wd20", "wd10"), roles={"wd30": "leader"},
                           posted={"wd30": posted})])
    start, why = fe.promotion_start(v, this_host="wd20", last_role="idle",
                                    own=NOW, now=NOW)
    assert start == NOW - timedelta(hours=4) and "wd30" in why


# ── the elector, drilled ─────────────────────────────────────────────────────

class World:
    """Three candidates' status rows and one gateway's reflector queues."""

    def __init__(self, root: Path, now: float):
        self.now = now
        self.root = root
        self.down = set()
        self.rows = {}
        for c in fe.PREFERENCE:
            (root / c.upper()).mkdir(parents=True, exist_ok=True)
            self.set(c, role="leader" if c == "wd30" else "idle")

    def set(self, c, role="idle", newest_ago=60, posted_ago=None, ok_ago=30, updated_ago=30):
        rows = []
        for s in fe.SERVICES:
            rows.append({"service": s, "role": role,
                         "posted": (self.now - posted_ago) if posted_ago is not None
                         else (self.now - 120 if role == "leader" else 0),
                         "ok": self.now - ok_ago if ok_ago is not None else 0,
                         "newest": self.now - newest_ago if newest_ago is not None else 0,
                         "updated": self.now - updated_ago})
        self.rows[c] = rows

    def queue(self, c, n, age_s):
        d = self.root / c.upper()
        for i in range(n):
            f = d / f"x{i}.tbz"
            f.write_bytes(b"")
            os.utime(f, (self.now - age_s, self.now - age_s))

    def query(self, addr, host):
        if host in self.down:
            raise OSError("timed out")
        return self.rows[host]

    def tick(self, dt=fe.PROBE_SEC):
        self.now += dt
        for c, rows in self.rows.items():
            for r in rows:
                for k in ("posted", "ok", "newest", "updated"):
                    if r[k]:
                        r[k] += dt
        for d in self.root.iterdir():
            for f in d.iterdir():
                st = f.stat()
                os.utime(f, (st.st_atime, st.st_mtime))  # ages with the clock


def _elector(world: World, state: Path, gateway="gw1"):
    return fel.Elector(gateway=gateway, candidates=list(fe.PREFERENCE),
                       addrs=dict(fel.DEFAULT_CANDIDATE_ADDRS), queue_dir=world.root,
                       state_dir=state, pins={}, query=world.query,
                       clock=lambda: world.now)


def _run(el, world, probes):
    for _ in range(probes):
        world.tick()
        el.probe()
    return el.docs["wsprnet"]


def test_drill_all_well_elects_wd30():
    with tempfile.TemporaryDirectory() as tmp:
        w = World(Path(tmp) / "q", T0)
        el = _elector(w, Path(tmp) / "s")
        doc = _run(el, w, 1)
        assert doc["leader"] == "wd30" and fe.decide([doc]) == "wd30"


def test_DRILL_DEC17_DISK_FULL_hands_over_to_wd20_from_wd30s_posted_point():
    """wd30 stops storing, its gateway queue grows, wd20 and wd10 carry on.
    Within FAIL_AFTER probes wd20 leads, starting where wd30 stopped posting."""
    with tempfile.TemporaryDirectory() as tmp:
        w = World(Path(tmp) / "q", T0)
        el = _elector(w, Path(tmp) / "s")
        _run(el, w, 1)
        w.set("wd30", role="leader", newest_ago=3600, posted_ago=3700, ok_ago=30)
        w.queue("wd30", 50, 3600)
        doc = _run(el, w, fe.FAIL_AFTER - 1)
        assert doc["leader"] == "wd30", "one bad stretch shorter than FAIL_AFTER must not move it"
        doc = _run(el, w, 1)
        assert fe.decide([doc]) == "wd20"
        reasons = " ".join(doc["candidates"]["wd30"]["reasons"])
        assert "queue stuck" in reasons and "behind the freshest" in reasons
        v = fe.Vote(leader="wd30")
        v.update([doc])
        start, _ = fe.promotion_start(v, this_host="wd20", last_role="idle",
                                      own=datetime.fromtimestamp(w.now, timezone.utc),
                                      now=datetime.fromtimestamp(w.now, timezone.utc))
        assert abs(start.timestamp() - (w.now - 3700)) < 1


def test_drill_wd30_unreachable_still_hands_over_from_its_last_posted_point():
    """The one we cannot ask is exactly the one whose posted point we need."""
    with tempfile.TemporaryDirectory() as tmp:
        w = World(Path(tmp) / "q", T0)
        el = _elector(w, Path(tmp) / "s")
        _run(el, w, 2)
        last_posted = el.docs["wsprnet"]["candidates"]["wd30"]["posted_through"]
        w.down.add("wd30")
        doc = _run(el, w, fe.FAIL_AFTER)
        assert fe.decide([doc]) == "wd20"
        assert doc["candidates"]["wd30"]["posted_through"] == last_posted


def test_drill_one_gateway_cut_off_from_wd30_moves_leadership():
    with tempfile.TemporaryDirectory() as tmp:
        w1 = World(Path(tmp) / "q1", T0)
        w2 = World(Path(tmp) / "q2", T0)
        g1, g2 = _elector(w1, Path(tmp) / "s1"), _elector(w2, Path(tmp) / "s2", "gw2")
        w2.down.add("wd30")
        d1, d2 = _run(g1, w1, fe.FAIL_AFTER + 1), _run(g2, w2, fe.FAIL_AFTER + 1)
        assert d1["leader"] == "wd30" and d2["leader"] == "wd20"
        assert fe.decide([d1, d2]) == "wd20"


def test_drill_recovery_waits_RECOVER_AFTER_then_returns_to_wd30():
    with tempfile.TemporaryDirectory() as tmp:
        w = World(Path(tmp) / "q", T0)
        el = _elector(w, Path(tmp) / "s")
        _run(el, w, 1)
        w.down.add("wd30")
        assert _run(el, w, fe.FAIL_AFTER)["leader"] == "wd20"
        w.down.clear()
        w.set("wd30", role="idle")
        assert _run(el, w, fe.RECOVER_AFTER - 1)["leader"] == "wd20"
        assert _run(el, w, 1)["leader"] == "wd30"


def test_drill_a_forwarder_never_installed_is_not_a_candidate():
    """wd10/wd20 today: ClickHouse fine, no forwarder, no status table."""
    with tempfile.TemporaryDirectory() as tmp:
        w = World(Path(tmp) / "q", T0)
        w.rows["wd20"] = w.rows["wd10"] = []
        el = _elector(w, Path(tmp) / "s")
        doc = _run(el, w, 1)
        assert not doc["candidates"]["wd20"]["healthy"]
        w.down.add("wd30")
        assert _run(el, w, fe.FAIL_AFTER)["leader"] is None


def test_hysteresis_SURVIVES_an_elector_restart():
    """A restart must not make a sick server healthy again."""
    with tempfile.TemporaryDirectory() as tmp:
        w = World(Path(tmp) / "q", T0)
        el = _elector(w, Path(tmp) / "s")
        _run(el, w, 1)
        w.down.add("wd30")
        _run(el, w, fe.FAIL_AFTER)
        el2 = _elector(w, Path(tmp) / "s")
        w.down.clear()
        assert _run(el2, w, 1)["leader"] == "wd20"


def test_the_two_services_are_judged_separately():
    with tempfile.TemporaryDirectory() as tmp:
        w = World(Path(tmp) / "q", T0)
        w.rows["wd30"] = [r for r in w.rows["wd30"] if r["service"] == "wsprnet"]
        el = _elector(w, Path(tmp) / "s")
        _run(el, w, 1)
        assert el.docs["wsprnet"]["leader"] == "wd30"
        assert el.docs["pskreporter"]["leader"] == "wd20"


def test_a_missing_status_table_is_an_empty_answer_not_an_outage():
    def urlopen(url, timeout):
        raise urllib.error.HTTPError(url, 404, "nf", {}, io.BytesIO(
            b"Code: 60. DB::Exception: Table wsprdaemon.forwarder_status does not exist. (UNKNOWN_TABLE)"))
    assert fel.query_status("10.112.0.20", "wd20", urlopen=urlopen) == []


def test_status_query_accepts_only_a_bare_host_name():
    """The host is inlined (the public port refuses parameters), so nothing
    but a plain name may reach the SQL."""
    import pytest
    assert "host = 'wd30'" in fe.status_query("wd30")
    for bad in ("wd30' OR 1=1 --", "WD30", "wd30;", ""):
        with pytest.raises(ValueError):
            fe.status_query(bad)


# ── the status row ───────────────────────────────────────────────────────────

class FakeCH:
    def __init__(self, fail=False):
        self.calls, self.fail = [], fail

    def execute(self, sql, params=None):
        self.calls.append((sql, params))
        if self.fail:
            raise RuntimeError("down")
        if sql.startswith("SELECT max(ingested_at)"):
            return [(NOW - timedelta(minutes=1),)]
        return []


def test_the_status_row_carries_role_posted_point_and_newest_source():
    ch = FakeCH()
    sw = fe.StatusWriter(ch, "wsprnet", "wd30", "1.4.0", clock=lambda: T0)
    assert sw.maybe_write("leader", NOW - timedelta(hours=1), NOW, "")
    assert "CREATE TABLE IF NOT EXISTS wsprdaemon.forwarder_status" in ch.calls[0][0]
    assert "wsprdaemon.spots WHERE proxy_upload = 1" in ch.calls[1][0]
    row = dict(zip(fe.STATUS_COLUMNS, ch.calls[2][1][0]))
    assert row["role"] == "leader" and row["host"] == "wd30"
    assert row["posted_through"] == NOW - timedelta(hours=1)
    assert row["newest_source"] == NOW - timedelta(minutes=1)


def test_the_status_row_is_written_at_most_once_a_minute():
    t = [T0]
    sw = fe.StatusWriter(FakeCH(), "wsprnet", "wd30", "x", clock=lambda: t[0])
    assert sw.maybe_write("idle", None, None)
    t[0] += 30
    assert not sw.maybe_write("idle", None, None)
    t[0] += 31
    assert sw.maybe_write("idle", None, None)


def test_a_failing_status_write_is_a_passenger_and_warns_once():
    logs, t = [], [T0]
    sw = fe.StatusWriter(FakeCH(fail=True), "pskreporter", "wd30", "x",
                         log=logs.append, clock=lambda: t[0])
    for _ in range(3):
        assert not sw.maybe_write("idle", None, None)
        t[0] += 61
    assert len(logs) == 1


def test_the_ddl_has_every_status_column():
    for col in fe.STATUS_COLUMNS:
        assert f"{col} " in fe.STATUS_DDL


# ── the wsprnet forwarder, end to end ────────────────────────────────────────

def _forwarder_run(docs, this_host, role="", own_ago_min=2):
    with tempfile.TemporaryDirectory() as tmp:
        wm = Path(tmp) / "watermark"
        own = datetime.now(timezone.utc) - timedelta(minutes=own_ago_min)
        wf.write_watermark(wm, own)
        if role:
            (Path(tmp) / "role").write_text(role + "\n")
        cfg = wf.ForwarderConfig(this_host=this_host, watermark_path=wm,
                                 once=True, skip_known=False, settle_sec=0)
        seen = {}

        def fetch(client, *, since, batch_size, until=None, desc=False):
            seen["since"] = since
            return []
        with mock.patch.object(wf, "fetch_documents", return_value=docs), \
             mock.patch.object(wf, "fetch_pending", side_effect=fetch):
            wf._STOP = False
            wf.run_loop(cfg, ch_client_factory=FakeCH)
        return own, seen.get("since"), (Path(tmp) / "role").read_text().strip() \
            if (Path(tmp) / "role").exists() else ""


def test_forwarder_PROMOTED_starts_at_the_old_leaders_posted_point():
    posted = datetime.now(timezone.utc) - timedelta(hours=16)
    docs = [_doc(("wd20", "wd10"), roles={"wd30": "leader"},
                 posted={"wd30": posted.isoformat()},
                 made=datetime.now(timezone.utc).timestamp())]
    own, since, role = _forwarder_run(docs, "wd20")
    assert abs((since - posted).total_seconds()) < 1
    assert role == "leader"


def test_forwarder_already_leader_keeps_its_own_cursor():
    docs = [_doc(made=datetime.now(timezone.utc).timestamp(),
                 posted={"wd30": fe._iso(T0)})]
    own, since, role = _forwarder_run(docs, "wd30", role="leader")
    assert since == own and role == "leader"


def test_forwarder_not_elected_stays_idle():
    docs = [_doc(made=datetime.now(timezone.utc).timestamp())]
    own, since, role = _forwarder_run(docs, "wd20")
    assert role == "idle"


def test_forwarder_with_no_elector_never_becomes_leader():
    """⛔ Cold start with both gateways unreachable: not leader."""
    own, since, role = _forwarder_run([], "wd30")
    assert role == "idle"


def test_a_queue_file_shipped_mid_scan_does_not_fail_the_probe():
    """⛔ gw2 2026-12-20 22:59Z: the reflector removed a .tbz between the
    listing and its stat(), and FileNotFoundError failed the whole probe."""
    import tempfile
    from pathlib import Path
    from unittest import mock
    with tempfile.TemporaryDirectory() as tmp:
        q = Path(tmp)
        (q / "a.tbz").write_bytes(b"")
        (q / "b.tbz").write_bytes(b"")
        real_stat = Path.stat

        def stat(self, *a, **k):
            if self.name == "a.tbz":
                raise FileNotFoundError(str(self))
            return real_stat(self, *a, **k)
        with mock.patch.object(Path, "stat", stat):
            files, age = fe.queue_state(q, now=real_stat(q / "b.tbz").st_mtime + 5)
        assert files == 1 and 4 <= age <= 6
