"""The plausibility check inside pskreporter_forwarder: report only.

Run with:  python3 tests/test_psk_spot_check_forwarder.py
"""
from __future__ import annotations

import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))

import test_pskreporter_forwarder as base     # noqa: E402  (fakes)
import pskreporter_forwarder as pf            # noqa: E402

UTC = timezone.utc
NOW = datetime.now(UTC).replace(microsecond=0)


def row(msg, call, grid="", rx="K3LR/D", ago=200):
    t = (NOW - timedelta(seconds=ago)).replace(tzinfo=None)
    return (t, t + timedelta(seconds=170), "ft8", rx, "EN91", call, grid,
            14_076_600, -10, 0.1, msg)


BAD = row("46YL 13MSDH <...> RRR", "13MSDH", ago=300)
GOOD = row("CQ HC1DAZ FI09", "HC1DAZ", "FI09", ago=300)


class Ch:
    """Answers the forwarder's queries and keeps its inserts."""
    def __init__(self, rows=(), history=(), fail=()):
        self.rows, self.history, self.fail = list(rows), list(history), fail
        self.sql, self.inserted = [], []

    def execute(self, sql, params=None):
        self.sql.append(sql)
        for word in self.fail:
            if word in sql:
                raise RuntimeError(f"no {word}")
        if sql.startswith("INSERT INTO psk.spot_check"):
            self.inserted += params
            return len(params)
        if "GROUP BY call, g" in sql:
            return self.history
        if "ingested_at > %(since)s" in sql and "max(" not in sql:
            since = params["since"].replace(tzinfo=None)
            until = params.get("until", NOW + timedelta(days=1)).replace(tzinfo=None)
            return [r for r in self.rows if since < r[1] <= until][:params["lim"]]
        return []


def pump(sc):
    """Let the history thread finish."""
    sc.thread.join(5)


class TestSpotCheck(unittest.TestCase):
    def fetched(self, *rows):
        return pf.fetch_pending(Ch(rows), since=NOW - timedelta(days=1), batch_size=99)

    def test_rows_carry_the_message(self):
        self.assertEqual(self.fetched(BAD)[0].message, "46YL 13MSDH <...> RRR")

    def test_history_loads_then_outcomes_reach_the_table(self):
        ch = Ch()
        sc = pf.SpotCheck(lambda: ch, hold_sec=60)
        sc.start(until=NOW)
        pump(sc)
        sc.observe(self.fetched(BAD, GOOD))
        self.assertEqual(ch.inserted, [])
        later = self.fetched(row("CQ HC1DAZ FI09", "HC1DAZ", "FI09", ago=60))
        sc.observe(later)
        sc.close()
        self.assertEqual([(r["tx_call"], r["outcome"], r["reason"], r["mode_run"])
                          for r in ch.inserted],
                         [("13MSDH", "withheld", "first_hearing", "report")])

    def test_a_broken_table_or_history_only_warns(self):
        for word in ("CREATE TABLE", "GROUP BY call, g", "INSERT INTO"):
            with self.subTest(word):
                sc = pf.SpotCheck(lambda: Ch(fail=(word,)), hold_sec=0, retry_sec=0.01)
                with self.assertLogs(pf.logger, "WARNING"):
                    sc.start(until=NOW)
                    sc.thread.join(0.1)       # may still be retrying
                    sc.observe(self.fetched(BAD))
                    sc.observe(self.fetched(BAD))
                    sc.close()

    def test_a_history_that_fails_once_is_read_again(self):
        bad, good = Ch(fail=("GROUP BY call, g",)), Ch()
        turns = [bad, good]
        sc = pf.SpotCheck(lambda: turns.pop(0) if turns else good, retry_sec=0.01)
        with self.assertLogs(pf.logger, "WARNING") as log:
            sc.start(until=NOW)
            pump(sc)
        self.assertEqual(len(log.records), 1)
        sc.observe(self.fetched(BAD))
        self.assertEqual(sc.checker.waiting(), 1)

    def judged(self, ch, **kw):
        """A check that has just withheld one spot."""
        sc = pf.SpotCheck(lambda: ch, hold_sec=0, **kw)
        sc.start(until=NOW)
        pump(sc)
        sc.observe(self.fetched(BAD))
        return sc

    def test_a_database_that_hangs_does_not_hold_up_posting(self):
        ch, gate = Ch(), threading.Event()
        real = ch.execute
        ch.execute = lambda sql, p=None: (
            gate.wait(5) if sql.startswith("INSERT") else None, real(sql, p))[1]
        t0 = time.monotonic()
        sc = self.judged(ch, close_sec=0.05)
        sc.close()
        self.assertLess(time.monotonic() - t0, 1.0)
        gate.set()

    def test_writing_resumes_when_the_database_returns(self):
        ch = Ch(fail=("INSERT INTO",))
        with self.assertLogs(pf.logger, "WARNING"):
            sc = self.judged(ch, retry_sec=0.02)
            time.sleep(0.1)
            self.assertIn("1 not written", sc.summary())
            ch.fail = ()
            time.sleep(0.1)
        self.assertEqual([r["tx_call"] for r in ch.inserted], ["13MSDH"])
        self.assertNotIn("not written", sc.summary())
        sc.close()

    def test_a_bug_in_the_check_turns_it_off_and_never_raises(self):
        sc = pf.SpotCheck(lambda: Ch())
        sc.start(until=NOW)
        pump(sc)
        sc.checker.observe = lambda rows: 1 / 0
        with self.assertLogs(pf.logger, "ERROR") as log:
            sc.observe(self.fetched(BAD))
            sc.observe(self.fetched(BAD))
        self.assertEqual(len(log.records), 1)

    def test_only_off_and_report_exist(self):
        self.assertEqual(pf.check_mode("report"), "report")
        self.assertEqual(pf.check_mode(""), "off")
        with self.assertLogs(pf.logger, "WARNING"):
            self.assertEqual(pf.check_mode("enforce"), "off")


class TestTheLoopPostsEverything(unittest.TestCase):
    def run_once(self, check, behind=300, catchup=0, **ch_kw):
        base._install_fake_pskreporter()
        ch = Ch([BAD, GOOD], **ch_kw)
        d = Path(tempfile.mkdtemp())
        pf.write_watermark(d / "watermark", NOW - timedelta(seconds=behind))
        cfg = pf.ForwarderConfig(this_host="wd30", pin_leader="wd30",
                                 watermark_path=d / "watermark", check=check,
                                 catchup_after_sec=catchup)
        pf._STOP = False
        old = pf._interruptible_sleep

        def stop(_s):
            pf._STOP = True
        pf._interruptible_sleep = stop
        try:
            pf.run_loop(cfg, ch_client_factory=lambda: ch)
        finally:
            pf._interruptible_sleep, pf._STOP = old, False
        posted = sorted(s["callsign"] for i in base._FakeFtlibPskReporter.instances
                        for s in i.spots)
        return posted, ch

    def test_report_mode_posts_the_doubtful_spot_too(self):
        posted, ch = self.run_once("report")
        self.assertEqual(posted, ["13MSDH", "HC1DAZ"])
        self.assertTrue(any("CREATE TABLE" in s for s in ch.sql))

    def test_off_asks_the_database_nothing_extra(self):
        posted, ch = self.run_once("off")
        self.assertEqual(posted, ["13MSDH", "HC1DAZ"])
        self.assertFalse(any("spot_check" in s or "GROUP BY call" in s for s in ch.sql))

    def test_posting_survives_a_check_whose_database_fails(self):
        posted, _ = self.run_once("report", fail=("CREATE TABLE", "GROUP BY call, g",
                                                  "INSERT INTO psk.spot_check"))
        self.assertEqual(posted, ["13MSDH", "HC1DAZ"])

    def test_history_reaches_over_a_gap_set_aside_for_catch_up(self):
        seen = []
        old = pf.SpotCheck.start
        pf.SpotCheck.start = lambda sc, *, until: seen.append(until)
        try:
            self.run_once("report", behind=7200, catchup=600)
        finally:
            pf.SpotCheck.start = old
        self.assertGreater(seen[0], NOW - timedelta(seconds=120))

    def test_backlog_rows_are_learned(self):
        seen = []
        old = pf.SpotCheck.learn
        pf.SpotCheck.learn = lambda sc, rows: seen.extend(r.tx_call for r in rows)
        try:
            self.run_once("report", behind=7200, catchup=600)
        finally:
            pf.SpotCheck.learn = old
        self.assertEqual(sorted(seen), ["13MSDH", "HC1DAZ"])


if __name__ == "__main__":
    unittest.main()
