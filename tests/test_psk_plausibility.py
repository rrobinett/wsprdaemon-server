"""Tests for psk_plausibility, the check ahead of PSKReporter posting.

The messages are real decodes read from psk.spots, December 2026.
Run with:  python3 tests/test_psk_plausibility.py
"""
from __future__ import annotations

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

import psk_plausibility as pp            # noqa: E402

T0 = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)
CTY = pp.Countries.load(HERE.parent / "data" / "cty.dat")


def spot(msg, call, grid="", rx="K3LR/D", at=0, freq=14_076_600, snr=-10,
         mode="ft8", late=170):
    t = T0 + timedelta(seconds=at)
    return SimpleNamespace(time=t, ingested_at=t + timedelta(seconds=late),
                           mode=mode, rx_sign=rx, rx_loc="EN91", tx_call=call,
                           grid=grid, frequency=freq, snr_db=snr, dt=0.1,
                           message=msg)


def checker(**kw):
    c = pp.Checker(CTY, **kw)
    # What any day teaches: the grid fields American calls transmit from.
    c.merge_history([(f"K{n}{f}", f"{f}{n}5", ["KPH1", "K6FOD"], 9, T0, T0)
                     for f in ("CN", "CM", "DM", "DN", "EM", "EN", "FM", "FN")
                     for n in (1, 2, 3)])
    return c


def well_heard(c, call, grid, at=0, rxs=("K6FOD", "KPH1", "WW0WWV"), n=3):
    for i in range(n):
        c.observe([spot(f"CQ {call} {grid}", call, grid, rx=r, at=at + 30 * i)
                   for r in rxs])


def reasons(outs, outcome=None):
    return [o.reason for o in outs if outcome in (None, o.outcome)]


class TestFirstHearing(unittest.TestCase):
    def held(self, s):
        c = checker()
        c.observe([s])
        return c.waiting()

    def test_a_plausible_CQ_passes_at_once(self):
        self.assertEqual(self.held(spot("CQ HC1DAZ FI09", "HC1DAZ", "FI09")), 0)

    def test_each_real_false_decode_is_held(self):
        for msg, call, grid in [
            ("K1ABC XX9OFZ QN41 ? a2", "XX9OFZ", "QN41"),   # marked ?
            ("CQ UB1AUY/P KN71 ? a1", "UB1AUY/P", "KN71"),  # marked ?
            ("5G4UEE PA6OEF PB67", "PA6OEF", "PB67"),       # Dutch call, Siberia
            ("46YL 13MSDH <...> RRR", "13MSDH", ""),        # no such form
            ("TU; FJ2SKB C56LVA 589 2386", "FJ2SKB", ""),   # neither grid nor CQ
            ("CQ M6J8U0O", "M6J8U0O", ""),                  # no such form
            ("NR6ZYS 1G1UUF/P R CB62", "1G1UUF/P", "CB62"), # no such prefix
        ]:
            with self.subTest(msg):
                self.assertEqual(self.held(spot(msg, call, grid, mode="ft4")), 1)

    def test_a_second_hearing_releases_it(self):
        c = checker()
        c.observe([spot("W1AW WB2XYZ R-05", "WB2XYZ")])
        self.assertEqual(c.waiting(), 1)
        out = c.observe([spot("W1AW WB2XYZ RR73", "WB2XYZ", at=30)])
        self.assertEqual([(o.outcome, o.reason) for o in out],
                         [("released", "first_hearing")])
        self.assertEqual(c.waiting(), 0)

    def test_another_receiver_in_the_SAME_batch_confirms_it(self):
        c = checker()
        out = c.observe([spot("W1AW WB2XYZ R-05", "WB2XYZ", rx=r)
                         for r in ("KPH1", "K6FOD")])
        self.assertEqual((out, c.waiting()), ([], 0))

    def test_the_same_row_delivered_twice_is_ONE_hearing(self):
        c = checker()
        s = spot("W1AW WB2XYZ R-05", "WB2XYZ")
        c.observe([s, s])
        c.observe([s])
        self.assertGreater(c.waiting(), 0)

    def test_unconfirmed_for_the_hold_time_means_withheld(self):
        c = checker(hold_sec=3600)
        c.observe([spot("46YL 13MSDH <...> RRR", "13MSDH")])
        self.assertEqual(c.observe([spot("CQ K1ABC FN42", "K1ABC", "FN42", at=3000)]), [])
        out = c.observe([spot("CQ K1ABC FN42", "K1ABC", "FN42", at=3700)])
        self.assertEqual([(o.outcome, o.reason, o.row.tx_call) for o in out],
                         [("withheld", "first_hearing", "13MSDH")])

    def test_a_call_in_the_loaded_history_is_known(self):
        c = pp.Checker(CTY)
        c.merge_history([("WB2XYZ", "", ["KPH1"], 9, T0 - timedelta(hours=9),
                          T0 - timedelta(hours=1))])
        c.observe([spot("W1AW WB2XYZ R-05", "WB2XYZ")])
        self.assertEqual(c.waiting(), 0)

    def test_a_different_grid_does_not_confirm_the_first_one(self):
        """A garbled grid on a new call must not ride out on the true one."""
        c = checker()
        c.observe([spot("4Q5PYN WB2XYZ AC66", "WB2XYZ", "AC66")])
        c.observe([spot("CQ WB2XYZ FN30", "WB2XYZ", "FN30", at=60, rx="KPH1")])
        self.assertEqual(c.waiting(), 1)

    def test_special_event_calls_need_only_a_second_hearing(self):
        c = checker()
        c.observe([spot("CQ W1AW/0NE", "W1AW/0NE")])
        c.observe([spot("CQ W1AW/0NE", "W1AW/0NE", at=30)])
        self.assertEqual(c.waiting(), 0)

    def test_msk144_is_not_judged(self):
        self.assertEqual(self.held(spot("W4HP WA2FZW R+05", "WA2FZW",
                                        mode="msk144")), 0)


class TestNotACall(unittest.TestCase):
    def test_words_and_numbers_never_pass_however_often_heard(self):
        c = checker(hold_sec=600)
        out = []
        for i in range(4):
            out += c.observe([spot("GRACIAS 73", "73", rx=r, at=i * 400)
                              for r in ("KPH1", "K6FOD")])
        self.assertIn("not_a_call", reasons(out, "withheld"))
        self.assertNotIn("released", [o.outcome for o in out])


class TestGridHistory(unittest.TestCase):
    def test_N8TCP_in_NP75_is_held_as_an_impossible_jump(self):
        c = checker()
        well_heard(c, "N8TCP", "EN91")
        c.observe([spot("<...> N8TCP NP75", "N8TCP", "NP75", rx="KFS/OMNI", at=600)])
        self.assertEqual(c.waiting("grid_jump"), 1)

    def test_it_is_not_released_merely_because_the_true_grid_is_heard_later(self):
        c = checker(hold_sec=3600)
        well_heard(c, "N8TCP", "EN91")
        c.observe([spot("<...> N8TCP NP75", "N8TCP", "NP75", rx="KFS/OMNI", at=600)])
        for at in (1200, 1800, 3000):
            c.observe([spot("CQ N8TCP EN91", "N8TCP", "EN91", at=at)])
        self.assertEqual(c.waiting("grid_jump"), 1)
        out = c.observe([spot("CQ N8TCP EN91", "N8TCP", "EN91", at=4300)])
        self.assertEqual(reasons(out, "withheld"), ["grid_jump"])

    def test_the_same_new_grid_from_a_second_receiver_releases_it(self):
        c = checker()
        well_heard(c, "K7ACZ", "CN87")
        c.observe([spot("CQ K7ACZ DM34", "K7ACZ", "DM34", at=600)])
        out = c.observe([spot("CQ K7ACZ DM34", "K7ACZ", "DM34", rx="KPH1", at=630)])
        self.assertIn("grid_jump", reasons(out, "released"))

    def test_time_enough_to_travel_passes(self):
        c = checker()
        well_heard(c, "K7ACZ", "CN87")
        c.observe([spot("CQ K7ACZ DM34", "K7ACZ", "DM34", at=6 * 3600)])
        self.assertEqual(c.waiting(), 0)

    def test_a_neighbouring_grid_passes(self):
        c = checker()
        well_heard(c, "SP5AMK", "KO01")
        c.observe([spot("DA6DNA SP5AMK KO02", "SP5AMK", "KO02", at=120)])
        self.assertEqual(c.waiting(), 0)

    def test_a_thin_history_does_not_hold_a_new_grid(self):
        c = checker()
        c.observe([spot("CQ WB9DEH EM58", "WB9DEH", "EM58")])
        c.observe([spot("CQ WB9DEH DM34", "WB9DEH", "DM34", at=60)])
        self.assertEqual(c.waiting(), 0)

    def test_a_far_grid_outside_the_country_is_held_even_with_time_to_travel(self):
        c = checker()
        well_heard(c, "N8TCP", "EN91")
        c.observe([spot("<...> N8TCP NP75", "N8TCP", "NP75", at=20 * 3600)])
        self.assertEqual(c.waiting("grid_country"), 1)

    def test_RR73_is_not_a_grid(self):
        c = checker()
        well_heard(c, "N8TCP", "EN91")
        c.observe([spot("K1ABC N8TCP RR73", "N8TCP", "RR73", at=120)])
        self.assertEqual(c.waiting(), 0)


class TestTwoPlaces(unittest.TestCase):
    def test_one_call_confirmed_in_two_places_is_flagged_ONCE_and_not_held(self):
        c = checker()
        well_heard(c, "NZ3C", "FM15")
        out = []
        for i in range(6):
            out += c.observe([spot("CQ NZ3C DM09", "NZ3C", "DM09", rx=r, at=90 + 30 * i)
                              for r in ("KPH1", "K6FOD", "WW0WWV")])
        self.assertEqual([(o.outcome, o.reason) for o in out],
                         [("flagged", "two_places")])
        self.assertEqual(c.waiting(), 0)

    def test_one_transmission_is_not_enough_to_flag(self):
        c = checker()
        well_heard(c, "NZ3C", "FM15")
        out = c.observe([spot("CQ NZ3C DM09", "NZ3C", "DM09", rx=r, at=90)
                         for r in ("KPH1", "K6FOD", "WW0WWV")])
        self.assertEqual((out, c.waiting()), ([], 0))

    def test_a_confirmed_grid_that_does_not_fit_the_country_is_flagged(self):
        c = checker()
        well_heard(c, "KK7ZEQ", "CN94")
        out = []
        for i in range(3):
            out += c.observe([spot("CQ KK7ZEQ RR96", "KK7ZEQ", "RR96", rx=r,
                                   at=600 + 30 * i) for r in ("KPH1", "K6FOD")])
        self.assertIn("grid_country", reasons(out, "flagged"))
        self.assertEqual(c.waiting(), 0)


class TestContradiction(unittest.TestCase):
    TRUE = "W1AW/3PA W6RJM CM87"

    def test_the_odd_one_out_in_the_same_slot_is_held(self):
        c = checker()
        c.observe([spot(self.TRUE, "W6RJM", "CM87", rx=r, freq=14_075_084)
                   for r in ("KPH1", "K6FOD", "WW0WWV")]
                  + [spot("CQ W6RJM DF43 ? a1", "W6RJM", "DF43",
                          rx="AB4EJ-RX888", freq=14_075_085)])
        self.assertEqual(c.waiting("contradicted"), 1)

    def test_a_hidden_callsign_is_not_a_contradiction(self):
        c = checker()
        c.observe([spot(self.TRUE, "W6RJM", "CM87", rx=r) for r in ("KPH1", "K6FOD")]
                  + [spot("<...> W6RJM CM87", "W6RJM", "CM87", rx="KFS/SE"),
                     spot("W1AW/3PA W6RJM CM87 a1", "W6RJM", "CM87", rx="KFS/NW")])
        self.assertEqual(c.waiting(), 0)

    def test_a_station_sending_several_messages_at_once_is_not_contradicted(self):
        """W1AW and other special events do; the grid is not in dispute."""
        c = checker()
        c.observe([spot("K3ZYK W1AW/4NC 73", "W1AW/4NC", rx=r) for r in ("KPH1", "K6FOD")]
                  + [spot("VU3ZTN W1AW/4NC 73", "W1AW/4NC", rx="KC4AAA-2")])
        c.observe([spot("CQ USA KC1OT FN31", "KC1OT", "FN31", rx=r, at=30)
                   for r in ("KPH1", "K6FOD")]
                  + [spot("N4LEQ KC1OT FN31", "KC1OT", "FN31", rx="AC0G/ND", at=30)])
        self.assertEqual(c.waiting(), 0)

    def one_garbled(self, *others, before=(), freq=14_076_600):
        c = checker()
        for b in before:
            c.observe([b])
        c.observe([spot("CQ W6RJM EL29", "W6RJM", "EL29", at=30, freq=freq,
                        rx="AB4EJ-RX888")] + list(others))
        return c.waiting("contradicted")

    def others(self, *rxs):
        return [spot("AA1V W6RJM R-05", "W6RJM", rx=r, at=30) for r in rxs]

    def test_one_dissenter_is_not_enough(self):
        self.assertEqual(self.one_garbled(*self.others("KPH1", "K6FOD")), 1)
        self.assertEqual(self.one_garbled(*self.others("KPH1")), 0)

    def test_another_frequency_is_another_transmission(self):
        self.assertEqual(self.one_garbled(*self.others("KPH1", "K6FOD"),
                                          freq=7_076_600), 0)

    def test_a_grid_already_confirmed_is_not_contradicted(self):
        self.assertEqual(self.one_garbled(
            *self.others("KPH1", "K6FOD"),
            before=[spot("CQ W6RJM EL29", "W6RJM", "EL29", at=0)]), 0)


class TestBeforeHistoryAndBounds(unittest.TestCase):
    def test_nothing_is_judged_before_the_history_loads(self):
        c = pp.Checker(CTY)
        self.assertEqual(c.observe([spot("46YL 13MSDH <...> RRR", "13MSDH")]), [])
        self.assertEqual(c.waiting(), 0)

    def test_old_calls_are_forgotten(self):
        c = checker(history_sec=86400)
        well_heard(c, "N8TCP", "EN91")
        c.observe([spot("CQ K1ABC FN42", "K1ABC", "FN42", at=3 * 86400)])
        self.assertNotIn("N8TCP", c.calls)

    def history(self, slots=1, hours=20):
        t = T0 - timedelta(hours=hours)
        c = checker()
        c.merge_history([("WB2XYZ", "FN30", ["K3LR/D"], slots, t, t)])
        return c, t

    def test_a_restart_does_not_make_a_heard_call_new(self):
        c, _ = self.history()
        c.observe([spot("W1AW WB2XYZ R-10", "WB2XYZ")])
        self.assertEqual(c.waiting(), 0)

    def test_a_spot_uploaded_again_after_a_restart_is_still_ONE_hearing(self):
        c = checker()
        c.merge_history([("46YL", "", ["K3LR/D"], 1, T0, T0)])
        c.observe([spot("K1ABC 46YL R-10", "46YL")])
        self.assertEqual(c.waiting(), 1)

    def test_learning_without_judging(self):
        c = checker()
        now = c._now
        c.learn([spot("W1AW WB2XYZ R-05", "WB2XYZ", at=-7200)])
        self.assertEqual((c.waiting(), c._now), (0, now))
        c.observe([spot("W1AW WB2XYZ R-10", "WB2XYZ")])
        self.assertEqual(c.waiting(), 0)

    def test_stop_reports_what_still_waits(self):
        c = checker()
        c.observe([spot("46YL 13MSDH <...> RRR", "13MSDH")])
        self.assertEqual([o.outcome for o in c.close()], ["unresolved"])
        self.assertEqual(c.waiting(), 0)


class TestCountries(unittest.TestCase):
    def test_prefixes(self):
        for call, want in [("K1ABC", "United States"), ("PJ4/K1ABC", "Bonaire"),
                           ("K1ABC/7", "United States"), ("DL1ABC/P", "Fed. Rep. of Germany"),
                           ("W1AW/0NE", "United States"), ("1G1UUF/P", None),
                           ("K1ABC/MM", None)]:
            with self.subTest(call):
                self.assertEqual(CTY.entity(call), want)


if __name__ == "__main__":
    unittest.main()
