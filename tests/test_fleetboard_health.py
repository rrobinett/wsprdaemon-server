"""The heartbeat's own word raises alarms: a lost instrument, GPS time lost, stuck
uploads, and a station that reports but sends no data.

UACNJ's heartbeat named its RX888 absent in every row from 2026-12-26 to 2027-01-02.
No alarm was open for it, and the heartbeat itself kept off_air away."""
import json
from datetime import timedelta

import pytest

from tests.test_fleetboard_checks import NOW, _checks, _live, _run, _st, _add
from fleetboard import alarms, board_v3, sources
from fleetboard.checks import HEALTH_CHECKS, evaluate, verdict
from fleetboard.sources import Activity, DeviceHealth, Health, TierHealth, UploadHealth, parse, queries
from fleetboard.stations import Station, StationActivity, fold

M = timedelta(minutes=1)
H = timedelta(hours=1)
D = timedelta(days=1)


def _with(**kw):
    st, sa = _live()
    sa.last_arrival["status"] = NOW - 2 * M
    sa.health = Health(**kw)
    return st, sa


def _dev(ok=None, bad=None, lost=None, first=20 * D, last=2 * M):
    at = lambda d: None if d is None else NOW - d  # noqa: E731
    return DeviceHealth(NOW - first, NOW - last, at(ok), at(bad), at(lost))


def _one(pair, live=None):
    return [f for f in _run([pair], live=live) if f.station == "A"]


# ---- instruments -------------------------------------------------------------

@pytest.mark.parametrize("dev,state", [
    (_dev(ok=40 * M, lost=2 * M), "absent"),
    (_dev(ok=40 * M, bad=2 * M), "fault"),
    (_dev(lost=2 * M), "absent"),               # never seen working here, known by its serial
    (_dev(ok=5 * D), "gone"),                   # the heartbeat stopped naming it
    (_dev(ok=5 * D, lost=40 * M, bad=2 * M), "fault"),
    (_dev(ok=5 * D, bad=3 * D), "gone"),        # an old fault does not explain today
])
def test_an_instrument_that_stopped_working_alarms(dev, state):
    fs = _one(_with(devices={"rx888": dev}))
    assert _checks(fs) == [("A", "instrument_down", "rx888")]
    assert fs[0].numbers["state"] == state


@pytest.mark.parametrize("dev", [
    _dev(ok=2 * M),
    _dev(ok=2 * M, lost=2 * M),                 # a second card, configured and absent
    _dev(ok=31 * M, lost=2 * M),                # 29 min: a re-enumeration, a restart
    _dev(),                                     # declared, never fitted, never known
    _dev(lost=2 * M, first=20 * M),             # a station that only just began to report
])
def test_a_working_short_or_never_fitted_instrument_raises_nothing(dev):
    assert _one(_with(devices={"magnetometer": dev})) == []


# ---- time --------------------------------------------------------------------

def _tier(gps=2 * M, share=0.9, tier="T6", last=2 * M):
    return TierHealth(NOW - last, None if gps is None else NOW - gps, share, tier)


def test_a_station_that_lost_gps_time_for_an_hour_alarms():
    fs = _one(_with(tier=_tier(gps=62 * M, tier="T2")))
    assert _checks(fs) == [("A", "timing_low", "")] and fs[0].numbers["tier"] == "T2"


@pytest.mark.parametrize("t", [_tier(), _tier(gps=61 * M, tier="T2"),
                               _tier(gps=None, share=0.0, tier="T2")])
def test_gps_time_a_short_gap_or_no_gps_clock_raises_nothing(t):
    assert _one(_with(tier=t)) == []


def test_a_timing_alarm_outlasts_the_week_that_makes_low_time_look_usual():
    pair = _with(tier=_tier(gps=8 * D, share=0.0, tier="T2"))
    assert _one(pair) == []
    assert _checks(_one(pair, live={"A": {("timing_low", "")}})) == [("A", "timing_low", "")]


def test_a_tier_that_is_not_one_is_not_passed_on():
    assert _one(_with(tier=_tier(gps=2 * H, tier="<b>")))[0].numbers["tier"] == "none"


# ---- uploads -----------------------------------------------------------------

def _up(clear=2 * M, waiting=0, dead=0, first=D, last=2 * M):
    return UploadHealth(NOW - first, NOW - last, None if clear is None else NOW - clear, waiting, dead)


@pytest.mark.parametrize("u,hit", [
    (_up(), False),
    (_up(clear=5 * H, waiting=3), False),
    (_up(clear=7 * H, waiting=3), True),
    (_up(clear=None, waiting=1), True),
    (_up(clear=None, waiting=1, first=H), False),
    (_up(clear=7 * H, waiting=0), False),
    (_up(dead=1), True),
])
def test_uploads_stuck(u, hit):
    fs = _one(_with(uploads={"grape-psws": u}))
    assert _checks(fs) == ([("A", "uploads_stuck", "grape-psws")] if hit else [])


def test_a_pipeline_named_for_a_host_is_not_published():
    fs = _one(_with(uploads={"psk-recorder-W3USR-06-status.local": _up(dead=1)}))
    assert fs[0].subject.startswith("pipeline-") and "local" not in json.dumps([fs[0].subject, fs[0].numbers])


# ---- a heartbeat and no data ---------------------------------------------------

def _mute(ago=3 * H):
    sa = _add(StationActivity(), "wspr_noise", ago=ago, gap=120.0)
    sa.last_arrival["status"] = NOW - 2 * M
    sa.usual_gap_s["status"] = 300.0
    return _st(), sa


def test_a_heartbeat_without_data_alarms_once():
    assert _checks(_one(_mute())) == [("A", "no_data", "")]


def test_a_lost_receiver_explains_the_missing_data():
    st, sa = _mute()
    sa.health = Health(devices={"rx888": _dev(lost=2 * M)})
    assert _checks(_one((st, sa))) == [("A", "instrument_down", "rx888")]


def test_a_lost_magnetometer_does_not():
    st, sa = _mute()
    sa.health = Health(devices={"magnetometer": _dev(lost=2 * M)})
    assert _checks(_one((st, sa))) == [("A", "instrument_down", "magnetometer"), ("A", "no_data", "")]


def test_a_station_that_never_sent_data_is_not_mute():
    sa = StationActivity(last_arrival={"status": NOW - 2 * M})
    assert _one((_st(), sa)) == []


def test_a_silent_station_is_off_the_air_not_mute():
    st, sa = _mute()
    sa.last_arrival["status"] = NOW - 3 * H
    assert _checks(_one((st, sa))) == [("A", "off_air", "")]


# ---- silence proves nothing ----------------------------------------------------

def test_a_live_alarm_holds_while_the_heartbeat_is_stale():
    pair = _with(devices={"rx888": _dev(ok=40 * M, last=35 * M)}, tier=_tier(last=35 * M),
                 uploads={"p": _up(last=35 * M)})
    live = {"A": {("instrument_down", "rx888"), ("timing_low", ""), ("uploads_stuck", "p")}}
    assert _one(pair) == []
    assert {(f.check, f.subject) for f in _one(pair, live=live)} == live["A"]
    st, sa = _live()
    assert len(_one((st, sa), live=live)) == 3          # no heartbeat at all


def test_a_fresh_heartbeat_releases_it():
    pair = _with(devices={"rx888": _dev(ok=2 * M)}, tier=_tier(), uploads={"p": _up()})
    live = {"A": {("instrument_down", "rx888"), ("timing_low", ""), ("uploads_stuck", "p")}}
    assert _one(pair, live=live) == []


# ---- the plumbing ----------------------------------------------------------------

def test_parse_reads_the_four_queries_by_station():
    r = {"status_span": [("AC0G-SIGMA", NOW - D, NOW)],
         "status_devices": [("AC0G-SIGMA", "rx888", NOW, None, None), ("AC0G-SIGMA", "", None, None, None),
                            ("AC0G-SIGMA", "<b>", NOW, None, None)],
         "status_tier": [("AC0G-SIGMA", NOW, None, 0.0, "T2")],
         "status_uploads": [("AC0G-SIGMA", "p", NOW - D, NOW, None, 2, 1)]}
    h = parse(r).health["AC0G-SIGMA"]
    assert h.devices == {"rx888": DeviceHealth(NOW - D, NOW, NOW, None, None)}
    assert h.tier == TierHealth(NOW, None, 0.0, "T2")
    assert h.uploads == {"p": UploadHealth(NOW - D, NOW, None, 2, 1)}


def test_health_finds_its_station_by_name_or_alias():
    h = Health()
    act = Activity(health={"AC0G-SIGMA": h})
    sts = [Station("AC0G-S", "", {"ft8": ("AC0G/S", "AC0G-SIGMA")}), Station("AC0G-B4", "", {"ft8": ("AC0G/B4",)})]
    got = fold(act, sts)
    assert got["AC0G-S"].health is h and got["AC0G-B4"].health is None


def test_the_queries_read_no_row_stamped_ahead_and_only_known_absences():
    q = queries(NOW)
    for n in ("status_span", "status_devices", "status_tier", "status_uploads"):
        assert "time <= received_at + INTERVAL" in q[n] and "received_at <= " in q[n]
    assert "'seen_before'" in q["status_devices"] and "'serial'" in q["status_devices"]


def test_the_new_checks_sit_on_the_station_and_warn():
    assert set(HEALTH_CHECKS) <= set(board_v3._STATION_CHECKS)
    st, sa = _with(devices={"rx888": _dev(lost=2 * M)})
    assert verdict(st, sa, evaluate([st], {"A": sa}, NOW, {})) == "warn"
    assert "no_data" in alarms._HOURLY_CHECKS
    assert sources.GPS_TIERS == ("T4", "T5", "T6")
