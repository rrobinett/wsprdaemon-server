"""One mode of a client can die while the client looks healthy.

FST4W ran at 7 % for a month (10-14..11-11, 2026) under a healthy WSPR total.
A mode is judged by its share of the client's rows against the other reporters'
share on the same day, so a quiet band, which lowers everyone, raises nothing."""
from datetime import timedelta

import pytest

from tests.test_fleetboard_checks import LAST3, NOW, _checks, _hours, _live, _run, _st
from fleetboard import sources
from fleetboard.checks import expected_sources
from fleetboard.sources import MODES, Activity, parse, queries, usual_share
from fleetboard.stations import Station, fold


def _healthy(parent, drop=()):
    _, sa = _live()
    _hours(sa, parent, last=NOW - timedelta(minutes=2), n=1000)
    return _st(drop=drop), sa


@pytest.mark.parametrize("mode,parent", [("ft4", "ft8"), ("fst4w", "wspr_spots")])
def test_a_mode_that_collapses_alarms_under_a_healthy_parent(mode, parent):
    st, sa = _healthy(parent)
    sa.modes[mode] = (70, 1000.0)
    fs = _run([(st, sa)])
    assert _checks(fs) == [("A", "activity_low", mode)]
    assert fs[0].numbers == {"last24h": 70, "peers24h": 1000}


@pytest.mark.parametrize("n,usual", [(300, 1000.0), (0, 99.0)])
def test_a_mode_near_its_peers_or_too_thin_to_judge_raises_nothing(n, usual):
    st, sa = _healthy("ft8")
    sa.modes["ft4"] = (n, usual)
    assert _run([(st, sa)]) == []


def test_one_cause_one_alarm_when_the_parent_falls_too():
    st, sa = _healthy("ft8")
    sa.modes["ft4"] = (0, 1000.0)
    sa.hourly["ft8"].update({h: 0 for h in LAST3})
    assert _checks(_run([(st, sa)])) == [("A", "activity_low", "ft8")]


def test_one_cause_one_alarm_when_the_parent_is_quiet():
    st, sa = _healthy("ft8")
    sa.modes["ft4"] = (0, 1000.0)
    sa.last_arrival["ft8"] = NOW - timedelta(hours=4)
    assert _checks(_run([(st, sa)])) == [("A", "client_quiet", "ft8")]


def test_a_dropped_mode_raises_nothing():
    st, sa = _healthy("ft8", drop=("ft4",))
    sa.modes["ft4"] = (0, 1000.0)
    assert _run([(st, sa)]) == []


def test_a_mode_is_not_a_source_of_its_own():
    st, sa = _healthy("ft8")
    sa.modes["ft4"] = (900, 1000.0)
    assert "ft4" not in expected_sources(st, sa)
    assert not set(MODES) & set(sources.SOURCES)


def _peers(*rows):
    return Activity(modes={("ft4", f"P{i}"): r for i, r in enumerate(rows)})


def test_the_yardstick_is_the_median_of_reporters_that_run_the_mode():
    # Seven at 10 %, one at 50 %, one that runs no FT4, one with few FT8 rows.
    act = _peers(*[(1000, 10000)] * 7, (5000, 10000), (0, 10000), (900, 1000))
    assert usual_share(act, "ft4") == pytest.approx(0.1)


def test_too_few_peers_give_no_yardstick():
    assert usual_share(_peers(*[(1000, 10000)] * 7), "ft4") is None


def test_queries_and_parse_carry_the_modes():
    q = queries(NOW)
    assert "countIf(mode = 'ft4'), countIf(mode = 'ft8')" in q["ft4_share"]
    assert "countIf(code = 3), countIf(1)" in q["fst4w_share"]
    assert "INTERVAL 24 HOUR" in q["ft4_share"]
    act = parse({"ft4_share": [("KFS/SE", 5, 70)]})
    assert act.modes == {("ft4", "KFS/SE"): (5, 70)}


def test_a_station_sums_every_id_its_parent_uses():
    st = Station(name="KFS/SE", grid6="", reporters={"ft8": ("KFS/SE", "KFS-SE")},
                 expect_add=(), expect_drop=())
    act = _peers(*[(1000, 10000)] * 8)
    act.modes[("ft4", "KFS/SE")] = (5, 3000)
    act.modes[("ft4", "KFS-SE")] = (2, 2000)
    n, usual = fold(act, [st])["KFS/SE"].modes["ft4"]
    assert n == 7 and usual == pytest.approx(500)
