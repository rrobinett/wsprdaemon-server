"""wsprnet_lag: proxied WSPR spots that reached wd30 but never reached wsprnet.

Dec 2026: wd30's root disk fell under the gateways' 25%-free rule, wd30 took no
data for 16 h, and every proxied site vanished from wsprnet while each station
still decoded and uploaded.  The board said nothing; an operator emailed.
"""
from __future__ import annotations

import json
import sys
import types as _types
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
for _mod in ('clickhouse_connect', 'clickhouse_driver'):
    if _mod not in sys.modules:
        _stub = _types.ModuleType(_mod)
        _stub.Client = object
        _stub.get_client = lambda **kw: None
        sys.modules[_mod] = _stub

from fleetboard import sources  # noqa: E402
from fleetboard.alarms import Alarm  # noqa: E402
from fleetboard.board_v3 import _levels  # noqa: E402
from fleetboard.checks import WSPRNET_MIN_PENDING, evaluate, verdict  # noqa: E402
from fleetboard.sources import Activity, WsprnetLag  # noqa: E402
from fleetboard.stations import Station, StationActivity, fold  # noqa: E402

NOW = datetime(2026, 12, 18, 13, 0, 0)


def _station(name, reporters=None):
    return Station(name=name, grid6="DN70ll",
                   reporters={"wspr_spots": tuple(reporters or (name,))})


def _healthy(lag=None):
    sa = StationActivity()
    sa.last_arrival["wspr_noise"] = NOW - timedelta(minutes=1)
    sa.usual_gap_s["wspr_noise"] = 120.0
    sa.days_active["wspr_noise"] = frozenset((NOW - timedelta(days=k)).date() for k in range(10))
    sa.wsprnet = lag
    return sa


def _lag(pending, hours_behind=15):
    return WsprnetLag(rx_last=NOW - timedelta(hours=hours_behind),
                      wd_last=NOW - timedelta(minutes=2), pending=pending)


def _run(lags):
    """lags: name -> WsprnetLag or None (a station wsprnet does not judge)."""
    stations = [_station(n) for n in lags]
    acts = {n: _healthy(l) for n, l in lags.items()}
    return stations, acts, evaluate(stations, acts, NOW, {})


def _checks(fs):
    return sorted((f.station, f.check, f.subject) for f in fs)


def test_one_lagging_station_gets_its_own_alarm():
    _, _, fs = _run({"N6GN4": _lag(500), "A": _lag(0), "B": _lag(0), "C": _lag(0)})
    assert _checks(fs) == [("N6GN4", "wsprnet_lag", "wspr_spots")]
    assert fs[0].numbers["pending"] == 500


def test_a_few_refused_spots_are_not_a_lag():
    _, _, fs = _run({"N6GN4": _lag(WSPRNET_MIN_PENDING - 1), "A": _lag(0)})
    assert fs == []


def test_most_stations_lagging_is_one_fleet_alarm_on_wd30():
    lags = {"N6GN4": _lag(500), "N6GN5": _lag(600), "WB7ABP": _lag(300), "OK": _lag(0)}
    _, _, fs = _run(lags)
    assert _checks(fs) == [("wd30", "wsprnet_lag", "")]
    n = fs[0].numbers
    assert n["n_lagging"] == 3 and n["n_judged"] == 4 and n["pending"] == 1400
    assert n["lagging"] == ["N6GN4", "N6GN5", "WB7ABP"]


def test_fleet_alarm_needs_enough_judged_stations():
    # Two stations both lagging is too few to blame the forwarder.
    _, _, fs = _run({"A": _lag(50), "B": _lag(50)})
    assert _checks(fs) == [("A", "wsprnet_lag", "wspr_spots"), ("B", "wsprnet_lag", "wspr_spots")]


def test_unjudged_stations_neither_alarm_nor_count():
    # A merged site posts under another name, so wspr.rx never shows its own.
    _, _, fs = _run({"KPH1": None, "A": _lag(50), "B": _lag(0), "C": _lag(0), "D": _lag(0)})
    assert _checks(fs) == [("A", "wsprnet_lag", "wspr_spots")]


def test_lag_makes_the_station_warn():
    stations, acts, fs = _run({"N6GN4": _lag(500), "A": _lag(0)})
    assert verdict(stations[0], acts["N6GN4"], fs) == "warn"


def test_off_air_station_is_not_judged_for_lag():
    stations = [_station("DARK"), _station("A")]
    dark = _healthy(_lag(500))
    dark.last_arrival["wspr_noise"] = NOW - timedelta(hours=3)
    acts = {"DARK": dark, "A": _healthy(_lag(0))}
    fs = evaluate(stations, acts, NOW, {})
    assert _checks(fs) == [("DARK", "off_air", "")]


def test_parse_and_fold_take_the_reporter_furthest_behind():
    rx, wd = NOW - timedelta(hours=5), NOW - timedelta(minutes=2)
    a = sources.parse({"wsprnet_lag": [("S-1", rx, wd, 7), ("S-2", rx, wd, 90),
                                       ("GONE", None, wd, 4)]})
    assert set(a.wsprnet) == {"S-1", "S-2"}
    acts = fold(a, [_station("S", ["S-1", "S-2"]), _station("T")])
    assert acts["S"].wsprnet.pending == 90 and acts["T"].wsprnet is None


def test_query_judges_proxied_spots_past_the_settle_time():
    q = sources.queries(NOW)["wsprnet_lag"]
    assert "proxy_upload = 1" in q and "wspr.rx" in q and "INNER JOIN" in q
    assert f"INTERVAL {sources.WSPRNET_SETTLE_S} SECOND" in q


def test_wd30_lag_is_a_fleet_level_alarm():
    t = NOW
    live = [Alarm("wd30", "wsprnet_lag", "", t, t, "open", 0, json.dumps({}), t)]
    fleet = _types.SimpleNamespace(receivers={}, stations={})
    assert _levels(fleet, live) == [("fleet", "wd30", None)]
