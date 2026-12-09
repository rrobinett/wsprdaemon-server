"""sigmondb.path_physics: hourly path rows from T6 CODAR arrivals.  No ClickHouse needed."""
import math
import os
import sys
from datetime import datetime, timedelta

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sigmondb import attribution as at  # noqa: E402
from sigmondb import ddl  # noqa: E402
from sigmondb import path_physics as pp  # noqa: E402

GK = "4.4630 -25.73"
P_MS = 1000.0                      # a 1 s sweep period, as parse_key falls back to
P_NS = int(P_MS * 1e6)
H0 = datetime(2026, 12, 9, 3, 0, 0)
NOW = datetime(2026, 12, 9, 5, 0, 0)
TX = {"id": "hfrnet:TEST", "lat": 39.0, "lon": -74.0, "freq": 4.463e6, "rate": -25730.0,
      "period": 1.0}
RX = {"K3LR/D": (41.5, -80.4, "gpsdo")}


def _arrivals(delay_ms, n=12, step_s=240, drift_ns_per_s=0.0, rid="K3LR/D", doppler=0.2, s4=0.1):
    out = []
    for i in range(n):
        t = H0 + timedelta(seconds=30 + i * step_s)
        d = delay_ms * 1e6 + drift_ns_per_s * (i * step_s)
        out.append({"time": t, "reporter_id": rid, "group_key": GK, "centre_hz": 4.463e6,
                    "rate_hz_per_s": -25730.0, "delay_ns": int(round(d)), "level_db": -20.0,
                    "doppler_hz": doppler, "s4": s4, "sigma_phi_rad": 0.05, "u_epoch_ns": 120.0,
                    "origin": "t6_anchor", "live": True})
    return out


def _attr(status="named", offset_from="ground_wave", mode="1F", delay_ns=None, offset_ns=0,
          p_null=0.01, run_at=NOW - timedelta(minutes=30), tx_id="hfrnet:TEST"):
    return {"run_at": run_at, "run_id": "run-1", "group_key": GK, "period_ns": P_NS,
            "mode_policy": "default", "tx_id": tx_id, "alias_tx_ids": [], "status": status,
            "reporter_ids": ["K3LR/D"], "modes": [mode], "cluster_delays_ns": [delay_ns],
            "offset_ns": offset_ns, "offset_from": offset_from, "spread_ns": 20_000.0,
            "p_null": p_null}


def _sky_delay_ms(h_km=280.0, hops=1):
    d = at.gc_km((TX["lat"], TX["lon"]), RX["K3LR/D"][:2])
    return at.sky_km(d, h_km, hops) / at.C_KM_S * 1e3, d


# ------------------------------------------------------------------ geometry

def test_virtual_height_inverts_the_attribution_mirror():
    d = 700.0
    for h in (120.0, 250.0, 300.0, 420.0):
        for hops in (1, 2):
            p = at.sky_km(d, h, hops)
            assert pp.virtual_height_km(d, p, hops) == pytest.approx(h, abs=1e-6)


def test_virtual_height_refuses_a_path_shorter_than_the_ground():
    assert pp.virtual_height_km(700.0, 650.0, 1) is None


def test_equivalent_vertical_frequency_follows_the_secant_law():
    # one hop: P = 1000 km, D = 600 km -> cos(incidence) = 800/1000 (flat earth, Kaeppler)
    assert pp.equiv_vertical_freq_hz(5e6, 600.0, 1000.0, 1) == pytest.approx(4e6)
    # two hops halve both legs and give the same ratio
    assert pp.equiv_vertical_freq_hz(5e6, 1200.0, 2000.0, 2) == pytest.approx(4e6)


# ------------------------------------------------------------------ hourly clusters

def test_one_cluster_per_track_with_its_measurements():
    rows = _arrivals(30.0, drift_ns_per_s=50.0)
    cl = pp.hour_clusters(rows, P_MS)
    assert len(cl) == 1
    c = cl[0]
    assert c["n_arrivals"] == 12 and c["n_captures"] == 12
    assert c["delay_rate_ns_per_s"] == pytest.approx(50.0, rel=1e-6)
    assert c["doppler_hz"] == pytest.approx(0.2)
    assert c["s4"] == pytest.approx(0.1)
    assert c["u_epoch_max_ns"] == pytest.approx(120.0)
    mid = 30.0e6 + 50.0 * (5.5 * 240)
    assert c["delay_ns"] == pytest.approx(mid, abs=1)


def test_two_tracks_give_two_clusters():
    rows = _arrivals(30.0) + _arrivals(41.0)
    assert sorted(round(c["delay_ns"] / 1e6, 3) for c in pp.hour_clusters(rows, P_MS)) == [30.0, 41.0]


def test_a_track_across_the_period_wrap_stays_whole():
    rows = _arrivals(P_MS - 0.03, drift_ns_per_s=0.0)[:6] + _arrivals(0.01)[6:]
    cl = pp.hour_clusters(rows, P_MS)
    assert len(cl) == 1 and cl[0]["n_arrivals"] == 12


# ------------------------------------------------------------------ attribution match

def test_match_takes_the_one_radar_whose_member_sits_at_this_delay():
    a = _attr(delay_ns=30_000_000)
    m = pp.match_attribution("K3LR/D", GK, 30_100_000, [a], NOW)
    assert m["tx_id"] == "hfrnet:TEST" and m["mode"] == "1F" and m["status"] == "named"


def test_match_reports_two_radars_as_no_candidate():
    a = _attr(delay_ns=30_000_000)
    b = dict(_attr(delay_ns=30_050_000), tx_id="hfrnet:OTHER", run_id="run-1")
    m = pp.match_attribution("K3LR/D", GK, 30_000_000, [a, b], NOW)
    assert m["tx_id"] == "" and "two candidate" in m["reason"]


def test_match_ignores_stale_runs_and_other_policies():
    old = _attr(delay_ns=30_000_000, run_at=NOW - timedelta(hours=5))
    gw = dict(_attr(delay_ns=30_000_000), mode_policy="gw_only_900km")
    m = pp.match_attribution("K3LR/D", GK, 30_000_000, [old, gw], NOW)
    assert m["tx_id"] == "" and m["reason"] == "no attribution at this delay"


# ------------------------------------------------------------------ the absolute columns

def _row(attr):
    sky_ms, _ = _sky_delay_ms(280.0)
    rows = _arrivals(sky_ms + attr["offset_ns"] / 1e6)
    attr["cluster_delays_ns"] = [int(round((sky_ms + attr["offset_ns"] / 1e6) * 1e6))]
    out = pp.path_rows(rows, [TX], RX, [attr], [H0], NOW)
    assert len(out) == 1
    return out[0]


def test_a_named_radar_with_a_ground_wave_offset_yields_a_virtual_height():
    r = _row(_attr(offset_ns=7_000_000))
    assert r["absolute_reason"] == ""
    assert r["virtual_height_km"] == pytest.approx(280.0, abs=0.5)
    assert r["group_delay_ns"] == pytest.approx(_sky_delay_ms(280.0)[0] * 1e6, abs=2)
    assert r["virtual_height_sigma_km"] > 0
    assert 0 < r["equiv_vertical_freq_hz"] < 4.463e6


def test_a_skywave_model_offset_never_yields_a_virtual_height():
    r = _row(_attr(offset_from="skywave_model", offset_ns=7_000_000))
    for k in ("group_delay_ns", "group_path_km", "virtual_height_km", "equiv_vertical_freq_hz"):
        assert r[k] is None
    assert "skywave model" in r["absolute_reason"]
    assert r["tx_id"] == "hfrnet:TEST" and r["offset_from"] == "skywave_model"


def test_an_ambiguous_radar_never_yields_a_virtual_height():
    r = _row(_attr(status="ambiguous", offset_ns=7_000_000))
    assert r["virtual_height_km"] is None and "ambiguous" in r["absolute_reason"]


def test_a_failed_null_test_never_yields_a_virtual_height():
    r = _row(_attr(p_null=0.2, offset_ns=7_000_000))
    assert r["virtual_height_km"] is None and "null" in r["absolute_reason"]


def test_a_ground_wave_cluster_carries_no_virtual_height():
    r = _row(_attr(mode="G", offset_ns=7_000_000))
    assert r["virtual_height_km"] is None and "ground wave" in r["absolute_reason"]


def test_an_unmatched_cluster_still_carries_its_measurements():
    rows = _arrivals(12.0)
    out = pp.path_rows(rows, [TX], RX, [], [H0], NOW)
    assert len(out) == 1
    r = out[0]
    assert r["tx_id"] == "" and r["absolute_reason"] == "no attribution at this delay"
    assert r["delay_ns"] == 12_000_000 and r["n_arrivals"] == 12
    assert r["distance_km"] is None


def test_rows_fall_in_their_hour_and_cite_their_inputs():
    rows = _arrivals(12.0) + [dict(a, time=a["time"] + timedelta(hours=1)) for a in _arrivals(12.0)]
    out = pp.path_rows(rows, [TX], RX, [], [H0, H0 + timedelta(hours=1)], NOW)
    assert [r["time"] for r in out] == [H0, H0 + timedelta(hours=1)]
    for r in out:
        assert r["model_version"] == pp.MODEL_VERSION
        assert len(r["inputs_digest"]) == 64
        assert r["schema_version"] == pp.SCHEMA_VERSION
        assert r["time_origin"] == "t6_anchor"


def test_rows_outside_the_requested_hours_are_left_out():
    rows = _arrivals(12.0)
    assert pp.path_rows(rows, [TX], RX, [], [H0 + timedelta(hours=1)], NOW) == []


def test_every_row_key_is_a_path_column():
    rows = _arrivals(12.0)
    out = pp.path_rows(rows, [TX], RX, [_attr(delay_ns=12_000_000)], [H0], NOW)
    assert set(out[0]) == set(ddl.COLUMNS["path"])


def test_complete_hours_end_before_now():
    hs = pp.complete_hours(datetime(2026, 12, 9, 5, 7, 3), 3)
    assert hs == [datetime(2026, 12, 9, 2), datetime(2026, 12, 9, 3), datetime(2026, 12, 9, 4)]
