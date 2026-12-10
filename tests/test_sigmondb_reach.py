"""sigmondb reach: bins, bands and the SigMonD roster (sigmondb/reach.py)."""
from sigmondb import reach


def test_bearing_near_360_falls_in_sector_35():
    assert reach.bin_of(0.0, 0.0, 10.0, -0.01)[0] == 35


def test_far_end_across_the_antimeridian():
    b, d = reach.bin_of(0.0, 179.0, 0.0, -179.0)   # ~222 km east
    assert b in (8, 9) and d == 0


def test_beyond_12000_km_drops_out():
    assert reach.bin_of(0.0, 0.0, 0.0, 120.0) is None


def test_distance_rings():
    assert len(reach.DIST_EDGES_KM) == 33 and reach.DIST_EDGES_KM[16] == 4000.0
    assert reach.DIST_EDGES_KM[17] == 4500.0 and reach.DIST_EDGES_KM[-1] == 12000.0


def test_bin_centre_round_trips():
    lat, lon = reach.bin_centre(40.0, -95.0, 4, 10)
    assert reach.bin_of(40.0, -95.0, lat, lon) == (4, 10)


def test_bands_by_source():
    assert reach.band_of("wspr", 14.0971) == 14
    assert reach.band_of("hfdl", 8.912) == 108
    assert reach.band_of("psk", 8.912) is None


def test_scorable_rule():
    assert not reach.scorable(14.0, 999.0, "wspr")
    assert reach.scorable(14.0, 1000.0, "wspr")
    assert not reach.scorable(21.1, 2299.0, "psk") and reach.scorable(21.1, 2300.0, "psk")
    assert not reach.scorable(50.3, 3000.0, "msk144")


def test_roster_positions_are_grid_centres():
    for s in reach.load_roster():
        assert (round(s.lat, 4), round(s.lon, 4)) == reach.grid6_centre(s.grid6)


def test_co_located_stations_stay_separate():
    r = {s.station: s for s in reach.load_roster()}
    assert r["AC0G-B1A"].grid6 == r["AC0G-B1B"].grid6 and r["AC0G-B1A"] != r["AC0G-B1B"]


def test_roster_has_wspr_and_psk_names():
    r = reach.load_roster()
    assert any(s.wspr_rx for s in r) and any(s.psk_rx for s in r)


def test_south_pole_stations_are_on_the_roster():
    # KC4AAA-1 and KC4AAA-2 joined the fleet in 12-2026 and were missing from the view.
    r = {s.station: s for s in reach.load_roster()}
    assert r["KC4AAA-1"].grid6 == "KA40ra" and r["KC4AAA-2"].grid6 == "KA40pa"
    assert r["KC4AAA-2"].wspr_rx == "KC4AAA-2" and r["KC4AAA-2"].psk_rx == "KC4AAA-2"
    assert r["KC4AAA-1"].hfdl_reporters == ("KC4AAA-1",)
    assert r["KC4AAA-2"].hfdl_reporters == ("KC4AAA-2",)
    for s in (r["KC4AAA-1"], r["KC4AAA-2"]):
        assert s.lat < -89
