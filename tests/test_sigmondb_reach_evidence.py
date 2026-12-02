"""sigmondb reach evidence: heard and provably missed far ends per station and hour
(sigmondb/reach_evidence.py), and iono_cells.miss_pairs' range and receiver keywords."""
import math
import random
import re

import pytest

np = pytest.importorskip("numpy")

from sigmondb import iono_cells as ic  # noqa: E402
from sigmondb import reach  # noqa: E402
from sigmondb import reach_evidence as rev  # noqa: E402

HOUR = 1_796_000_400          # 2026-11-30 05:00 UTC, a whole hour
A_GRID = "EM38ww"


def _station(name="TEST-A", grid6=A_GRID, wspr_rx="W0AAA", psk_rx="W0AAA",
             hfdl=("W0AAA/H",)):
    lat, lon = reach.grid6_centre(grid6)
    return reach.Station(name, grid6, lat, lon, wspr_rx, psk_rx, tuple(hfdl))


def _dest(lat0, lon0, brg_deg, d_km):
    """The point d_km from (lat0, lon0) along the initial bearing brg_deg."""
    p0, l0, b = math.radians(lat0), math.radians(lon0), math.radians(brg_deg)
    a = d_km / ic.R_E
    p1 = math.asin(math.sin(p0) * math.cos(a) + math.cos(p0) * math.sin(a) * math.cos(b))
    l1 = l0 + math.atan2(math.sin(b) * math.sin(a) * math.cos(p0),
                         math.cos(a) - math.sin(p0) * math.sin(p1))
    return math.degrees(p1), (math.degrees(l1) + 180.0) % 360.0 - 180.0


class FakeSrc:
    """SourceCh's stream/run, answering by the query's /* tag */ comment."""

    def __init__(self, blocks=None, keys=None):
        self.blocks = blocks or {}
        self.keys = keys or {}
        self.sql = []

    def stream(self, sql):
        self.sql.append(sql)
        tag = re.search(r"/\* ([a-z_:]+) \*/", sql).group(1)
        a = self.blocks.get(tag)
        return [] if a is None else [a.tobytes()]

    def run(self, sql):
        self.sql.append(sql)
        names = re.findall(r"cityHash64\(upper\('([^']*)'\)\)", sql)
        return "\t".join(str(self.keys.get(n, 0)) for n in names) + "\n"


class Lines(list):
    def __call__(self, line):
        self.append(line)


# --- iono_cells.miss_pairs' keywords ---------------------------------------------------------

def _random_hour(seed=7):
    rng = random.Random(seed)
    txs = [(rng.uniform(30, 55), rng.uniform(-100, -70), k) for k in range(12)]
    rxs = [(rng.uniform(30, 55), rng.uniform(-100, -70), 100 + k) for k in range(14)]
    heard, wd, noise = [], [], []
    for band, khz in ((7, 7040), (14, 14097)):
        for t in txs:
            for r in rxs:
                if rng.random() < 0.3:
                    heard.append((t[0], t[1], r[0], r[1], khz, band, rng.getrandbits(30),
                                  t[2], r[2], 1000 + t[2], 2000 + r[2]))
                elif rng.random() < 0.05:
                    wd.append((band, rng.getrandbits(30), t[2], r[2]))
        for r in rxs[:5]:
            noise.append((band, rng.getrandbits(30), r[2]))
    return (np.array(heard, dtype=ic.MISS_HEARD_DTYPE), np.array(wd, dtype=ic.MISS_WD_DTYPE),
            np.array(noise, dtype=ic.MISS_NOISE_DTYPE))


def test_miss_pairs_defaults_unchanged():
    h, w, n = _random_hour()
    plain = ic.miss_pairs(h, w, n)
    spelled = ic.miss_pairs(h, w, n, min_km=ic.MIN_PATH_KM, max_km=ic.SINGLE_HOP_MAX_KM,
                            rx_keys=None)
    assert len(plain) > 50 and plain.tobytes() == spelled.tobytes()


def test_miss_pairs_rx_keys_keeps_only_those_receivers():
    h, w, n = _random_hour()
    keep = {100, 103}
    rx_lat = {int(r["rxk"]): float(r["rx_lat"]) for r in h}
    want_lat = {rx_lat[k] for k in keep if k in rx_lat}
    full = ic.miss_pairs(h, w, n)
    some = ic.miss_pairs(h, w, n, rx_keys=keep)
    assert len(some) > 0 and {float(r["rx_lat"]) for r in some} <= want_lat
    # the same rows as the full run's for those receivers: the others still put a
    # transmitter on the air
    subset = full[np.isin(full["rx_lat"], np.array(sorted(want_lat), dtype="<f4"))]
    assert sorted(map(tuple, subset.tolist())) == sorted(map(tuple, some.tolist()))
    assert len(ic.miss_pairs(h, w, n, rx_keys=set())) == 0


def test_miss_pairs_wider_range_keeps_long_paths():
    tx = (0.0, 0.0)
    near1, near2 = _dest(0, 0, 90, 2000), _dest(0, 0, 80, 2100)
    far = _dest(0, 0, 0, 9000)
    heard = np.array([
        (tx[0], tx[1], near1[0], near1[1], 14097, 14, 0b1, 1, 101, 11, 21),
        (tx[0], tx[1], near2[0], near2[1], 14097, 14, 0b1, 1, 102, 11, 22),
        (50.0, 50.0, far[0], far[1], 14097, 14, 0b1, 2, 100, 12, 20),   # rx 100 listens
    ], dtype=ic.MISS_HEARD_DTYPE)
    wd = np.zeros(0, dtype=ic.MISS_WD_DTYPE)
    noise = np.array([(14, 0b1, 100)], dtype=ic.MISS_NOISE_DTYPE)
    assert ic.gc_dist_km(tx, far) == pytest.approx(9000, abs=1)

    def to_far(rows):
        return [r for r in rows if abs(float(r["rx_lat"]) - far[0]) < 1e-3
                and abs(float(r["tx_lat"])) < 1e-3]
    assert to_far(ic.miss_pairs(heard, wd, noise)) == []
    got = to_far(ic.miss_pairs(heard, wd, noise, min_km=0, max_km=12000))
    assert [(int(r["n_hit"]), int(r["n_noise"]), int(r["n_spot"])) for r in got] == [(0, 1, 1)]


# --- WSPR -----------------------------------------------------------------------------------

def _miss_rows(*rows):
    return np.array(list(rows), dtype=ic.MISS_DTYPE)


def test_wspr_missed_needs_proof():
    st = _station()
    t = _dest(st.lat, st.lon, 45, 2000)
    r = (st.lat, st.lon)

    def row(n_hit, n_noise, n_spot):
        return (t[0], t[1], r[0], r[1], 14097, n_hit, n_noise, n_spot, 1, 2)
    assert rev.wspr_missed(_miss_rows(row(0, 0, 2)), st) == []
    assert rev.wspr_missed(_miss_rows(row(1, 1, 3)), st) == []        # heard: never missed
    got = rev.wspr_missed(_miss_rows(row(0, 0, 3), row(0, 1, 0)), st)
    assert len(got) == 2 and all(not p.heard and p.snr is None for p in got)
    assert got[0] == rev.Path("TEST-A", "wspr", 14.097, pytest.approx(t[0], abs=1e-4),
                              pytest.approx(t[1], abs=1e-4), False, None)


def test_wspr_paths_heard_and_missed_through_the_queries():
    st = _station()
    tx_t = _dest(st.lat, st.lon, 45, 5000)            # missed: 4 spot-proven slots, 2 hops
    tx_u = _dest(st.lat, st.lon, 100, 2500)           # on the air 2 slots only: no proof
    tx_v = _dest(st.lat, st.lon, 200, 1500)           # the station's own decode, for listening
    o1, o2 = _dest(st.lat, st.lon, 300, 1800), _dest(st.lat, st.lon, 310, 1900)
    o3 = _dest(st.lat, st.lon, 0, 1000)
    me = (st.lat, st.lon)
    heard = np.array([
        (tx_t[0], tx_t[1], o1[0], o1[1], 14097, 14, 0b1111, 7, 201, 1, 2),
        (tx_t[0], tx_t[1], o2[0], o2[1], 14097, 14, 0b1111, 7, 202, 1, 3),
        (tx_u[0], tx_u[1], o1[0], o1[1], 14097, 14, 0b11, 9, 201, 4, 2),
        (tx_u[0], tx_u[1], o2[0], o2[1], 14097, 14, 0b11, 9, 202, 4, 3),
        (tx_v[0], tx_v[1], me[0], me[1], 14097, 14, 0b1111, 8, 111, 5, 6),
        # another receiver that listened and missed T too: its miss is not the station's
        (tx_v[0], tx_v[1], o3[0], o3[1], 14097, 14, 0b1111, 8, 203, 5, 7),
    ], dtype=ic.MISS_HEARD_DTYPE)
    wspr_heard = np.array([(1, 14, tx_v[0], tx_v[1], 14097, -12.0, 8)],
                          dtype=rev.WSPR_HEARD_DTYPE)
    src = FakeSrc({"reach:wspr_heard": wspr_heard, "iono_cells:miss_heard": heard},
                  keys={"W0AAA": 111})
    paths = rev.wspr_paths(src, HOUR, [st], out=Lines())
    hrd = [p for p in paths if p.heard]
    mis = [p for p in paths if not p.heard]
    assert [(p.station, p.source, p.f_mhz, p.snr) for p in hrd] == [("TEST-A", "wspr", 14.097,
                                                                     -12.0)]
    assert len(mis) == 1 and mis[0].lat == pytest.approx(tx_t[0], abs=1e-4)
    tags = [re.search(r"/\* ([a-z_:]+) \*/", s).group(1) for s in src.sql if "/*" in s]
    assert tags.count("iono_cells:miss_heard") == 1     # one read of each table per hour


def test_wspr_heard_sql_shape():
    sql = rev.wspr_heard_sql(HOUR, HOUR + 3600, ["W0AAA", "K9B'Q"])
    assert "FROM wspr.rx WHERE time >= toDateTime(%d) AND time < toDateTime(%d)" % (
        HOUR, HOUR + 3600) in sql
    assert "FROM wsprdaemon.spots WHERE time >= toDateTime(%d)" % HOUR in sql
    assert "upper(rx_sign) IN ('W0AAA', 'K9B\\'Q')" in sql
    assert "GROUP BY st, upper(toString(tx_sign)), b" in sql and sql.endswith("FORMAT RowBinary")
    assert "max(snr)" in sql
    # no far-end callsign or locator leaves the query: every column read back is a number
    assert all(np.dtype(t).kind in "uif" for _, t in rev.WSPR_HEARD_DTYPE)


# --- FT8/FT4 --------------------------------------------------------------------------------

FT8, FT4 = 1, 2           # rev.PSK_MODES, 1-based


def _psk_listen(lmask, lo_hz, hi_hz, b=14, m=FT8, st=1):
    return (2, st, b, m, 0.0, 0.0, 0, lo_hz, hi_hz, 0, 0, lmask, 0.0, 0)


def _psk_cand(far, hmask, onair, hz=14_075_500, b=14, m=FT8, st=1, fid=0):
    return (0, st, b, m, far[0], far[1], hz, 0, 0, hmask, onair, 0, 0.0, fid)


def test_psk_missed_needs_two_other_receivers_and_listening():
    st = _station()
    far = [_dest(st.lat, st.lon, 30 * k, 1500 + 100 * k) for k in range(5)]
    rows = np.array([
        _psk_listen(0b0111, 14_074_300, 14_076_900),
        _psk_cand(far[0], 0, 0b0111),        # 3 buckets on the air and listened: missed
        _psk_cand(far[1], 0, 0b1110),        # listened in 2 of them only
        _psk_cand(far[2], 0, 0b0011),        # two other receivers in 2 buckets only
        _psk_cand(far[3], 0b1000, 0b0111),   # decoded once in the hour: never missed
        (1, 1, 14, FT8, far[4][0], far[4][1], 14_074_000, 0, 0, 0, 0, 0, -7.0, 0),   # heard
    ], dtype=rev.PSK_DTYPE)
    src = FakeSrc({"reach:psk": rows})
    paths = rev.psk_paths(src, HOUR, [st], out=Lines())
    mis = [p for p in paths if not p.heard]
    assert len(mis) == 1 and mis[0].lat == pytest.approx(far[0][0], abs=1e-4)
    assert mis[0].f_mhz == pytest.approx(14.0755)
    assert [(p.heard, p.snr, p.f_mhz) for p in paths if p.heard] == [(True, -7.0, 14.074)]
    sql = src.sql[0]
    assert "FROM pskreporter.rx WHERE time >= toDateTime(%d) AND time < toDateTime(%d)" % (
        HOUR, HOUR + 3600) in sql
    assert "mode IN ('FT8', 'FT4')" in sql and "upper(rx_sign) IN ('W0AAA')" in sql
    assert "uniqExact(upper(rx_sign)) >= %d" % ic.MISS_TX_MIN_RX in sql
    assert "intDiv(toUInt32(time) - %d, %d)" % (HOUR, ic.SLOT_S) in sql
    assert sql.count("FROM pskreporter.rx") >= 3 and sql.endswith("FORMAT RowBinary")
    assert sql.count("/* reach:psk */") == 1


def test_psk_ft4_transmitter_where_the_station_decoded_only_ft8_is_no_miss():
    st = _station()
    far = _dest(st.lat, st.lon, 60, 2500)
    rows = np.array([
        _psk_listen(0b1111, 14_074_200, 14_076_800, m=FT8),
        _psk_cand(far, 0, 0b1111, hz=14_081_000, m=FT4),       # FT4: the station never listened
        _psk_cand(far, 0, 0b1111, hz=14_075_000, m=FT4),       # same, inside the FT8 span
    ], dtype=rev.PSK_DTYPE)
    assert rev.psk_paths(FakeSrc({"reach:psk": rows}), HOUR, [st], out=Lines()) == []
    # the query keeps the modes apart in every part of the rule
    sql = rev.psk_sql(HOUR, HOUR + 3600, ["W0AAA"])
    assert "toUInt8(indexOf(['FT8', 'FT4'], toString(mode))) AS m" in sql
    assert "GROUP BY st, b, m" in sql and "GROUP BY tx, b, m" in sql
    assert "GROUP BY st, tx, b, m" in sql and "GROUP BY st, upper(toString(tx_sign)), bb, mm" in sql
    assert "ON o.b = l.b AND o.m = l.m" in sql and "h.b = l.b AND h.m = l.m" in sql


def test_psk_transmitter_outside_the_decoded_span_is_no_miss():
    st = _station()
    far = [_dest(st.lat, st.lon, 100 + 20 * k, 3000) for k in range(4)]
    lo, hi = 14_074_200, 14_076_800
    rows = np.array([
        _psk_listen(0b1111, lo, hi),
        _psk_cand(far[0], 0, 0b1111, hz=hi + 10_000),                 # 10 kHz above: no miss
        _psk_cand(far[1], 0, 0b1111, hz=lo - 10_000),                 # 10 kHz below: no miss
        _psk_cand(far[2], 0, 0b1111, hz=hi + rev.PSK_SPAN_MARGIN_HZ), # on the margin: missed
        _psk_cand(far[3], 0, 0b1111, hz=(lo + hi) // 2),              # inside: missed
    ], dtype=rev.PSK_DTYPE)
    mis = rev.psk_paths(FakeSrc({"reach:psk": rows}), HOUR, [st], out=Lines())
    assert sorted(round(p.lat, 3) for p in mis) == sorted(round(f[0], 3) for f in far[2:])
    assert all(not p.heard and p.snr is None for p in mis)
    sql = rev.psk_sql(HOUR, HOUR + 3600, ["W0AAA"])
    assert "min(frequency)" in sql and "max(frequency)" in sql
    assert "o.hz + %d >= l.lo AND o.hz <= l.hi + %d" % (
        rev.PSK_SPAN_MARGIN_HZ, rev.PSK_SPAN_MARGIN_HZ) in sql
    assert rev.psk_listened(lo - 1500, lo, hi) and not rev.psk_listened(lo - 1501, lo, hi)


def test_psk_listening_rows_make_no_paths_and_join_per_station():
    a, b = _station("TEST-A", psk_rx="W0AAA"), _station("TEST-B", psk_rx="W0BBB")
    far = _dest(a.lat, a.lon, 200, 4000)
    rows = np.array([
        _psk_listen(0b1111, 7_074_000, 7_076_000, b=7, st=2),    # only B listened on 40 m
        _psk_cand(far, 0, 0b1111, hz=7_075_000, b=7, st=1),       # A: no listening row
        _psk_cand(far, 0, 0b1111, hz=7_075_000, b=7, st=2),
    ], dtype=rev.PSK_DTYPE)
    paths = rev.psk_paths(FakeSrc({"reach:psk": rows}), HOUR, [a, b], out=Lines())
    assert [(p.station, p.heard) for p in paths] == [("TEST-B", False)]


# --- HFDL -----------------------------------------------------------------------------------

def _gs_pos(*rows):
    return {g: (la, lo) for g, la, lo in rows}


def test_hfdl_aircraft_under_800_km_stays_out():
    st = _station()
    a7, a9 = _dest(st.lat, st.lon, 90, 700), _dest(st.lat, st.lon, 90, 900)
    frames = np.array([
        (1, 1, 108, 0, 8927, 3, a7[0], a7[1], 9.5),
        (1, 1, 108, 0, 8927, 2, a9[0], a9[1], 12.5),
    ], dtype=rev.HFDL_FRAME_DTYPE)
    src = FakeSrc({"reach:hfdl_frame": frames})
    paths = rev.hfdl_paths(src, HOUR, [st], out=Lines(), gs_pos={})
    assert [(p.heard, p.snr) for p in paths] == [(True, 12.5)]
    assert paths[0].lat == pytest.approx(a9[0], abs=1e-4)


def test_hfdl_missed_needs_1800_s_of_listening():
    st = _station()
    gs = _dest(st.lat, st.lon, 60, 3000)
    pos = _gs_pos((5, gs[0], gs[1]), (6, gs[0] + 1, gs[1]))
    frames = np.array([
        (0, 0, 108, 5, 8927, 2, 0, 0, 0),        # gs 5 on 8927 kHz: two other reporters
        (0, 0, 108, 6, 8936, 1, 0, 0, 0),        # gs 6 on 8936 kHz: one other only
        (0, 2, 108, 6, 8936, 1, 0, 0, 0),        # ... and one roster station's other reporter
        (0, 0, 108, 5, 8960, 1, 0, 0, 0),        # gs 5 on 8960 kHz: one other reporter only
    ], dtype=rev.HFDL_FRAME_DTYPE)
    roster = [st, _station("TEST-B", "EN16ov", "", "", ("K0BBB",))]

    def run(covered):
        listen = np.array([(1, 8, covered)], dtype=rev.HFDL_LISTEN_DTYPE)
        src = FakeSrc({"reach:hfdl_frame": frames, "reach:hfdl_listen": listen})
        return [p for p in rev.hfdl_paths(src, HOUR, roster, out=Lines(), gs_pos=pos)
                if p.station == "TEST-A"]
    assert run(1799.0) == []
    got = run(1800.0)
    assert len(got) == 2 and all(not p.heard for p in got)   # gs 5 and gs 6 (1 + roster's 1)
    # 8960 kHz: one other reporter proves too little, so no miss there
    assert sorted(p.f_mhz for p in got) == [8.927, 8.936]
    # heard on that frequency by the station: never missed; heard elsewhere: still missed there
    heard = np.concatenate([frames, np.array([(0, 1, 108, 5, 8927, 1, 0, 0, 0, )],
                                             dtype=rev.HFDL_FRAME_DTYPE)])
    heard["snr"][-1] = 11.0
    listen = np.array([(1, 8, 3600.0)], dtype=rev.HFDL_LISTEN_DTYPE)
    src = FakeSrc({"reach:hfdl_frame": heard, "reach:hfdl_listen": listen})
    got = [p for p in rev.hfdl_paths(src, HOUR, roster, out=Lines(), gs_pos=pos)
           if p.station == "TEST-A"]
    assert sorted((p.f_mhz, p.heard) for p in got) == [(8.927, True), (8.936, False)]
    assert 8.96 not in [p.f_mhz for p in got]


def test_hfdl_sql_shape():
    names = ["W0AAA/H", "K0BBB"]
    f = rev.hfdl_frame_sql(HOUR, HOUR + 3600, names)
    assert "FROM sigmondb.hfdl_frame FINAL WHERE time >= toDateTime(%d) AND time < " \
           "toDateTime(%d)" % (HOUR, HOUR + 3600) in f
    assert "direction IN ('squitter', 'ground_to_air')" in f
    assert "direction = 'air_to_ground'" in f and "reporter_id IN ('W0AAA/H', 'K0BBB')" in f
    assert "sig_level_db - noise_level_db" in f and "set_aside" in f
    assert f.endswith("FORMAT RowBinary") and "ac_icao" in f
    li = rev.hfdl_listen_sql(HOUR, HOUR + 3600, names)
    assert "FROM sigmondb.hfdl_listen FINAL WHERE time >= toDateTime(%d)" % HOUR in li
    assert "sum(covered_s)" in li and "reporter_id IN ('W0AAA/H', 'K0BBB')" in li
    g = rev.gs_positions_sql()
    assert "sigmondb_public.transmitters" in g and "'hfdl:'" in g


# --- binning --------------------------------------------------------------------------------

def test_bin_paths_counts_distinct_far_ends_and_scored():
    st = _station()
    p9 = _dest(st.lat, st.lon, 45, 900)
    p21, p22 = _dest(st.lat, st.lon, 44, 2100), _dest(st.lat, st.lon, 46, 2150)
    pm = _dest(st.lat, st.lon, 44.5, 2200)
    P = rev.Path
    paths = [
        P("TEST-A", "wspr", 14.097, *p9, True, -20.0),
        P("TEST-A", "wspr", 14.097, *p21, True, -5.0),
        P("TEST-A", "wspr", 14.0971, *p21, True, -9.0),    # the same far end again
        P("TEST-A", "wspr", 14.097, *p22, True, -15.0),
        P("TEST-A", "wspr", 14.097, *pm, False, None),     # missed
        P("TEST-A", "wspr", 14.097, *p22, False, None),    # missed, but heard: heard wins
        P("TEST-A", "wspr", 21.096, *p21, True, 3.0),      # 15 m under 2,300 km: not scored
        P("NOBODY", "wspr", 14.097, *p21, True, 0.0),      # not on the roster
        P("TEST-A", "wspr", 13.5, *p21, True, 0.0),        # no amateur band
    ]
    rows = rev.bin_paths(paths, [st])
    assert all(tuple(r) == rev.EVIDENCE_COLUMNS for r in rows)
    by = {(r["band"], r["dist_bin"]): r for r in rows}
    b45 = int(reach.azimuth_deg(st.lat, st.lon, *p21) // 10)
    assert {r["bearing_bin"] for r in rows} == {b45}
    near = by[(14, 3)]
    assert (near["heard"], near["heard_scored"], near["missed"]) == (1, 0, 0)
    mid = by[(14, 8)]
    assert (mid["heard"], mid["missed"], mid["heard_scored"], mid["missed_scored"]) == \
        (2, 1, 2, 1)
    assert mid["snr_best"] == -5.0 and mid["snr_med"] == -10.0
    es = by[(21, 8)]
    assert (es["heard"], es["heard_scored"]) == (1, 0)
    # the brief's case, across the sector on 20 m: the 900 km far end and the 2,100 km one,
    # heard 2, heard_scored 1 (a ring never straddles 1,000 km, so they sit in two rings)
    pair = rev.bin_paths([paths[0], paths[1]], [st])
    assert sum(r["heard"] for r in pair) == 2 and sum(r["heard_scored"] for r in pair) == 1
    assert len(rows) == 3


def test_bin_paths_missed_only_bin_has_no_snr():
    st = _station()
    p = _dest(st.lat, st.lon, 10, 3000)
    rows = rev.bin_paths([rev.Path("TEST-A", "hfdl", 8.927, *p, False, None)], [st])
    assert len(rows) == 1 and rows[0]["band"] == 108
    assert (rows[0]["heard"], rows[0]["missed"], rows[0]["missed_scored"]) == (0, 1, 1)
    assert rows[0]["snr_best"] is None and rows[0]["snr_med"] is None


# --- absent stations, empty hours -----------------------------------------------------------

def test_station_absent_from_a_source_is_skipped_with_one_line():
    a = _station()
    b = _station("TEST-B", "EN16ov", "", "", ())
    for fn, tag in ((rev.wspr_paths, "wspr"), (rev.psk_paths, "psk"), (rev.hfdl_paths, "hfdl")):
        lines = Lines()
        src = FakeSrc(keys={"W0AAA": 111})
        kw = {"gs_pos": {}} if tag == "hfdl" else {}
        assert fn(src, HOUR, [a, b], out=lines, **kw) == []
        assert len(lines) == 1 and "TEST-B" in lines[0] and tag in lines[0]
        assert not any("TEST-B" in s or "K0BBB" in s for s in src.sql)
        # nobody on the source: one line each, and no query at all
        lines, src = Lines(), FakeSrc()
        assert fn(src, HOUR, [b], out=lines, **kw) == [] and src.sql == []
        assert len(lines) == 1


def test_no_receptions_gives_no_rows_and_no_error():
    st = _station()
    src = FakeSrc(keys={"W0AAA": 111})
    lines = Lines()
    paths = (rev.wspr_paths(src, HOUR, [st], out=lines) +
             rev.psk_paths(src, HOUR, [st], out=lines) +
             rev.hfdl_paths(src, HOUR, [st], out=lines))
    assert paths == [] and rev.bin_paths(paths, [st]) == [] and lines == []


def test_hfdl_reads_ground_station_positions_when_not_given():
    st = _station()
    gs = _dest(st.lat, st.lon, 60, 3000)
    frames = np.array([(0, 1, 108, 5, 8927, 1, 0, 0, 7.0)], dtype=rev.HFDL_FRAME_DTYPE)
    pos = np.array([(5, gs[0], gs[1])], dtype=rev.GS_POS_DTYPE)
    src = FakeSrc({"reach:hfdl_frame": frames, "reach:gs_positions": pos})
    paths = rev.hfdl_paths(src, HOUR, [st], out=Lines())
    assert [(p.heard, p.snr, p.f_mhz) for p in paths] == [(True, 7.0, 8.927)]
    # a ground station without a position: no Path, one line
    lines = Lines()
    assert rev.hfdl_paths(FakeSrc({"reach:hfdl_frame": frames}), HOUR, [st], out=lines) == []
    assert len(lines) == 1 and "position" in lines[0]


# --- fix round 1: one far end per aircraft and station; case-folded station match ----------

def test_hfdl_aircraft_heard_by_two_of_a_station_s_reporters_is_one_far_end():
    a = _station(hfdl=("R1", "R2"))
    b = _station("TEST-B", "EN16ov", "", "", ("R3",))
    sql = rev.hfdl_frame_sql(HOUR, HOUR + 3600, ["R1", "R2", "R3"], [1, 1, 2])
    air = sql.split("UNION ALL")[1]
    # both of A's reporters fold into station 1, so the query returns one row per aircraft
    assert "transform(reporter_id, ['R1', 'R2', 'R3'], [1, 1, 2], 0)" in air
    assert "GROUP BY sta, b, ac_icao" in air and "rep" not in air.split("GROUP BY")[1]
    assert "argMin((assumeNotNull(lat), assumeNotNull(lon)), (time, " in air
    p = _dest(a.lat, a.lon, 90, 1500)
    frames = np.array([(1, 1, 108, 0, 8927, 5, p[0], p[1], 9.0)], dtype=rev.HFDL_FRAME_DTYPE)
    src = FakeSrc({"reach:hfdl_frame": frames})
    paths = rev.hfdl_paths(src, HOUR, [a, b], out=Lines(), gs_pos={})
    assert [(x.station, x.heard) for x in paths] == [("TEST-A", True)]
    assert "[1, 1, 2]" in src.sql[0]            # hfdl_paths maps reporters to stations
    assert len(rev.bin_paths(paths, [a, b])) == 1 and rev.bin_paths(paths, [a])[0]["heard"] == 1


def test_hfdl_air_frame_without_icao_gives_no_path():
    air = rev.hfdl_frame_sql(HOUR, HOUR + 3600, ["R1"]).split("UNION ALL")[1]
    assert "ac_icao != ''" in air and "if(ac_icao = ''" not in air


def test_station_match_is_case_folded():
    for sql in (rev.psk_sql(HOUR, HOUR + 3600, ["w0aaa"]),
                rev.wspr_heard_sql(HOUR, HOUR + 3600, ["w0aaa"])):
        assert "upper(rx_sign) IN ('W0AAA')" in sql
        assert "indexOf(['W0AAA'], upper(toString(rx_sign)))" in sql
        assert len(re.findall(r"(?<!upper\()rx_sign IN", sql)) == 0
        assert "w0aaa" not in sql
    # a lower-case roster name still finds its rows and its receiver key
    st = _station(wspr_rx="w0aaa", psk_rx="w0aaa")
    t = _dest(st.lat, st.lon, 45, 2000)
    rows = np.array([(1, 1, 14, FT8, t[0], t[1], 14_074_000, 0, 0, 0, 0, 0, -3.0, 0)],
                    dtype=rev.PSK_DTYPE)
    assert [p.station for p in rev.psk_paths(FakeSrc({"reach:psk": rows}), HOUR, [st],
                                             out=Lines())] == ["TEST-A"]
    src = FakeSrc({"reach:wspr_heard": np.array([(1, 14, t[0], t[1], 14097, -1.0, 5)],
                                                dtype=rev.WSPR_HEARD_DTYPE)})
    assert [p.station for p in rev.wspr_paths(src, HOUR, [st], out=Lines())] == ["TEST-A"]



# --- fix round 2: a far end is a transmitter, not a locator string --------------------------

def test_wspr_and_psk_group_by_transmitter_at_its_longest_locator():
    best = "max((length(tx_loc), upper(toString(tx_loc)), tx_lat, tx_lon))"
    far = "cityHash64(upper(toString(tx_sign)))"
    w = rev.wspr_heard_sql(HOUR, HOUR + 3600, ["W0AAA"])
    assert "tupleElement(%s, 3)" % best in w and "tupleElement(%s, 4)" % best in w
    assert far in w and "GROUP BY st, upper(toString(tx_sign)), b" in w
    assert "upper(tx_loc)" not in w.split("GROUP BY")[-1]
    p = rev.psk_sql(HOUR, HOUR + 3600, ["W0AAA"])
    assert "GROUP BY st, upper(toString(tx_sign)), bb, mm" in p
    assert "upper(tx_loc), bb" not in p and "any(tx_lat)" not in p and "any(la)" not in p
    assert "%s AS loc" % best in p and "tupleElement(max(loc), 3)" in p
    assert far + " AS far" in p and "cityHash64(o.tx)" in p
    assert all(np.dtype(t).kind in "uif" for _, t in rev.PSK_DTYPE)
    # the far id is iono_cells' transmitter key, so heard and missed name one transmitter alike
    assert "cityHash64(upper(tx_sign)) AS txk" in ic.miss_heard_sql(HOUR, HOUR + 3600)
    # the key orders 6 characters over 4, whatever the letters
    rows = [(len(loc), loc.upper(), la, lo) for loc, la, lo in
            (("EM38", 38.5, -93.0), ("em38ww", 38.9375, -92.125), ("EM39", 39.5, -93.0))]
    assert max(rows)[2:] == (38.9375, -92.125)


def test_one_transmitter_at_its_4_and_6_char_centres_is_one_far_end():
    st = _station()
    c4 = _dest(st.lat, st.lon, 45, 2120)                  # ring 8 (2000-2250 km)
    c6 = _dest(st.lat, st.lon, 45.2, 2260)                 # ring 9: another bin
    P = rev.Path
    rows = rev.bin_paths([P("TEST-A", "wspr", 14.097, *c4, True, -20.0, 77),
                          P("TEST-A", "wspr", 14.097, *c6, True, -8.0, 77)], [st])
    assert [(r["dist_bin"], r["heard"], r["snr_best"]) for r in rows] == [(8, 1, -8.0)]


def test_two_transmitters_at_one_locator_are_two_far_ends():
    st = _station()
    c6 = _dest(st.lat, st.lon, 45, 2100)
    P = rev.Path
    rows = rev.bin_paths([P("TEST-A", "wspr", 14.097, *c6, True, -20.0, 77),
                          P("TEST-A", "wspr", 14.097, *c6, True, -8.0, 78)], [st])
    assert [(r["heard"], r["heard_scored"], r["snr_med"]) for r in rows] == [(2, 2, -14.0)]


def test_a_transmitter_heard_is_never_missed_in_another_bin():
    st = _station()
    heard_at, missed_at = _dest(st.lat, st.lon, 45, 2100), _dest(st.lat, st.lon, 200, 3000)
    P = rev.Path
    rows = rev.bin_paths([P("TEST-A", "psk", 14.075, *heard_at, True, -5.0, 9),
                          P("TEST-A", "psk", 14.075, *missed_at, False, None, 9)], [st])
    assert [(r["bearing_bin"], r["heard"], r["missed"]) for r in rows] == [(4, 1, 0)]
    # the same with the miss first: the heard Path still wins, at its own position
    rows = rev.bin_paths([P("TEST-A", "psk", 14.075, *missed_at, False, None, 9),
                          P("TEST-A", "psk", 14.075, *heard_at, True, -5.0, 9)], [st])
    assert [(r["bearing_bin"], r["heard"], r["missed"], r["snr_best"]) for r in rows] == \
        [(4, 1, 0, -5.0)]
    # on another band it may still be missed
    rows = rev.bin_paths([P("TEST-A", "psk", 14.075, *heard_at, True, -5.0, 9),
                          P("TEST-A", "psk", 7.075, *missed_at, False, None, 9)], [st])
    assert sorted((r["band"], r["heard"], r["missed"]) for r in rows) == [(7, 0, 1), (14, 1, 0)]


def test_wspr_miss_of_a_transmitter_the_station_heard_is_dropped():
    st = _station()
    t = _dest(st.lat, st.lon, 45, 2000)
    o1, o2 = _dest(st.lat, st.lon, 300, 1800), _dest(st.lat, st.lon, 310, 1900)
    v = _dest(st.lat, st.lon, 200, 1500)
    me = (st.lat, st.lon)
    # miss_pairs sees tx 7 on the air, the station listening, and no decode of 7 by it (its
    # decode carried a locator the miss read drops) ...
    heard = np.array([
        (t[0], t[1], o1[0], o1[1], 14097, 14, 0b1111, 7, 201, 1, 2),
        (t[0], t[1], o2[0], o2[1], 14097, 14, 0b1111, 7, 202, 1, 3),
        (v[0], v[1], me[0], me[1], 14097, 14, 0b1111, 8, 111, 5, 6),
    ], dtype=ic.MISS_HEARD_DTYPE)
    lone = rev.wspr_paths(FakeSrc({"iono_cells:miss_heard": heard}, keys={"W0AAA": 111}),
                          HOUR, [st], out=Lines())
    assert [(p.heard, p.far) for p in lone] == [(False, 7)]
    # ... but the heard query has the station's decode of 7: no miss, one heard far end
    wh = np.array([(1, 14, t[0] + 0.3, t[1], 14097, -9.0, 7)], dtype=rev.WSPR_HEARD_DTYPE)
    got = rev.wspr_paths(FakeSrc({"reach:wspr_heard": wh, "iono_cells:miss_heard": heard},
                                 keys={"W0AAA": 111}), HOUR, [st], out=Lines())
    assert [(p.heard, p.far) for p in got] == [(True, 7)]
    assert rev.wspr_missed(ic.miss_pairs(heard, np.zeros(0, ic.MISS_WD_DTYPE),
                                         np.zeros(0, ic.MISS_NOISE_DTYPE), min_km=0,
                                         max_km=12000, rx_keys={111}, with_txk=True),
                           st, {(14, 7)}) == []


def test_miss_pairs_with_txk_adds_the_key_and_nothing_else():
    h, w, n = _random_hour()
    plain = ic.miss_pairs(h, w, n)
    keyed = ic.miss_pairs(h, w, n, with_txk=True)
    assert keyed.dtype.names == plain.dtype.names + ("txk",)
    assert plain.tobytes() == keyed[list(plain.dtype.names)].astype(plain.dtype).tobytes()
    pos = {int(r["txk"]): (float(r["tx_lat"]), float(r["tx_lon"])) for r in h}
    assert all(pos[int(r["txk"])] == (float(r["tx_lat"]), float(r["tx_lon"])) for r in keyed)
