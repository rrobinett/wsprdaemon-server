"""sigmondb iono-cells: hourly foF2 floors per 5-degree cell from WSPRnet and PSK Reporter spots
(sigmondb/iono_cells.py).

The method is the Ionosphere page's own (tasks/iono-map/live/logic.js).  fixtures/
iono_cells_parity.json holds cases and logic.js's answers (made by fixtures/iono_cells_parity.js
under node); the port must agree to 1e-9.  When node and logic.js are at hand (IONO_LOGIC_JS, or
~/hamsci/tasks/iono-map/live/logic.js) a test also asks logic.js again, so a change on the page
side shows here.  The source queries, the day replace and the page's queries run in embedded
ClickHouse (chdb) when it is installed, against wspr.rx and pskreporter.rx made like wd30's
(SHOW CREATE TABLE, 2026-12-01); without chdb those tests skip."""
import json
import math
import os
import random
import re
import shutil
import struct
import subprocess
import sys
from datetime import datetime, timezone

import pytest

np = pytest.importorskip("numpy")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sigmondb import cli, iono_cells as ic, publish  # noqa: E402

FIX = os.path.join(ROOT, "tests", "fixtures")
PARITY_JSON = os.path.join(FIX, "iono_cells_parity.json")
PARITY_JS = os.path.join(FIX, "iono_cells_parity.js")
LOGIC_JS = os.environ.get("IONO_LOGIC_JS") or os.path.expanduser(
    "~/hamsci/tasks/iono-map/live/logic.js")
TOL = 1e-9

DAY = 1_796_083_200          # 2026-12-01 00:00Z
H = 3600
D = 86400
NOW = DAY + 5 * H + 25 * 60  # 05:25Z, the timer's minute
CALLS = ("K0TX", "W9RX", "DL1ABC", "G4XYZ")
LOCS = ("EM10", "EN52", "JO31", "IO91")


# --- the parity cases -------------------------------------------------------------------------

def _f32(x):
    return struct.unpack("f", struct.pack("f", x))[0]


def make_cases(seed=20261201, min_path_km=500.0):
    """The cases fixtures/iono_cells_parity.json was made from (rebuild: see _regenerate).
    `iono` sets logic.js's IONO constants for the run, whatever the page currently uses."""
    r = random.Random(seed)

    def pt():
        return [r.uniform(-89.9, 89.9), r.uniform(-180, 180)]

    floor = [[8.912, 1673, 300], [8.912, 3000, 300], [6.661, 4000, 300], [10.0, 0.0, 300],
             [14.097, 3500, 150], [14.097, 3500, 600], [21.0, 4000, 600], [3.5, 500, 250]]
    floor += [[r.uniform(1.8, 30), r.uniform(0, 8000), r.uniform(150, 600)] for _ in range(300)]
    dist = [[[0, 0], [0, 0]], [[0, 0], [0, 180]], [[90, 0], [-90, 0]], [[10, 179], [10, -179]]]
    dist += [[pt(), pt()] for _ in range(200)]
    point = [[[0, 0], [0, 90], 0.5], [[10, 179], [10, -179], 0.5], [[40, -100], [40, -100], 0.3]]
    point += [[pt(), pt(), r.random()] for _ in range(200)]
    cell = [[90, 0], [-90, 0], [89.999, 179.999], [-90, -180], [0, 180], [0, -180], [0, 540],
            [0, -540], [0, 360], [0, 0], [-0.0, -0.0], [92, 10], [-95, 10], [87.5, 177.5],
            [-87.5, -177.5], [5, 5], [-5, -5], [44.99999, -0.00001], [0, 179.99999],
            [0, -179.99999], [12.5, 725]]
    cell += [[r.uniform(-90, 90), r.uniform(-720, 720)] for _ in range(300)]
    cps = [[[0, 0], [0, 499 / ic.R_E * 180 / math.pi]], [[0, 0], [0, 3000 / ic.R_E * 180 / math.pi]],
           [[0, 0], [0, 5000 / ic.R_E * 180 / math.pi]], [[0, 0], [0, 9000 / ic.R_E * 180 / math.pi]]]
    cps += [[[0, 0], [0, k / ic.R_E * 180 / math.pi]] for k in (501, 999, 1001)]
    cps += [[pt(), pt()] for _ in range(200)]
    model_rows = []
    for k in range(400):
        j, i = r.randrange(36), r.randrange(72)
        h = r.choice([r.uniform(100, 700), 150.0, 600.0, 149.0, 601.0, None])
        model_rows.append({"cell_lat": -87.5 + 5 * j, "cell_lon": -177.5 + 5 * i, "hmf2": h})
    # one hour of paths around Europe and North America, many sharing cells
    rows, heights = [], {}
    for k in range(400):
        if r.random() < 0.5:
            a = [r.uniform(35, 60), r.uniform(-10, 30)]
        else:
            a = [r.uniform(25, 50), r.uniform(-120, -70)]
        b = pt() if r.random() < 0.3 else [a[0] + r.uniform(-25, 25), a[1] + r.uniform(-40, 40)]
        b[0] = max(-89.0, min(89.0, b[0]))
        rows.append({"kind": "gs_to_station", "tx_lat": _f32(a[0]), "tx_lon": _f32(a[1]),
                     "rx_lat": _f32(b[0]), "rx_lon": _f32(b[1]),
                     "freq_hz": r.randrange(1800, 30001) * 1000, "hour": DAY + 5 * H,
                     "n": r.randrange(1, 9), "tx_id": "", "rx_id": ""})
    for c in range(ic.N_CELLS):
        if r.random() < 0.7:
            heights[str(c)] = r.uniform(150, 600)
    return {"iono": {"MIN_PATH_KM": min_path_km, "MIN_AIR_PATH_KM": max(min_path_km, 800.0)},
            "floor": floor, "dist": dist, "point": point, "cell": cell, "cps": cps,
            "model": {"hour": DAY + 5 * H, "rows": model_rows},
            "hour": {"rows": rows, "heights": heights, "hour": DAY + 5 * H}}


def _ask_node(cases):
    p = subprocess.run(["node", PARITY_JS, LOGIC_JS], input=json.dumps(cases).encode(),
                       capture_output=True, check=True, timeout=120)
    return json.loads(p.stdout)


CUTS = (500.0, 1000.0)
CUT_KEYS = ("iono", "cps", "hour")      # only these depend on the cut


def cut_cases(min_path_km):
    """The cut-dependent cases at one MIN_PATH_KM (the 500 km set also carries the rest)."""
    c = make_cases(min_path_km=min_path_km)
    return c if min_path_km == CUTS[0] else {k: c[k] for k in CUT_KEYS}


def _regenerate():   # python -c "from tests.test_sigmondb_iono_cells import _regenerate as r; r()"
    runs = {}
    for m in CUTS:
        cases = cut_cases(m)
        runs["%g" % m] = {"cases": cases, "answers": _ask_node(cases)}
    with open(PARITY_JSON, "w") as f:
        json.dump({"logic_js": "tasks/iono-map/live/logic.js", "runs": runs}, f,
                  separators=(",", ":"))
        f.write("\n")


@pytest.fixture(scope="module")
def runs():
    with open(PARITY_JSON) as f:
        return json.load(f)["runs"]


@pytest.fixture(scope="module")
def parity(runs):
    """The 500 km run: every case kind."""
    return runs["500"]


def _close(a, b):
    return abs(a - b) <= TOL


def test_the_three_worked_floors():
    for (f, d, h), want, clamped in (((8.912, 1673, 300), 3.49, False),
                                     ((8.912, 3000, 300), 2.72, False),
                                     ((6.661, 4000, 300), 1.98, True)):
        got, c = ic.curved_floor(f, d, h)
        assert round(got, 2) == want and c is clamped


def test_fixture_cases_are_the_generator_s(runs):
    assert sorted(runs) == ["1000", "500"]
    for m in CUTS:
        assert runs["%g" % m]["cases"] == json.loads(json.dumps(cut_cases(m)))
        assert runs["%g" % m]["cases"]["iono"]["MIN_PATH_KM"] == m


def test_floor_parity_scalar_and_vector(parity):
    cases, ans = parity["cases"]["floor"], parity["answers"]["floor"]
    fv, cv = ic.curved_floor_v(*np.array(cases).T)
    for (f, d, h), (want, wc), a, b in zip(cases, ans, fv, cv):
        got, c = ic.curved_floor(f, d, h)
        assert _close(got, want) and c == wc
        assert _close(a, want) and bool(b) == wc
    assert sum(1 for _, c in ans if c) > 10 and sum(1 for _, c in ans if not c) > 10


def test_distance_and_point_parity(parity):
    for (a, b), want in zip(parity["cases"]["dist"], parity["answers"]["dist"]):
        assert _close(ic.gc_dist_km(a, b), want)
        assert _close(float(ic.gc_dist_km_v(a[0], a[1], b[0], b[1])), want)
    for (a, b, fr), (wla, wlo) in zip(parity["cases"]["point"], parity["answers"]["point"]):
        la, lo = ic.gc_point(a, b, fr)
        assert _close(la, wla) and _close(lo, wlo)
        la, lo = ic.gc_point_v(a[0], a[1], b[0], b[1], fr)
        assert _close(float(la), wla) and _close(float(lo), wlo)


def test_cell_parity_at_edges_poles_and_the_wrap(parity):
    cases, ans = parity["cases"]["cell"], parity["answers"]["cell"]
    vec = ic.cell_of_v(*np.array(cases).T)
    for (la, lo), want, v in zip(cases, ans, vec):
        assert ic.cell_of(la, lo) == want == int(v), (la, lo)
    # the poles fall into the edge rows; 180 E is 180 W
    assert ic.cell_of(90, 0) == 35 * 72 + 36 and ic.cell_of(-90, 0) == 36
    assert ic.cell_of(0, 180) == ic.cell_of(0, -180) == 18 * 72
    assert ic.cell_of(0, 179.99999) == 18 * 72 + 71
    assert ic.cell_centre(0) == (-87.5, -177.5) and ic.cell_centre(2591) == (87.5, 177.5)
    for c in (0, 71, 72, 1295, 2591):
        assert ic.cell_of(*ic.cell_centre(c)) == c


@pytest.mark.parametrize("cut", CUTS)
def test_control_point_parity_one_hop_and_two(runs, cut):
    run = runs["%g" % cut]
    for (a, b), want in zip(run["cases"]["cps"], run["answers"]["cps"]):
        got = ic.control_points(a, b, ic.gc_dist_km(a, b), min_path_km=cut)
        assert len(got) == len(want)
        for ((la, lo), hop), (wla, wlo, whop) in zip(got, want):
            assert _close(la, wla) and _close(lo, wlo) and _close(hop, whop)
    # 499, 3000, 5000, 9000 km, then 501, 999, 1001
    assert [len(w) for w in run["answers"]["cps"][:7]] == (
        [0, 1, 2, 0, 1, 1, 1] if cut == 500.0 else [0, 1, 2, 0, 0, 0, 1])
    if cut == ic.MIN_PATH_KM:      # the job's own default cut
        for (a, b), want in zip(run["cases"]["cps"], run["answers"]["cps"]):
            assert len(ic.control_points(a, b, ic.gc_dist_km(a, b))) == len(want)


def test_model_height_parity_with_fallback(parity):
    m = parity["cases"]["model"]
    grid = np.full(ic.N_CELLS, np.nan)
    for r in m["rows"]:      # as mergeModel: a null leaves the cell; Float32Arrays
        if r["hmf2"] is not None:
            grid[ic.cell_of(r["cell_lat"], r["cell_lon"])] = _f32(r["hmf2"])
    got = ic.heights_v(grid)
    assert len(parity["answers"]["model"]) == ic.N_CELLS
    for g, w in zip(got, parity["answers"]["model"]):
        assert _close(float(g), w)
    assert ic.height_ok(149.0) == ic.height_ok(601.0) == ic.height_ok(None) == 300.0
    assert ic.height_ok(150.0) == 150.0 and ic.height_ok(600.0) == 600.0
    assert ic.height_ok(float("nan")) == 300.0


def _paths_array(rows):
    a = np.zeros(len(rows), dtype=ic.PATH_DTYPE)
    for k, r in enumerate(rows):
        a[k] = (r["tx_lat"], r["tx_lon"], r["rx_lat"], r["rx_lon"], r["freq_hz"] // 1000, r["n"],
                k + 1, 10 ** 6 + k)
    return a


def _heights(hmap):
    h = np.full(ic.N_CELLS, ic.H_ASSUMED_KM)
    for c, v in hmap.items():
        h[int(c)] = v
    return h


@pytest.mark.parametrize("cut", CUTS)
@pytest.mark.parametrize("chunk", [1000, 37, 1])
def test_an_hour_s_cells_match_cells_for_hour(runs, chunk, cut):
    run = runs["%g" % cut]
    hc = run["cases"]["hour"]
    arr = _paths_array(hc["rows"])
    # the page's HFDL method holds nothing back as sporadic E: compare with that off
    acc = ic.cells_for_hour((arr[k:k + chunk] for k in range(0, len(arr), chunk)),
                            _heights(hc["heights"]), es_min_mhz=math.inf, min_path_km=cut)
    fl = acc.floors()
    want = run["answers"]["hour"]
    assert acc.counts["short"] == want["dropped"]["short"]
    assert acc.counts["long"] == want["dropped"]["long"]
    assert acc.counts["paths"] == len(hc["rows"])
    rows = acc.rows(hc["hour"], "wspr", NOW)
    assert len(rows) == len(want["cells"]) > 50
    for row, (cell, floor, f, paths, heard, clamped, lat, lon) in zip(rows, want["cells"]):
        assert ic.cell_of(row["cell_lat"], row["cell_lon"]) == cell
        assert _close(fl[cell][3], floor) and _close(fl[cell][5], f)    # floor_max: its f
        assert row["floor_max_mhz"] == round(floor, 4)
        assert (row["paths"], row["spots"], row["clamped"]) == (paths, heard, clamped)
        assert row["lat"] == round(lat, 1)
        assert row["lon"] == (-180.0 if round(lon, 1) >= 180 else round(lon, 1))
    assert any(r["paths"] > 3 for r in rows) and any(r["clamped"] for r in rows)


@pytest.mark.parametrize("cut", CUTS)
def test_parity_live_against_logic_js(runs, cut):
    """logic.js as it stands now, with the case's own IONO constants set over the page's."""
    if not shutil.which("node") or not os.path.exists(LOGIC_JS):
        pytest.skip("node or logic.js not at hand")
    run = runs["%g" % cut]
    assert _ask_node(run["cases"]) == run["answers"]


# --- cuts, hops and cells -------------------------------------------------------------------

def _along_equator(d_km):
    return (0.0, 0.0), (0.0, d_km / ic.R_E * 180 / math.pi)


def _one(d_km, f_khz=14097, n=1, at=(0.0, 0.0), tx=1, rx=2):
    a, b = _along_equator(d_km)
    return (at[0] + a[0], at[1] + a[1], at[0] + b[0], at[1] + b[1], f_khz, n, tx, rx)


def _arr(*paths):
    return np.array(list(paths), dtype=ic.PATH_DTYPE)


def test_the_1000_and_8000_km_cuts_and_the_hop_switch_at_3500():
    assert ic.MIN_PATH_KM == 1000.0
    pts, counts = ic.path_points(_arr(_one(501.0), _one(999.0), _one(1001.0), _one(3499.0),
                                      _one(3501.0), _one(7999.0), _one(8001.0)),
                                 np.full(ic.N_CELLS, 300.0))
    assert counts == {"paths": 7, "short": 2, "long": 1, "es": 0}
    # 1001 and 3499 km: one point each, hop = length; 3501 and 7999: two each, hop 4000
    hops = sorted(pts["hop"].tolist())
    assert len(hops) == 6
    assert hops[0] == pytest.approx(1001.0, abs=0.05)
    assert hops[1] == pytest.approx(3499.0, abs=0.05)
    assert hops[2:] == [4000.0] * 4
    # the page's own cut, 500 km, keeps 501 and 999
    _, counts = ic.path_points(_arr(_one(499.0), _one(501.0), _one(999.0)),
                               np.full(ic.N_CELLS, 300.0), min_path_km=500.0)
    assert counts["short"] == 1


def test_20m_at_night_under_1000_km_no_longer_makes_a_floor():
    # the 2026-12-01 Kansas case: two independent 20 m paths of 615 and 656 km
    paths = _arr(_one(656.0, f_khz=14076, tx=1, rx=2, at=(37.0, -99.0)),
                 _one(615.0, f_khz=14075, tx=3, rx=4, at=(37.0, -99.0)))
    acc = ic.cells_for_hour([paths], np.full(ic.N_CELLS, 300.0))
    assert acc.counts == {"paths": 2, "short": 2, "long": 0, "es": 0}
    assert acc.rows(DAY, "psk", NOW) == []


def test_a_two_hop_path_with_both_points_in_one_cell_counts_once_there():
    # 3,990 km along the equator: points 2,000 km in from each end lie 10 km apart, one cell
    pts, _ = ic.path_points(_arr(_one(3990.0, at=(1.0, 0.0), n=4)), np.full(ic.N_CELLS, 300.0))
    assert len(pts["cell"]) == 2 and pts["cell"][0] == pts["cell"][1]
    assert pts["first"].tolist() == [True, False]
    acc = ic.HourCells()
    acc.add(pts)
    rows = acc.rows(DAY, "psk", NOW)
    assert len(rows) == 1 and rows[0]["paths"] == 1 and rows[0]["spots"] == 4
    assert rows[0]["clamped"] == 2      # each point counts
    # a 7,000 km path's points lie in different cells: one path in each
    pts, _ = ic.path_points(_arr(_one(7000.0, n=3)), np.full(ic.N_CELLS, 300.0))
    acc = ic.HourCells()
    acc.add(pts)
    rows = acc.rows(DAY, "psk", NOW)
    assert [(r["paths"], r["spots"], r["hop_km"]) for r in rows] == [(1, 3, 4000.0)] * 2


def _floor(f_khz, d=1200.0, h=300.0):
    return round(ic.curved_floor(f_khz / 1000, d, h)[0], 4)


def test_one_transmitter_heard_by_many_does_not_make_a_floor():
    # three paths, one transmitter and one receiver locator: no independent pair
    paths = _arr(_one(1200.0, f_khz=7040), _one(1200.0, f_khz=14097), _one(1200.0, f_khz=3570))
    acc = ic.cells_for_hour([paths[:1], paths[1:]], np.full(ic.N_CELLS, 300.0))
    (row,) = acc.rows(DAY, "wspr", NOW)
    assert row["floor_mhz"] is None and row["paths"] == 3
    assert row["floor_max_mhz"] == _floor(14097)
    assert row["f_mhz"] == 14.097 and row["hop_km"] == pytest.approx(1200.0, abs=0.05)
    # the same transmitter to other receivers: every pair shares the transmitter
    paths = _arr(*[_one(1200.0, f_khz=k, tx=1, rx=10 + k) for k in (7040, 14097, 3570)])
    (row,) = ic.cells_for_hour([paths], np.full(ic.N_CELLS, 300.0)).rows(DAY, "wspr", NOW)
    assert row["floor_mhz"] is None
    # ... and one receiver hearing many transmitters
    paths = _arr(*[_one(1200.0, f_khz=k, tx=10 + k, rx=2) for k in (7040, 14097, 3570)])
    (row,) = ic.cells_for_hour([paths], np.full(ic.N_CELLS, 300.0)).rows(DAY, "wspr", NOW)
    assert row["floor_mhz"] is None


def test_a_lone_outlier_no_longer_sets_the_floor():
    paths = _arr(_one(1200.0, f_khz=18100, tx=1, rx=2),       # the outlier
                 _one(1200.0, f_khz=14097, tx=1, rx=3),       # shares its transmitter
                 _one(1200.0, f_khz=10140, tx=4, rx=5),       # independent of both
                 _one(1200.0, f_khz=7040, tx=6, rx=7))
    (row,) = ic.cells_for_hour([paths[2:], paths[:2]], np.full(ic.N_CELLS, 300.0)).rows(
        DAY, "psk", NOW)
    # 18.1 pairs with nothing at or above it but 14.097 (same tx); 14.097 pairs with
    # 18.1 (same tx) or nothing else above; 10.14 pairs with 18.1 (independent): 10.14 sets it
    assert row["floor_mhz"] == _floor(10140) and row["f_mhz"] == 10.14
    assert row["floor_max_mhz"] == _floor(18100) and row["paths"] == 4


def test_a_partner_may_tie_and_the_lower_path_sets_the_floor():
    paths = _arr(_one(1200.0, f_khz=14097, tx=1, rx=2), _one(1200.0, f_khz=14097, tx=3, rx=4),
                 _one(1200.0, f_khz=21000, tx=1, rx=4))
    (row,) = ic.cells_for_hour([paths], np.full(ic.N_CELLS, 300.0), es_min_mhz=math.inf).rows(
        DAY, "psk", NOW)
    # 21.0 shares an end with each; the two 14.097 paths are independent and tie
    assert row["floor_mhz"] == _floor(14097) and row["floor_max_mhz"] == _floor(21000)


def test_two_path_floor_walk():
    tp = ic.two_path_floor
    assert tp([], [], []) == (None, None)
    assert tp([9.0], ["a"], ["x"]) == (None, None)
    assert tp([9.0, 8.0], ["a", "b"], ["x", "y"]) == (8.0, 1)
    assert tp([9.0, 8.0, 7.0], ["a", "a", "b"], ["x", "y", "y"]) == (7.0, 2)
    assert tp([9.0, 8.0, 7.0], ["a", "a", "b"], ["x", "y", "z"]) == (7.0, 2)
    assert tp([9.0, 8.0, 7.0], ["a", "b", "c"], ["x", "x", "x"]) == (None, None)
    assert tp([9.0, 9.0], ["a", "b"], ["x", "y"]) == (9.0, 0)
    # a duplicate of the same (tx, rx) at another frequency is not independent of itself
    assert tp([9.0, 8.0, 5.0], ["a", "a", "c"], ["x", "x", "z"]) == (5.0, 2)


def test_p90_is_numpy_s_linear_percentile_from_five_kept_paths():
    assert ic.P90_MIN_PATHS == 5
    for n in (1, 2, 3, 4, 5, 6, 7, 10, 31):
        fk = [3000 + 977 * k for k in range(n)]
        paths = _arr(*[_one(1200.0, f_khz=f, tx=k, rx=100 + k) for k, f in enumerate(fk)])
        (row,) = ic.cells_for_hour([paths], np.full(ic.N_CELLS, 300.0),
                                   es_min_mhz=math.inf).rows(DAY, "psk", NOW)
        assert row["paths"] == n
        if n < 5:
            assert row["floor_p90_mhz"] is None
            assert row["floor_max_mhz"] is not None
            assert (row["floor_mhz"] is None) == (n < 2)
            continue
        want = np.percentile([ic.curved_floor(f / 1000, 1200.0, 300.0)[0] for f in fk], 90)
        assert row["floor_p90_mhz"] == round(float(want), 4)
        assert row["floor_mhz"] <= row["floor_max_mhz"]


def test_p90_counts_kept_paths_not_held_back_ones():
    # four kept paths and three sporadic-E ones: no p90
    kept = [_one(1200.0, f_khz=f, tx=k, rx=50 + k) for k, f in enumerate((3570, 7040, 10136,
                                                                          14097))]
    es = [_one(1200.0, f_khz=28074, tx=20 + k, rx=70 + k) for k in range(3)]
    (row,) = ic.cells_for_hour([_arr(*(kept + es))], np.full(ic.N_CELLS, 300.0)).rows(
        DAY, "psk", NOW)
    assert (row["paths"], row["es_paths"], row["floor_p90_mhz"]) == (4, 3, None)
    (row,) = ic.cells_for_hour([_arr(*(kept + es + [_one(1200.0, f_khz=5357, tx=9, rx=99)]))],
                               np.full(ic.N_CELLS, 300.0)).rows(DAY, "psk", NOW)
    assert row["paths"] == 5 and row["floor_p90_mhz"] is not None


@pytest.mark.parametrize("f_khz,d,es", [(21000, 2299.0, True), (20999, 2299.0, False),
                                        (21000, 2301.0, False), (28074, 1500.0, True),
                                        (28074, 999.0, False), (14097, 1200.0, False)])
def test_the_sporadic_e_hold_back_edges(f_khz, d, es):
    pts, counts = ic.path_points(_arr(_one(d, f_khz=f_khz)), np.full(ic.N_CELLS, 300.0))
    assert counts["es"] == int(es)
    if d < ic.MIN_PATH_KM:
        assert counts["short"] == 1 and len(pts["cell"]) == 0
        return
    assert bool(pts["es"][0]) is es
    assert ic.is_es(f_khz / 1000, d) is es


def test_held_back_paths_set_no_floor_and_are_counted():
    paths = _arr(_one(1500.0, f_khz=28074, tx=1, rx=2), _one(1500.0, f_khz=24915, tx=3, rx=4),
                 _one(1200.0, f_khz=7040, tx=5, rx=6), _one(1200.0, f_khz=10136, tx=7, rx=8))
    (row,) = ic.cells_for_hour([paths], np.full(ic.N_CELLS, 300.0)).rows(DAY, "psk", NOW)
    assert row["es_paths"] == 2 and row["paths"] == 2
    assert row["floor_max_mhz"] == _floor(10136) and row["floor_mhz"] == _floor(7040)
    assert row["spots"] == 2
    # a cell with held-back paths only: a row with NULL floors and the Es count
    (row,) = ic.cells_for_hour([paths[:2]], np.full(ic.N_CELLS, 300.0)).rows(DAY, "psk", NOW)
    assert (row["paths"], row["es_paths"], row["spots"], row["clamped"]) == (0, 2, 0, 0)
    assert row["floor_mhz"] is row["floor_max_mhz"] is row["floor_p90_mhz"] is None
    assert (row["f_mhz"], row["hop_km"]) == (0.0, 0.0)
    assert row["lat"] == 0.0 and row["lon"] == pytest.approx(750 / ic.R_E * 180 / math.pi, abs=0.06)


def test_the_cell_height_comes_from_the_model_else_300():
    a = _arr(_one(2000.0, at=(40.0, -100.0)))
    pts, _ = ic.path_points(a, np.full(ic.N_CELLS, 300.0))
    c = int(pts["cell"][0])
    grid = np.full(ic.N_CELLS, np.nan)
    grid[c] = 420.0
    pts2, _ = ic.path_points(a, ic.heights_v(grid))
    hop = float(pts["hop"][0])
    assert pts2["floor"][0] == pytest.approx(ic.curved_floor(14.097, hop, 420.0)[0], abs=1e-12)
    assert pts["floor"][0] == pytest.approx(ic.curved_floor(14.097, hop, 300.0)[0], abs=1e-12)
    grid[c] = 700.0     # out of range: 300
    pts3, _ = ic.path_points(a, ic.heights_v(grid))
    assert pts3["floor"][0] == pts["floor"][0]


def test_read_heights_takes_the_first_host_that_answers_and_rounds_like_the_page():
    class Ch:
        def __init__(self, text=None, fail=False):
            self.text, self.fail, self.sql = text, fail, []

        def run(self, sql):
            self.sql.append(sql)
            if self.fail:
                raise publish.PublishError("HTTP 500 boom")
            return "1\n" if sql.startswith("EXISTS") else self.text

        def scrub(self, t):
            return t
    good = Ch("%d\t42.5\t-97.5\t312\n%d\t-87.5\t-177.5\t90\n%d\t87.5\t177.5\t250\n"
              % (DAY, DAY, DAY + H))
    lines = []
    hs = ic.read_heights([("a", Ch(fail=True)), ("b", good)], DAY, DAY + 2 * H, lines.append)
    assert "a iono_model_hourly: read FAILED" in lines[0]
    assert sorted(hs) == [DAY, DAY + H]
    assert hs[DAY][ic.cell_of(42.5, -97.5)] == 312.0
    assert hs[DAY][0] == 300.0                  # 90 km: implausible
    assert hs[DAY][5] == 300.0                  # absent
    assert hs[DAY + H][2591] == 250.0
    assert "round(hmf2_km) AS hmf2" in good.sql[-1]
    assert ic.read_heights([("a", Ch(fail=True))], DAY, DAY + H, lines.append) == {}


def test_chunks_of_cut_whole_rows_and_refuse_a_torn_one():
    a = _arr(*[_one(1200.0 + k) for k in range(10)])
    b = a.tobytes()
    out = list(ic.chunks_of([b[:7], b[7:100], b[100:]], chunk_paths=4))
    assert [len(x) for x in out] == [4, 4, 2]
    assert np.concatenate(out).tobytes() == b
    with pytest.raises(ic.IonoCellsError):
        list(ic.chunks_of([b[:-3]], chunk_paths=4))


# --- codar: radars our stations hear ---------------------------------------------------------

G = "4.4630 -25.73"
ST = {"ST-A": (40.013, -95.031), "ST-A2": (40.012, -95.029),    # co-sited: one grid6
      "ST-B": (41.021, -95.044), "ST-C": (40.5, -100.0)}
RADARS = {"hfrnet:R1": (40.0, -80.0), "hfrnet:R2": (41.0, -80.0),
          "hfrnet:NEAR": (40.0, -88.0)}                            # ~600 km from ST-A


def _registry(attribution=(), stations=ST, radars=RADARS, extra_tx=()):
    vf = "2026-11-01 00:00:00"
    source = {
        "receiver": [{"reporter_id": r, "lat": p[0], "lon": p[1], "a_level": "A1",
                      "valid_from": vf, "version": 1} for r, p in stations.items()]
        + [{"reporter_id": "ST-NOPOS", "lat": None, "lon": None, "valid_from": vf,
            "version": 1}],
        "transmitter": [{"tx_id": t, "kind": "codar", "network": "hfrnet", "lat": p[0],
                         "lon": p[1], "source": "hfrnet", "valid_from": vf, "version": 1}
                        for t, p in radars.items()] + list(extra_tx),
        "waveform": [{"tx_id": t, "centre_hz": 4463000.0, "rate_hz_per_s": -25733.913,
                      "valid_from": vf} for t in radars]}
    return {"index": publish.build_index(source), "attribution": list(attribution)}


def _named(tx_id, reporters, run_at=NOW - 600, p_null=0.01, status="named", alias=(),
           window_from=DAY - 20 * D, group_key=G, policy="default"):
    return {"group_key": group_key, "tx_id": tx_id, "alias_tx_ids": list(alias),
            "status": status, "mode_policy": policy, "reporter_ids": list(reporters),
            "p_null": p_null, "run_at": run_at, "window_from": window_from}


def _arow(rid, n=10, tx_id="", hour=DAY + 4 * H, centre=4463000.0, group_key=G):
    return {"hour": hour, "reporter_id": rid, "tx_id": tx_id, "group_key": group_key,
            "centre": centre, "n": n}


def _g6(p):
    return publish.grid_to_latlon(publish.latlon_to_grid6(*p))


def test_codar_a_path_from_an_attributed_group_and_from_a_named_row():
    reg = _registry([_named("hfrnet:R1", ["ST-A", "ST-X"])])
    rows = [_arow("ST-A", n=7), _arow("ST-A", n=3, group_key="4.4630 -25.73 b"),
            _arow("ST-B", n=5, tx_id="hfrnet:R2", centre=4463400.0)]
    paths, summ, skips, pairs = ic.codar_paths(rows, reg, NOW)
    h = DAY + 4 * H
    # the second group_key has no name: skipped and counted, not guessed from the first
    assert summ == {h: (15, 3)} and skips == {h: {"unattributed": 3}}
    assert pairs == {h: {("hfrnet:R1", "ST-A"): 7, ("hfrnet:R2", "ST-B"): 5}}
    arr = paths[h]
    assert arr.dtype == np.dtype(ic.PATH_DTYPE) and len(arr) == 2
    a = arr[0]                                   # sorted by (tx_id, reporter): R1 <- ST-A
    assert (float(a["tx_lat"]), float(a["tx_lon"])) == (40.0, -80.0)
    assert int(a["khz"]) == 4463 and int(a["n"]) == 7 and int(arr[1]["khz"]) == 4463
    acc = ic.cells_for_hour([arr], np.full(ic.N_CELLS, 300.0))
    assert acc.counts == {"paths": 2, "short": 0, "long": 0, "es": 0}
    rows = acc.rows(h, "codar", NOW)
    assert sum(r["paths"] for r in rows) == 2 and sum(r["spots"] for r in rows) == 12
    # both midpoints share a cell: its maximum is the higher of the two paths' floors
    (r,) = rows
    fl = [ic.curved_floor(4.463, ic.gc_dist_km(RADARS[t], _g6(ST[s])), 300.0)[0]
          for t, s in (("hfrnet:R1", "ST-A"), ("hfrnet:R2", "ST-B"))]
    assert r["floor_max_mhz"] == pytest.approx(max(fl), abs=1e-4)
    assert r["floor_mhz"] == pytest.approx(min(fl), abs=1e-4)     # distinct tx and rx
    assert ic.source_row(h, "codar", summ[h], acc.counts, NOW)["spots_bad"] == 3


def test_codar_a_radar_600_km_away_gives_nothing():
    reg = _registry([_named("hfrnet:NEAR", ["ST-A"])])
    assert 550 < ic.gc_dist_km(RADARS["hfrnet:NEAR"], _g6(ST["ST-A"])) < 650
    paths, summ, _s, _p = ic.codar_paths([_arow("ST-A", n=40)], reg, NOW)
    acc = ic.cells_for_hour([paths[DAY + 4 * H]], np.full(ic.N_CELLS, 300.0))
    # ground wave and short skip alike: counted as short, no cell, no floor
    assert acc.counts == {"paths": 1, "short": 1, "long": 0, "es": 0}
    assert acc.rows(DAY + 4 * H, "codar", NOW) == []
    assert summ == {DAY + 4 * H: (40, 0)}


def test_codar_unattributed_groups_are_skipped_and_counted():
    h = DAY + 4 * H
    stale = _named("hfrnet:R1", ["ST-A"], run_at=NOW - 4 * H)       # older than 3 h
    weak = _named("hfrnet:R1", ["ST-B"], p_null=0.2)                  # null test failed
    amb = _named("hfrnet:R1", ["ST-C"], status="ambiguous")
    cos = _named("hfrnet:R1", ["ST-A2"], alias=["hfrnet:R1b"])        # co-sited alias
    gw = _named("hfrnet:R1", ["ST-A"], policy="gw_only_900km", status="named")
    late = _named("hfrnet:R2", ["ST-A"], window_from=h + H, group_key="late")
    two = [_named("hfrnet:R1", ["ST-B"], group_key="two"),
           _named("hfrnet:R2", ["ST-B"], group_key="two")]
    reg = _registry([stale, weak, amb, cos, gw, late] + two + [
        _named("hfrnet:GONE", ["ST-A"], group_key="gone"),
        _named("hfrnet:NOPOS", ["ST-A"], group_key="nopos"),
        _named("hfrnet:R1", ["ST-NOPOS"], group_key="nost")],
        extra_tx=[{"tx_id": "hfrnet:NOPOS", "kind": "codar", "lat": None, "lon": None,
                   "valid_from": "2026-11-01 00:00:00", "version": 1}])
    rows = [_arow("ST-A", n=1), _arow("ST-B", n=2), _arow("ST-C", n=4), _arow("ST-A2", n=8),
            _arow("ST-A", n=16, group_key="late"), _arow("ST-B", n=32, group_key="two"),
            _arow("ST-A", n=64, group_key="gone"), _arow("ST-A", n=128, group_key="nopos"),
            _arow("ST-NOPOS", n=256, group_key="nost"),
            _arow("ST-A", n=512, tx_id="hfdl:7")]                  # not a codar transmitter
    paths, summ, skips, pairs = ic.codar_paths(rows, reg, NOW)
    assert paths == {} and pairs == {}
    assert summ == {h: (1023, 1023)}
    assert skips == {h: {"unattributed": 1 + 2 + 4 + 8 + 16 + 64 + 512, "ambiguous": 32,
                         "no_tx_position": 128, "no_station_position": 256}}
    acc = ic.cells_for_hour([np.zeros(0, dtype=ic.PATH_DTYPE)], np.full(ic.N_CELLS, 300.0))
    assert ic.source_row(h, "codar", summ[h], acc.counts, NOW) == {
        "hour_utc": h, "source": "codar", "spots": 1023, "spots_bad": 1023, "paths": 0,
        "paths_kept": 0, "paths_short": 0, "paths_long": 0, "paths_es": 0,
        "miss_pairs": 0, "miss_kept": 0, "built_at_utc": NOW}


def test_codar_the_station_sits_at_its_grid6_centre_only():
    reg = _registry([_named("hfrnet:R1", ["ST-A", "ST-A2"])])
    paths, _summ, _s, _p = ic.codar_paths([_arow("ST-A"), _arow("ST-A2")], reg, NOW)
    arr = paths[DAY + 4 * H]
    g = _g6(ST["ST-A"])
    for r in arr:
        assert (float(r["rx_lat"]), float(r["rx_lon"])) == (
            float(np.float32(g[0])), float(np.float32(g[1])))
        assert (float(r["rx_lat"]), float(r["rx_lon"])) != (
            float(np.float32(ST["ST-A"][0])), float(np.float32(ST["ST-A"][1])))
    # co-sited reporters: two paths, one receiver for INDEPENDENT PATHS
    assert len(arr) == 2 and arr[0]["rxh"] == arr[1]["rxh"]
    assert arr[0]["txh"] == arr[1]["txh"]


def test_codar_two_radars_at_one_station_make_no_two_path_floor():
    h = DAY + 4 * H

    def cell(rows, names):
        paths, _summ, _s, _p = ic.codar_paths(rows, _registry(names), NOW)
        acc = ic.cells_for_hour([paths[h]], np.full(ic.N_CELLS, 300.0))
        (r,) = acc.rows(h, "codar", NOW)        # every midpoint in one 5-degree cell
        return r
    g2 = "4.4630 -25.73 two"
    one_rx = cell([_arow("ST-A"), _arow("ST-A", group_key=g2)],
                  [_named("hfrnet:R1", ["ST-A"]), _named("hfrnet:R2", ["ST-A"], group_key=g2)])
    assert one_rx["paths"] == 2 and one_rx["floor_mhz"] is None
    # one radar heard by two stations: distinct receivers, one transmitter
    one_tx = cell([_arow("ST-A"), _arow("ST-B")], [_named("hfrnet:R1", ["ST-A", "ST-B"])])
    assert one_tx["paths"] == 2 and one_tx["floor_mhz"] is None
    # co-sited stations count as one receiver, even under two reporter_ids
    cosited = cell([_arow("ST-A"), _arow("ST-A2", group_key=g2)],
                   [_named("hfrnet:R1", ["ST-A"]), _named("hfrnet:R2", ["ST-A2"], group_key=g2)])
    assert cosited["paths"] == 2 and cosited["floor_mhz"] is None
    # distinct radar AND distinct station: the strict bound stands, the lower path's floor
    both = cell([_arow("ST-A"), _arow("ST-B", group_key=g2)],
                [_named("hfrnet:R1", ["ST-A"]), _named("hfrnet:R2", ["ST-B"], group_key=g2)])
    fa = ic.curved_floor(4.463, ic.gc_dist_km(RADARS["hfrnet:R1"], _g6(ST["ST-A"])), 300)[0]
    fb = ic.curved_floor(4.463, ic.gc_dist_km(RADARS["hfrnet:R2"], _g6(ST["ST-B"])), 300)[0]
    assert both["paths"] == 2 and both["floor_mhz"] == pytest.approx(min(fa, fb), abs=1e-4)
    assert both["floor_max_mhz"] == pytest.approx(max(fa, fb), abs=1e-4)
    assert both["floor_p90_mhz"] is None


# --- the contract ---------------------------------------------------------------------------

def test_the_tables_carry_the_contract_and_nothing_that_identifies():
    assert publish.SCHEMAS["iono_cell_hourly"] == [
        ("hour_utc", "DateTime('UTC')"), ("source", "LowCardinality(String)"),
        ("cell_lat", "Float32"), ("cell_lon", "Float32"), ("floor_mhz", "Nullable(Float32)"),
        ("floor_max_mhz", "Nullable(Float32)"), ("floor_p90_mhz", "Nullable(Float32)"),
        ("f_mhz", "Float32"), ("hop_km", "Float32"), ("paths", "UInt32"), ("spots", "UInt32"),
        ("clamped", "UInt32"), ("es_paths", "UInt32"), ("lat", "Float32"), ("lon", "Float32"),
        ("built_at_utc", "DateTime('UTC')"), ("ceiling_mhz", "Nullable(Float32)"),
        ("ceiling_min_mhz", "Nullable(Float32)"), ("ceiling_p10_mhz", "Nullable(Float32)"),
        ("ceil_f_mhz", "Float32"), ("ceil_hop_km", "Float32"), ("misses", "UInt32")]
    assert publish.SCHEMAS["iono_source_hourly"] == [
        ("hour_utc", "DateTime('UTC')"), ("source", "LowCardinality(String)"),
        ("spots", "UInt32"), ("spots_bad", "UInt32"), ("paths", "UInt32"),
        ("paths_kept", "UInt32"), ("paths_short", "UInt32"), ("paths_long", "UInt32"),
        ("paths_es", "UInt32"), ("built_at_utc", "DateTime('UTC')"), ("miss_pairs", "UInt32"),
        ("miss_kept", "UInt32")]
    # the added columns sit last, in the order migrate adds them
    for t, cols in ic.ADDED_COLUMNS.items():
        assert [c for c, _ in publish.SCHEMAS[t]][-len(cols):] == list(cols)
    for t in ("iono_cell_hourly", "iono_source_hourly"):
        names = " ".join(c for c, _ in publish.SCHEMAS[t])
        assert not re.search(r"sign|call|loc|tx_|rx_|grid", names)
        assert t not in publish.ALL_TABLES
        ddl = publish._history_create_sql(t, t, publish.SCHEMAS[t])
        assert "PARTITION BY toDate(hour_utc) ORDER BY (source, hour_utc" in ddl
    acc = ic.cells_for_hour([_arr(_one(1200.0))], np.full(ic.N_CELLS, 300.0))
    (row,) = acc.rows(DAY, "wspr", NOW)
    assert list(row) == [c for c, _ in publish.SCHEMAS["iono_cell_hourly"]]
    srow = ic.source_row(DAY, "wspr", (5, 1), acc.counts, NOW)
    assert list(srow) == [c for c, _ in publish.SCHEMAS["iono_source_hourly"]]
    # the path query returns positions, kHz, counts and locator hashes: no sign, no locator
    srow = ic.source_row(DAY, "codar", (5, 1), acc.counts, NOW)
    assert list(srow) == [c for c, _ in publish.SCHEMAS["iono_source_hourly"]]
    sel = ic.path_sql("psk", DAY, DAY + H).split(" FROM ")[0]
    bare = sel.replace("cityHash64(upper(tx_loc))", "").replace("cityHash64(upper(rx_loc))", "")
    assert "sign" not in sel and "_loc" not in bare and "AS txh" in sel
    # the miss reads return positions, kHz, slot masks and hashes: no sign, no locator, no site
    for sql in (ic.miss_heard_sql(DAY, DAY + H), ic.miss_wd_sql(DAY, DAY + H),
                ic.miss_noise_sql(DAY, DAY + H)):
        sel = sql.split(" FROM ")[0]
        bare = re.sub(r"cityHash64\(upper\((any\()?(tx_sign|rx_sign|tx_loc|rx_loc|site)\)?\)\)",
                      "", sel)
        assert not re.search(r"sign|_loc|site", bare), bare


def test_queries_filter_on_time_first_modes_and_hf():
    assert ic.SOURCES == ("wspr", "psk", "codar")
    for source in ic.SPOT_SOURCES:
        for sql in (ic.path_sql(source, DAY, DAY + H), ic.summary_sql(source, DAY, DAY + H)):
            where = sql.split(" WHERE ")[1]
            assert where.startswith("time >= toDateTime(%d) AND time < toDateTime(%d)"
                                    % (DAY, DAY + H))
            assert "FINAL" not in sql
    p = ic.path_sql("psk", DAY, DAY + H)
    assert "FROM pskreporter.rx" in p
    assert "mode IN ('FT8', 'FT4', 'JS8', 'CW', 'WSPR')" in p
    assert "frequency >= 1800000 AND frequency <= 30000000" in p
    for m in ("MSK144", "FSK441", "JT6M", "JTMS", "FSK315", "ISCAT", "Q65"):
        assert m not in p
    w = ic.path_sql("wspr", DAY, DAY + H)
    assert "FROM wspr.rx" in w and "mode" not in w
    t = "time >= toDateTime(%d) AND time < toDateTime(%d)" % (DAY, DAY + H)
    for table, f in (("wspr.rx", ic.miss_heard_sql), ("wsprdaemon.spots", ic.miss_wd_sql),
                     ("wsprdaemon.noise", ic.miss_noise_sql)):
        m = f(DAY, DAY + H)
        # one scan of each table: a single FROM, time first
        assert m.count(" FROM ") == 1 and ("FROM %s WHERE %s" % (table, t)) in m
        assert "FINAL" not in m
    c = ic.codar_sql(DAY, DAY + H)
    assert c.split(" WHERE ")[1].startswith("time >= toDateTime(%d) AND time < toDateTime(%d)"
                                           % (DAY, DAY + H))
    assert "FROM sigmondb.arrival FINAL" in c and "centre_hz >= 1800000 AND centre_hz <= " \
        "30000000" in c and publish._CODAR_KEPT in c
    # no arrival timing leaves the query: only hour, ids, centre and the row count
    sel = c.split(" FROM ")[0]
    assert not re.search(r"delay|u_epoch|doppler|level", sel)


def test_public_web_may_read_the_tables():
    sql = re.sub(r"--[^\n]*", "", open(os.path.join(ROOT, "sigmondb", "sql",
                                                    "public_web_grants.sql")).read())
    granted = re.findall(r"GRANT SELECT ON (\S+) TO public_web;", sql)
    assert ic.DATABASE == "sigmondb_public" and "sigmondb_public.*" in granted


def test_plan_hours_last_six_nightly_yesterday_and_backfill():
    hours, until = ic.plan_hours(NOW)                           # 05:25Z
    assert until == DAY + 5 * H and hours == list(range(DAY - H, DAY + 5 * H, H))
    hours, until = ic.plan_hours(DAY + 15 * H + 25 * 60)        # 15:25Z: 09-14Z
    assert hours == list(range(DAY + 9 * H, DAY + 15 * H, H))
    hours, until = ic.plan_hours(DAY + 3 * H + 25 * 60)         # 03:25Z: yesterday whole too
    assert hours == list(range(DAY - D, DAY + 3 * H, H))
    hours, until = ic.plan_hours(DAY + 2 * H + 25 * 60)         # 02:25Z: 20Z-01Z only
    assert hours == list(range(DAY - 4 * H, DAY + 2 * H, H))
    hours, until = ic.plan_hours(NOW, since=DAY - 10 * D + 7 * H)
    assert hours == list(range(DAY - 10 * D, DAY + 5 * H, H))
    assert ic.LOOKBACK_H == 6 and ic.NIGHTLY_HOUR == 3


# --- the CLI and the units ------------------------------------------------------------------

def _env(monkeypatch, tmp_path):
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    for k, v in (("CH_PUB_USER", "u"), ("CH_PUB_PASSWORD", "p"), ("CH_PUB_HOSTS", "h1 h2")):
        monkeypatch.setenv(k, v)
    conf = tmp_path / "clickhouse.conf"
    conf.write_text('CLICKHOUSE_HOST="localhost"\nCLICKHOUSE_PORT="8123"\n'
                    'CLICKHOUSE_ROOT_ADMIN_USER="admin"\nCLICKHOUSE_ROOT_ADMIN_PASSWORD="pw"\n')
    return str(conf)


def test_cli_needs_the_publisher_environment(monkeypatch, capsys):
    for k in ("CH_PUB_USER", "CH_PUB_PASSWORD", "CH_PUB_HOSTS"):
        monkeypatch.delenv(k, raising=False)
    assert cli.main(["iono-cells"]) == 2
    assert "CH_PUB_HOSTS" in capsys.readouterr().err


def test_cli_wires_the_run_and_a_held_lock_skips(monkeypatch, tmp_path, capsys):
    conf = _env(monkeypatch, tmp_path)
    seen = {}

    def run(src, hosts, user, password, **kw):
        seen.update(src=src, hosts=hosts, user=user, password=password, **kw)
        return seen.get("fails", [])
    monkeypatch.setattr(ic, "run", run)
    assert cli.main(["iono-cells", "--conf", conf]) == 0
    assert seen["hosts"] == ["h1", "h2"] and seen["since"] is None
    assert seen["src"].ch.base == "http://localhost:8123"
    assert seen["retention_days"] == 365 and seen["dry_run"] is False
    assert cli.main(["iono-cells", "--conf", conf, "--from", "2026-11-20", "--dry-run",
                     "--source", "psk"]) == 0
    assert seen["since"] == DAY - 11 * D and seen["dry_run"] and seen["sources"] == ("psk",)
    assert cli.main(["iono-cells", "--conf", conf, "--dry-run", "--source", "codar"]) == 0
    assert seen["sources"] == ("codar",)
    seen.clear()
    assert cli.main(["iono-cells", "--conf", conf, "--source", "psk"]) == 2
    assert seen == {} and "--dry-run" in capsys.readouterr().err
    seen["fails"] = [("h1", "iono_cell_hourly", "boom")]
    assert cli.main(["iono-cells", "--conf", conf]) == 1
    held = cli._try_lock(cli.chirp_state_lock_dir(), cli.IONO_CELLS_LOCK_NAME)
    try:
        seen.clear()
        assert cli.main(["iono-cells", "--conf", conf]) == 0
        assert seen == {} and "skipped" in capsys.readouterr().out
    finally:
        os.close(held)


def test_units_run_from_the_iri_venv_hourly_at_25():
    svc = open(os.path.join(ROOT, "sigmondb-iono-cells.service")).read()
    tmr = open(os.path.join(ROOT, "sigmondb-iono-cells.timer")).read()
    assert "ExecStart=/opt/wsprdaemon-server/iri-venv/bin/python -m sigmondb iono-cells" in svc
    assert "EnvironmentFile=/home/wsprdaemon/.config/sigmondb-public.env" in svc
    assert "OnCalendar=*-*-* *:25:00 UTC" in tmr


# --- the SQL, in embedded ClickHouse ------------------------------------------------------

PSK_DDL = (
    "CREATE TABLE pskreporter.rx (`time` DateTime, `band` Int16, `mode` LowCardinality(String), "
    "`rx_sign` LowCardinality(String), `rx_lat` Float32, `rx_lon` Float32, "
    "`rx_loc` LowCardinality(String), `tx_sign` LowCardinality(String), `tx_lat` Float32, "
    "`tx_lon` Float32, `tx_loc` LowCardinality(String), `distance` UInt16, "
    "`azimuth` UInt16, `rx_azimuth` UInt16, `frequency` UInt32, `snr` Int8, "
    "`version` LowCardinality(String), `row_hash` UInt64 MATERIALIZED cityHash64(time, band, "
    "mode, rx_sign, rx_lat, rx_lon, rx_loc, tx_sign, tx_lat, tx_lon, tx_loc, distance, azimuth, "
    "rx_azimuth, frequency, snr, version)) ENGINE = ReplacingMergeTree "
    "PARTITION BY toYYYYMM(time) "
    "ORDER BY (tx_loc, rx_loc, band, tx_sign, rx_sign, time, row_hash)")
WSPR_DDL = (
    "CREATE TABLE wspr.rx (`id` UInt64, `time` DateTime, `band` Int16, "
    "`rx_sign` LowCardinality(String), `rx_lat` Float32, `rx_lon` Float32, "
    "`rx_loc` LowCardinality(String), `tx_sign` LowCardinality(String), `tx_lat` Float32, "
    "`tx_lon` Float32, `tx_loc` LowCardinality(String), `distance` UInt16, `azimuth` UInt16, "
    "`rx_azimuth` UInt16, `frequency` UInt64, `power` Int8, `snr` Int8, `drift` Int8, "
    "`version` LowCardinality(String), `code` Int8) ENGINE = ReplacingMergeTree "
    "PARTITION BY toYYYYMM(time) ORDER BY (rx_sign, band, time, id)")
NA = (40.0, -95.0)     # EM10-ish
FAR = (45.0, -80.0)    # ~1,370 km from NA


def _ts(sec):
    return datetime.fromtimestamp(sec, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _psk(t, mode="FT8", freq=14075500, tx="K0TX", rx="W9RX", tx_ll=NA, rx_ll=FAR,
         tx_loc="EM10", rx_loc="EN52", band=14):
    return ("('%s', %d, '%s', '%s', %s, %s, '%s', '%s', %s, %s, '%s', 0, 0, 0, %d, -5, 'v')"
            % (_ts(t), band, mode, rx, rx_ll[0], rx_ll[1], rx_loc, tx, tx_ll[0], tx_ll[1],
               tx_loc, freq))


_ID = [0]


def _wspr(t, freq=14097050, tx="DL1ABC", rx="G4XYZ", tx_ll=(50.0, 10.0), rx_ll=(40.0, -4.0),
          tx_loc="JO50", rx_loc="IO92", band=14):
    _ID[0] += 1
    return ("(%d, '%s', %d, '%s', %s, %s, '%s', '%s', %s, %s, '%s', 0, 0, 0, %d, 23, -10, 0, "
            "'v', 0)" % (_ID[0], _ts(t), band, rx, rx_ll[0], rx_ll[1], rx_loc, tx, tx_ll[0],
                         tx_ll[1], tx_loc, freq))


class _ChdbSrc:
    """SourceCh over chdb."""

    def __init__(self, s):
        self.s = s

    def run(self, sql):
        return str(self.s.query(sql, "TSV"))

    def stream(self, sql, block=1 << 20):
        b = self.s.query(sql, "RowBinary").bytes()
        return [b[k:k + 50] for k in range(0, len(b), 50)]      # torn blocks on purpose

    def scrub(self, t):
        return t


class _ChdbCh(_ChdbSrc):
    def run(self, sql, data=None):
        if data is not None:
            sql = sql + " " + data
        if sql.lstrip().startswith(("SELECT", "/*", "EXISTS")):
            return str(self.s.query(sql, "TSV"))
        self.s.query(sql)
        return ""


# wsprdaemon's own tables, as on wd30 (SHOW CREATE TABLE, 2026-12-01), without codecs and TTL;
# spots carries only the columns the miss query and the band clocks' level query read, and
# what makes a row.
WD_SPOTS_DDL = (
    "CREATE TABLE wsprdaemon.spots (`time` DateTime, `band` Int16, "
    "`rx_sign` LowCardinality(String), `rx_loc` LowCardinality(String), "
    "`tx_sign` LowCardinality(String), `tx_loc` LowCardinality(String), `frequency` UInt64, "
    "`snr` Int8, `rx_id` LowCardinality(String), `rx_lat` Float32 DEFAULT 0, "
    "`rx_lon` Float32 DEFAULT 0, `tx_lat` Float32 DEFAULT 0, `tx_lon` Float32 DEFAULT 0, "
    "`power` Int8 DEFAULT 23, `rms_noise` Float32 DEFAULT 0) ENGINE = ReplacingMergeTree "
    "PARTITION BY toYYYYMM(time) ORDER BY (rx_sign, tx_sign, band, rx_id, time)")
WD_SPOTS_COLS = "(time, band, rx_sign, rx_loc, tx_sign, tx_loc, frequency, snr, rx_id)"
WD_NOISE_DDL = (
    "CREATE TABLE wsprdaemon.noise (`time` DateTime, `site` LowCardinality(String), "
    "`receiver` LowCardinality(String), `rx_loc` LowCardinality(String), "
    "`band` LowCardinality(String), `rms_level` Float32, `c2_level` Float32, `ov` Int32, "
    "`ingested_at` DateTime DEFAULT toDateTime(0)) ENGINE = ReplacingMergeTree "
    "PARTITION BY toYYYYMM(time) ORDER BY (site, band, receiver, time)")


def _chdb():
    chdb_session = pytest.importorskip("chdb.session")
    s = chdb_session.Session()
    for db in ("pskreporter", "wspr", "sigmondb_public", "wsprdaemon"):
        s.query("CREATE DATABASE IF NOT EXISTS %s" % db)
    s.query("DROP DATABASE IF EXISTS sigmondb")
    s.query("CREATE DATABASE sigmondb")
    sql = re.sub(r"--[^\n]*", "", open(os.path.join(ROOT, "schema", "sigmondb.sql")).read())
    for stmt in [x.strip() for x in sql.split(";") if x.strip()]:
        s.query(stmt)
    for t, ddl in (("pskreporter.rx", PSK_DDL), ("wspr.rx", WSPR_DDL),
                   ("wsprdaemon.spots", WD_SPOTS_DDL), ("wsprdaemon.noise", WD_NOISE_DDL)):
        s.query("DROP TABLE IF EXISTS %s" % t)
        s.query(ddl)
    for t in ("iono_cell_hourly", "iono_source_hourly", "iono_model_hourly",
              "iono_bandclock_hourly"):
        s.query("DROP TABLE IF EXISTS sigmondb_public.%s" % t)
    return s


def _paths(s, source, a, b):
    src = _ChdbSrc(s)
    return np.concatenate(list(ic.chunks_of(src.stream(ic.path_sql(source, a, b)), 3))
                          or [np.zeros(0, dtype=ic.PATH_DTYPE)])


def test_chdb_psk_modes_hf_validity_and_dedupe():
    s = _chdb()
    t = DAY + 600
    rows = [
        _psk(t), _psk(t + 15), _psk(t + 30, rx="W9ZZ"),          # one path, 3 spots
        _psk(t, freq=14075900),                                  # rounds to 14,076 kHz too
        _psk(t, tx_loc="em10", rx_loc="en52", freq=14075600),    # same path, other case
        _psk(t, mode="FT4", freq=14081000), _psk(t, mode="JS8", freq=14078000),
        _psk(t, mode="CW", freq=14030000), _psk(t, mode="WSPR", freq=14097100),
        _psk(t, mode="MSK144", freq=14075500), _psk(t, mode="Q65", freq=14075500),
        _psk(t, mode="FST4W", freq=14075500), _psk(t, mode="JT6M", freq=14075500),
        _psk(t, freq=50313000, band=50), _psk(t, freq=1799000, band=1),   # not HF
        _psk(t, freq=1800000, band=1), _psk(t, freq=30000000, band=28),   # the HF edges
        _psk(t, freq=0, band=-1),                                          # bad
        _psk(t, tx_loc="", tx_ll=(0.0, 0.0)),                              # bad
        _psk(t, rx_loc="XX99", freq=14076800),                             # bad locator
        _psk(DAY - 1), _psk(DAY + H),                                      # outside the hour
    ]
    s.query("INSERT INTO pskreporter.rx VALUES " + ", ".join(rows))
    arr = _paths(s, "psk", DAY, DAY + H)
    # 14,075,500, 14,075,600 and 14,075,900 Hz all round to 14,076 kHz: one path, 5 spots
    assert sorted((int(r["khz"]), int(r["n"])) for r in arr) == [
        (1800, 1), (14030, 1), (14076, 5), (14078, 1), (14081, 1), (14097, 1), (30000, 1)]
    summ = ic.read_summary(_ChdbSrc(s), "psk", DAY, DAY + H)
    # spots: 11 good HF spots of the five modes, plus 3 bad (frequency 0, no locator, XX99)
    assert summ == {DAY: (14, 3)}
    assert sum(int(r["n"]) for r in arr) == 14 - 3


def test_chdb_wspr_reads_every_row_on_hf():
    s = _chdb()
    t = DAY + 2 * H + 120
    s.query("INSERT INTO wspr.rx VALUES " + ", ".join([
        _wspr(t), _wspr(t + 120), _wspr(t, rx="G0AAA"), _wspr(t, freq=7040100, band=7),
        _wspr(t, freq=50294500, band=50), _wspr(t, freq=475700, band=0),
        _wspr(t, tx_loc="", tx_ll=(0.0, 0.0))]))
    arr = _paths(s, "wspr", DAY + 2 * H, DAY + 3 * H)
    assert sorted((int(r["khz"]), int(r["n"])) for r in arr) == [(7040, 1), (14097, 3)]
    assert ic.read_summary(_ChdbSrc(s), "wspr", DAY, DAY + 3 * H) == {DAY + 2 * H: (5, 1)}


def test_chdb_run_floors_merge_kept_hours_and_the_pages_queries_run(monkeypatch):
    s = _chdb()
    ch = _ChdbCh(s)
    monkeypatch.setattr(publish, "ChHttp", lambda *a, **k: ch)
    # IRI for 04Z today: hmF2 420 km everywhere
    s.query(publish._history_create_sql("iono_model_hourly", "iono_model_hourly",
                                        publish.SCHEMAS["iono_model_hourly"]))
    s.query("INSERT INTO sigmondb_public.iono_model_hourly SELECT %d, -87.5 + 5 * intDiv(number, "
            "72), -177.5 + 5 * (number %% 72), 8, 420.4, 100, '2026-12-01', 'm', 0 FROM "
            "numbers(2592)" % (DAY + 4 * H))
    old = DAY - 5 * D
    h4 = DAY + 4 * H
    s.query("INSERT INTO pskreporter.rx VALUES " + ", ".join([
        _psk(old + 100), _psk(DAY - D + 100),
        _psk(h4 + 100),                                     # NA -> FAR, 14,076 kHz
        _psk(h4 + 150, tx="W0AB", rx="K9CD", tx_loc="EM11", rx_loc="EN53", freq=10136000,
             band=10),                                      # the same cell, independent
        _psk(h4 + 160, tx_loc="EM12", freq=28074000, band=28),   # ~1,370 km on 10 m: Es
        _psk(h4 + 200, tx="DL1ABC", rx="W9RX", tx_ll=(50.0, 10.0), tx_loc="JO50",
             freq=21074000, band=21),                       # ~7,100 km: two lone points
        _psk(h4 + 300, rx_ll=(40.5, -95.0), rx_loc="EM10")]))   # 56 km: short
    s.query("INSERT INTO wspr.rx VALUES " + _wspr(h4 + 100))
    lines = []
    src = _ChdbSrc(s)
    assert ic.run(src, ["h"], "u", "p", now=NOW, since=old, out=lines.append) == []
    q = lambda sql: str(s.query(sql, "TSV")).strip()   # noqa: E731
    assert q("SELECT toDate(hour_utc) AS d, source, count(), sum(paths), sum(es_paths) FROM "
             "sigmondb_public.iono_cell_hourly GROUP BY d, source ORDER BY d, source") == (
        "2026-11-26\tpsk\t1\t1\t0\n2026-11-30\tpsk\t1\t1\t0\n"
        "2026-12-01\tpsk\t3\t4\t1\n2026-12-01\twspr\t1\t1\t0")
    # one source row per hour per source: 5 days x 24 + 5 hours, x 3 sources (codar: zeros)
    assert q("SELECT count() FROM sigmondb_public.iono_source_hourly") == str(3 * (5 * 24 + 5))
    assert q("SELECT spots, spots_bad, paths, paths_kept, paths_short, paths_long, paths_es "
             "FROM sigmondb_public.iono_source_hourly WHERE source = 'psk' AND hour_utc = %d"
             % h4) == "5\t0\t5\t3\t1\t0\t1"
    # 04Z reflects at round(420.4) = 420 km, 26 Nov at 300.  The NA cell: two independent
    # paths, so 10.136 MHz sets the floor; 14.076 the maximum; the 10 m path held back
    hop = ic.gc_dist_km(NA, FAR)
    fl = lambda f, h: str(round(ic.curved_floor(f, hop, h)[0], 4))   # noqa: E731
    assert q("SELECT round(floor_mhz, 4), round(floor_max_mhz, 4), f_mhz, paths, es_paths "
             "FROM sigmondb_public.iono_cell_hourly WHERE hour_utc = %d AND source = 'psk' AND "
             "paths = 2" % h4) == "\t".join((fl(10.136, 420.0), fl(14.076, 420.0), "10.136",
                                              "2", "1"))
    # the lone path's cells: no two-path floor
    assert q("SELECT count(), countIf(floor_mhz IS NULL), min(f_mhz) FROM "
             "sigmondb_public.iono_cell_hourly WHERE hour_utc = %d AND source = 'psk' AND "
             "paths = 1" % h4) == "2\t2\t21.074"
    assert q("SELECT floor_mhz IS NULL, round(floor_max_mhz, 4) FROM "
             "sigmondb_public.iono_cell_hourly WHERE hour_utc = %d" % old) == \
        "1\t" + fl(14.076, 300.0)
    assert any("lacks" in ln for ln in lines)
    # 15:25: the hourly run recomputes 09-14Z and keeps today's earlier hours as stored
    now2 = DAY + 15 * H + 25 * 60
    s.query("INSERT INTO pskreporter.rx VALUES " + ", ".join([
        _psk(h4 + 400, freq=7074000, band=7),                 # late at 04Z: not recomputed
        _psk(DAY + 12 * H + 100, freq=7074000, band=7)]))     # 12Z: recomputed
    for _ in range(2):
        assert ic.run(src, ["h"], "u", "p", now=now2, out=lambda x: None) == []
    assert q("SELECT toDate(hour_utc) AS d, count(), sum(paths) FROM "
             "sigmondb_public.iono_cell_hourly WHERE source = 'psk' GROUP BY d ORDER BY d") == (
        "2026-11-26\t1\t1\n2026-11-30\t1\t1\n2026-12-01\t4\t5")
    assert q("SELECT toUInt32(hour_utc), toUInt32(built_at_utc), paths FROM "
             "sigmondb_public.iono_cell_hourly WHERE source = 'psk' AND toDate(hour_utc) = "
             "'2026-12-01' AND paths = 2 OR hour_utc = %d ORDER BY 1" % (DAY + 12 * H)) == (
        "%d\t%d\t2\n%d\t%d\t1" % (h4, NOW, DAY + 12 * H, now2))
    assert q("SELECT count(), countIf(built_at_utc = %d) FROM "
             "sigmondb_public.iono_source_hourly WHERE toDate(hour_utc) = '2026-12-01'"
             % now2) == "45\t30"     # 05-08Z never stored (run 1 ended at 05Z): rebuilt
    assert q("SELECT count() FROM sigmondb_public.iono_source_hourly WHERE hour_utc < %d"
             % DAY) == str(3 * 5 * 24)
    # a host that lost an earlier hour gets it rebuilt; the other earlier hours stay kept
    s.query("ALTER TABLE sigmondb_public.iono_source_hourly DELETE WHERE hour_utc = %d "
            "SETTINGS mutations_sync = 2" % (DAY + 2 * H))
    lines = []
    assert ic.run(src, ["h"], "u", "p", now=now2 + 60, out=lines.append) == []
    assert any("lacks 1 earlier hour" in ln for ln in lines)
    assert q("SELECT countIf(built_at_utc = %d) FROM sigmondb_public.iono_source_hourly WHERE "
             "toDate(hour_utc) = '2026-12-01'" % (now2 + 60)) == str(3 * 7)
    assert q("SELECT paths FROM sigmondb_public.iono_cell_hourly WHERE hour_utc = %d AND "
             "paths = 2" % h4) == "2"
    assert q("EXISTS TABLE sigmondb_public.iono_cell_hourly__stage") == "0"
    # the page's queries
    a, b = DAY, DAY + D
    data = json.loads(str(s.query(
        "SELECT toUInt32(hour_utc) AS hour, source, cell_lat, cell_lon, round(floor_mhz, 2) "
        "AS floor, round(floor_max_mhz, 2) AS fmax, round(floor_p90_mhz, 2) AS fp90, "
        "round(f_mhz, 3) AS f, round(hop_km) AS hop, paths, spots, clamped, es_paths, lat, lon "
        "FROM sigmondb_public.iono_cell_hourly WHERE hour_utc >= %d AND hour_utc < %d AND "
        "source IN ('wspr', 'psk') FORMAT JSONCompact" % (a, b), "JSONCompact")))
    assert [m["name"] for m in data["meta"]] == [
        "hour", "source", "cell_lat", "cell_lon", "floor", "fmax", "fp90", "f", "hop", "paths",
        "spots", "clamped", "es_paths", "lat", "lon"]
    assert len(data["data"]) == 5
    two = [r for r in data["data"] if r[7] == 21.074]
    # at 420 km a 4,000 km hop still has a ray above the horizon (at 300 km it would graze)
    assert len(two) == 2 and all(r[4] is None and r[8] == 4000 and r[11] == 0 for r in two)
    na = [r for r in data["data"] if r[9] == 2]
    assert len(na) == 1 and na[0][4] == round(float(fl(10.136, 420.0)), 2) and na[0][12] == 1
    assert na[0][5] == round(float(fl(14.076, 420.0)), 2)
    assert na[0][4] <= na[0][5] and na[0][6] is None      # p90: fewer than 5 kept paths
    data = json.loads(str(s.query(
        "SELECT toUInt32(hour_utc) AS hour, source, spots, spots_bad, paths, paths_kept, "
        "paths_short, paths_long, paths_es FROM sigmondb_public.iono_source_hourly WHERE "
        "hour_utc >= %d AND hour_utc < %d FORMAT JSONCompact" % (a, b), "JSONCompact")))
    assert [m["name"] for m in data["meta"]] == ["hour", "source", "spots", "spots_bad",
                                                 "paths", "paths_kept", "paths_short",
                                                 "paths_long", "paths_es"]
    assert len(data["data"]) == 3 * 15
    assert [h4, "psk", 5, 0, 5, 3, 1, 0, 1] in data["data"]
    assert [DAY + 12 * H, "psk", 1, 0, 1, 1, 0, 0, 0] in data["data"]
    # no callsign or locator anywhere in what was written
    dump = q("SELECT * FROM sigmondb_public.iono_cell_hourly FORMAT TSV") + \
        q("SELECT * FROM sigmondb_public.iono_source_hourly FORMAT TSV")
    assert not any(c in dump for c in CALLS + LOCS + ("JO50", "EM11", "EN53", "W0AB"))
    # retention: a day past 365 goes
    s.query("INSERT INTO sigmondb_public.iono_cell_hourly VALUES (%d, 'psk', 0, 0, NULL, 1, 1, "
            "1, 1, 1, 1, 0, 0, 0, 0, 0, NULL, NULL, NULL, 0, 0, 0)" % (DAY - 400 * D))
    publish.replace_days(ch, "iono_cell_hourly", [], [], now=NOW,
                         schema=publish.SCHEMAS["iono_cell_hourly"])
    assert q("SELECT count() FROM sigmondb_public.iono_cell_hourly WHERE hour_utc < %d"
             % (DAY - 30 * D)) == "0"


def _ts3(sec):
    return datetime.fromtimestamp(sec, timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def test_chdb_codar_paths_from_sigmondb_into_both_tables(monkeypatch):
    s = _chdb()
    ch = _ChdbCh(s)
    monkeypatch.setattr(publish, "ChHttp", lambda *a, **k: ch)
    vf = "2026-11-01 00:00:00"
    s.query("INSERT INTO sigmondb.receiver (reporter_id, lat, lon, a_level, valid_from, "
            "version) VALUES " + ", ".join("('%s', %r, %r, 'A1', '%s', 1)" % (r, p[0], p[1], vf)
                                           for r, p in ST.items()))
    s.query("INSERT INTO sigmondb.transmitter (tx_id, kind, network, name, status, lat, lon, "
            "valid_from, version, source) VALUES " + ", ".join(
                "('%s', 'codar', 'hfrnet', '', 'active', %r, %r, '%s', 1, 'hfrnet')"
                % (t, p[0], p[1], vf) for t, p in RADARS.items()))
    s.query("INSERT INTO sigmondb.waveform (tx_id, valid_from, centre_hz, rate_hz_per_s) "
            "VALUES " + ", ".join("('%s', '%s', 4463000, -25733.913)" % (t, vf) for t in RADARS))
    g2, near, un = "4.4630 -25.73 two", "4.4630 -25.73 near", "4.4505 -25.73"
    att = [("hfrnet:R1", G, ["ST-A"]), ("hfrnet:R2", g2, ["ST-B"]),
           ("hfrnet:NEAR", near, ["ST-A"])]
    s.query("INSERT INTO sigmondb.attribution (run_at, run_id, window_from, window_to, "
            "group_key, mode_policy, tx_id, status, n_stations, reporter_ids, p_null) VALUES "
            + ", ".join("('%s', 'r1', '%s', '%s', '%s', 'default', '%s', 'named', 2, %s, 0.01)"
                        % (_ts(NOW - 600), _ts3(DAY - 20 * D), _ts3(NOW - 600), g, t, rids)
                        for t, g, rids in att))
    h4 = DAY + 4 * H
    arr = []

    def add(rid, group_key, n, centre=4463000, tx_id="", t0=None):
        # distinct times: FINAL merges rows that share the arrival's sort key
        t0 = h4 + 60 * (1 + len(arr)) if t0 is None else t0
        for k in range(n):
            arr.append("('%s', '%s', '%s', '%s', %d, -25733.913, %d, -90)" % (
                _ts3(t0 + 2 * k), rid, tx_id, group_key, centre, 1000 * k))
    add("ST-A", G, 6)                            # R1 <- ST-A, ~1,280 km
    add("ST-B", g2, 4)                           # R2 <- ST-B: distinct radar and station
    add("ST-A", near, 3)                         # ~600 km: short
    add("ST-A", un, 5)                           # unattributed: skipped and counted
    add("ST-C", G, 7)                            # inside a set-aside window: not read
    add("ST-A", "hfdl 8977", 2, centre=8977000, tx_id="hfdl:1")     # HFDL: not read
    add("ST-A", G, 9, centre=41340000)           # off HF: not read
    add("ST-A", G, 1, t0=h4 + H + 60)            # 05Z: not a completed hour at 05:25
    s.query("INSERT INTO sigmondb.arrival (time, reporter_id, tx_id, group_key, centre_hz, "
            "rate_hz_per_s, delay_ns, level_db) VALUES " + ", ".join(arr))
    s.query("INSERT INTO sigmondb.set_aside (scope, reporter_id, from_time, to_time, reason, "
            "set_by, set_at) VALUES ('codar', 'ST-C', '%s', '%s', 'test', 't', '%s')"
            % (_ts3(DAY), _ts3(DAY + D), _ts(DAY)))
    lines = []
    assert ic.run(_ChdbSrc(s), ["h"], "u", "p", now=NOW, since=DAY, out=lines.append) == []
    assert any("codar: skipped arrival rows: unattributed 5" in ln for ln in lines)
    q = lambda sql: str(s.query(sql, "TSV")).strip()   # noqa: E731
    assert q("SELECT spots, spots_bad, paths, paths_kept, paths_short, paths_long, paths_es "
             "FROM sigmondb_public.iono_source_hourly WHERE source = 'codar' AND hour_utc = %d"
             % h4) == "18\t5\t3\t2\t1\t0\t0"
    assert q("SELECT count(), sum(spots) FROM sigmondb_public.iono_source_hourly WHERE "
             "source = 'codar'") == "5\t18"        # 00-04Z, a row for every hour
    fa = ic.curved_floor(4.463, ic.gc_dist_km(RADARS["hfrnet:R1"], _g6(ST["ST-A"])), 300)[0]
    fb = ic.curved_floor(4.463, ic.gc_dist_km(RADARS["hfrnet:R2"], _g6(ST["ST-B"])), 300)[0]
    (row,) = [ln.split("\t") for ln in q(
        "SELECT round(floor_mhz, 4), round(floor_max_mhz, 4), floor_p90_mhz IS NULL, f_mhz, "
        "paths, spots, es_paths FROM sigmondb_public.iono_cell_hourly WHERE source = 'codar'"
    ).splitlines()]
    assert float(row[0]) == pytest.approx(min(fa, fb), abs=1e-4)
    assert float(row[1]) == pytest.approx(max(fa, fb), abs=1e-4)
    assert row[2:] == ["1", "4.463", "2", "10", "0"]
    # the page's cell query reads wspr and psk only, unchanged: no codar row reaches it
    assert q("SELECT count() FROM sigmondb_public.iono_cell_hourly WHERE hour_utc >= %d AND "
             "hour_utc < %d AND source IN ('wspr', 'psk')" % (DAY, DAY + D)) == "0"
    # nothing names a station, a radar or a square
    dump = q("SELECT * FROM sigmondb_public.iono_cell_hourly FORMAT TSV") + \
        q("SELECT * FROM sigmondb_public.iono_source_hourly FORMAT TSV")
    assert not any(x in dump for x in list(ST) + list(RADARS) + ["hfrnet", "EN", "EM"])


def test_a_failed_source_read_writes_nothing_for_that_day(monkeypatch):
    class Bad:
        def run(self, sql):
            raise publish.PublishError("HTTP 500 pw-x boom")

        def stream(self, sql):
            raise publish.PublishError("HTTP 500 pw-x boom")

        def scrub(self, t):
            return t.replace("pw-x", "***")

    class Host:
        def __init__(self):
            self.log = []

        def run(self, sql, data=None):
            self.log.append(sql)
            return ""

        def scrub(self, t):
            return t
    host = Host()
    monkeypatch.setattr(publish, "ChHttp", lambda *a, **k: host)
    lines = []
    fails = ic.run(Bad(), ["h"], "u", "p", now=NOW, out=lines.append)
    assert [f[:2] for f in fails] == [("source", "2026-11-30"), ("source", "2026-12-01"),
                                      ("source", "iono_bandclock_hourly")]
    assert all("pw-x" not in f[2] for f in fails)
    # migrate creates the band clocks' table where it is missing, empty, and adds its later
    # columns IF NOT EXISTS (no-ops on a fresh table); nothing else changes
    made = [s for s in host.log if s.startswith(("INSERT", "ALTER", "CREATE", "DROP"))]
    assert made == [publish._history_create_sql(
        "iono_bandclock_hourly", "iono_bandclock_hourly",
        publish.SCHEMAS["iono_bandclock_hourly"], if_not_exists=True)] + ic.migrate_sql(
        "iono_bandclock_hourly")


# --- ceilings (WSPR misses) ------------------------------------------------------------------

NIGHT = DAY + 4 * H            # 04Z on 1 Dec: night over the Americas
EAST_US = (38.0, -80.0)        # the sun ~150 deg from overhead at 04Z


def _meridian(d_km, at):
    """Two ends d_km apart along at's meridian, the midpoint at `at`."""
    half = d_km / ic.R_E * 180 / math.pi / 2
    return (at[0] - half, at[1]), (at[0] + half, at[1])


def _miss(d_km, f_khz=14097, at=EAST_US, tx=1, rx=2, n_hit=0, n_noise=1, n_spot=0):
    a, b = _meridian(d_km, at)
    return (a[0], a[1], b[0], b[1], f_khz, n_hit, n_noise, n_spot, tx, rx)


def _marr(*rows):
    return np.array(list(rows), dtype=ic.MISS_DTYPE)


def _kept(*rows, hour=NIGHT, h=300.0):
    pts, counts = ic.miss_points(_marr(*rows), np.full(ic.N_CELLS, h), hour)
    return pts, counts


def test_the_sun_s_zenith_and_the_band_rule():
    # 21 Dec 2026, 12:00Z: the sun stands over about 23.4 S, near the Greenwich meridian
    t = 1_797_854_400
    assert datetime.fromtimestamp(t, timezone.utc).strftime("%m-%d %H") == "12-21 12"
    z = ic.solar_zenith_v(np.array([t, t]), np.array([-23.43, 66.57]), np.array([-0.4, -0.4]))
    assert z[0] < 0.5 and z[1] == pytest.approx(90.0, abs=0.6)
    assert ic.ceil_min_mhz_v([0.0, 49.99, 50.0, 89.99, 90.0, 150.0]).tolist() == [
        24.0, 24.0, 18.0, 18.0, 10.0, 10.0]


def test_a_miss_without_proof_of_listening_never_makes_a_ceiling():
    # mutation-style: every row passes every other rule; only the proof varies
    good = dict(n_hit=0)
    rows = [_miss(1500.0 + 10 * k, tx=k, rx=100 + k, n_noise=0, n_spot=sp, **good)
            for k, sp in enumerate([0, 1, 2] * 10)]
    pts, counts = _kept(*rows)
    assert len(pts["cell"]) == 0 and counts == {"miss_pairs": 0, "miss_kept": 0}
    acc = ic.HourCells()
    acc.add_misses(pts, counts)
    assert acc.ceilings() == {} and acc.rows(NIGHT, "wspr", NOW) == []
    # the same rows with proof: one noise slot, or three spot slots, each make a miss count
    for proof in (dict(n_noise=1, n_spot=0), dict(n_noise=0, n_spot=3),
                  dict(n_noise=5, n_spot=5)):
        rows = [_miss(1500.0 + 10 * k, tx=k, rx=100 + k, **proof) for k in range(30)]
        pts, counts = _kept(*rows)
        assert counts == {"miss_pairs": 30, "miss_kept": 30}
    # thresholds lowered to nothing would let them through: the rule, not the data, held
    rows = [_miss(1500.0 + 10 * k, tx=k, rx=100 + k, n_noise=0, n_spot=2) for k in range(30)]
    assert _kept(*rows)[1]["miss_kept"] == 0
    old = ic.MISS_MIN_SPOT_SLOTS
    try:
        ic.MISS_MIN_SPOT_SLOTS = 2
        assert _kept(*rows)[1]["miss_kept"] == 30
    finally:
        ic.MISS_MIN_SPOT_SLOTS = old


def test_a_pair_heard_in_any_slot_makes_no_ceiling():
    rows = [_miss(1500.0, tx=k, rx=100 + k, n_hit=1, n_noise=9) for k in range(30)]
    pts, counts = _kept(*rows)
    assert len(pts["cell"]) == 0 and counts["miss_pairs"] == 0


def test_misses_must_be_one_hop_above_the_horizon():
    rows = [_miss(999.0), _miss(1001.0, tx=3, rx=4), _miss(3499.0, tx=5, rx=6),
            _miss(3501.0, tx=7, rx=8), _miss(6000.0, tx=9, rx=10)]
    pts, counts = _kept(*rows)
    assert counts["miss_pairs"] == 2 and sorted(np.round(pts["hop"]).tolist()) == [1001, 3499]
    # at 150 km a 3,400 km hop has no ray above the horizon: clamped, so no ceiling
    pts, counts = _kept(_miss(3400.0), h=150.0)
    assert counts == {"miss_pairs": 1, "miss_kept": 0}


def test_the_skip_zone_a_miss_longer_than_a_heard_path_on_its_band_does_not_count():
    heard = _miss(1800.0, tx=50, rx=51, n_hit=2, n_noise=0)
    short, long_ = _miss(1500.0, tx=1, rx=2), _miss(2100.0, tx=3, rx=4)
    pts, counts = _kept(heard, short, long_)
    assert counts == {"miss_pairs": 2, "miss_kept": 1}
    assert pts["hop"].round().tolist() == [1500.0]
    # a path heard on another band does not shield the band's misses
    other = _miss(1200.0, f_khz=10140, tx=50, rx=51, n_hit=2, n_noise=0)
    assert _kept(other, short, long_)[1]["miss_kept"] == 2
    # nor does one heard in another cell
    far = _miss(1200.0, at=(20.0, -150.0), tx=50, rx=51, n_hit=2, n_noise=0)
    assert _kept(far, short, long_)[1]["miss_kept"] == 2


def test_the_band_rule_by_day_and_by_night():
    noon = DAY + 17 * H          # 17Z: the sun ~60 deg from overhead over the eastern US
    z = ic.solar_zenith_v(np.array([noon + 1800.0]), np.array([EAST_US[0]]),
                          np.array([EAST_US[1]]))[0]
    assert 50 < z < 90
    rows = [_miss(1500.0, f_khz=f, tx=k, rx=100 + k)
            for k, f in enumerate((7040, 10140, 14097, 18106, 21096, 28126))]
    day = sorted(_kept(*rows, hour=noon)[0]["f"].tolist())
    night = sorted(_kept(*rows, hour=NIGHT)[0]["f"].tolist())
    assert day == [18.106, 21.096, 28.126]
    assert night == [10.14, 14.097, 18.106, 21.096, 28.126]


def test_ends_ceiling_walk_and_the_p10_threshold():
    assert ic.ends_ceiling([1.0, 2.0, 3.0], [1, 1, 1], [1, 2, 3]) == (None, None)
    assert ic.ends_ceiling([1.0, 2.0, 3.0, 4.0], [1, 2, 3, 3], [1, 1, 2, 3]) == (4.0, 3)
    assert ic.ends_ceiling([1.0, 2.0, 3.0], [1, 2, 3], [4, 5, 6]) == (3.0, 2)
    for n in (2, 19, 20, 31):
        rows = [_miss(1100.0 + 60 * k, f_khz=21096, tx=k % 7, rx=100 + k % 5)
                for k in range(n)]
        pts, counts = _kept(*rows)
        assert counts["miss_kept"] == n
        acc = ic.HourCells()
        acc.add_misses(pts, counts)
        (row,) = acc.rows(NIGHT, "wspr", NOW)
        c = np.sort(pts["ceiling"])
        assert row["misses"] == n and row["paths"] == 0 and row["floor_mhz"] is None
        assert row["ceiling_min_mhz"] == round(float(c[0]), 4)
        if n < 3:
            assert row["ceiling_mhz"] is None
        else:
            assert row["ceiling_mhz"] == round(float(c[2]), 4)
            assert row["ceil_hop_km"] == pytest.approx(1100.0 + 60 * (n - 1) - 60 * 2, abs=0.2)
        if n < 20:
            assert row["ceiling_p10_mhz"] is None
        else:
            # the 10th percentile, raised to the strict ceiling where that sits higher
            assert row["ceiling_p10_mhz"] == pytest.approx(
                max(float(np.percentile(c, 10)), float(c[2])), abs=1e-4)
        # the row sits at the misses' bounces, in the eastern US cell
        assert ic.cell_of(row["lat"], row["lon"]) == ic.cell_of(*EAST_US)


def test_a_cell_with_floors_and_ceilings_and_psk_without():
    hours = np.full(ic.N_CELLS, 300.0)
    floors = []
    for k in range(6):
        a, b = _meridian(1500.0, (37.0, -88.0))
        floors.append((a[0], a[1], b[0], b[1], 7040, 1, k, 10 + k))
    acc = ic.cells_for_hour([_arr(*floors)], hours)
    rows = [_miss(1200.0 + 10 * k, f_khz=14097, at=(38.0, -88.0), tx=20 + k, rx=40 + k)
            for k in range(25)]
    acc.add_misses(*ic.miss_points(_marr(*rows), hours, NIGHT))
    (row,) = acc.rows(NIGHT, "wspr", NOW)
    assert row["paths"] == 6 and row["misses"] == 25
    assert row["floor_p90_mhz"] < min(row["ceiling_p10_mhz"], row["ceiling_mhz"])
    srow = ic.source_row(NIGHT, "wspr", (6, 0), dict(acc.counts, **acc.miss_counts), NOW)
    assert (srow["miss_pairs"], srow["miss_kept"]) == (25, 25)
    psk = ic.cells_for_hour([_arr(floors[0])], hours)
    (prow,) = psk.rows(NIGHT, "psk", NOW)
    assert prow["ceiling_mhz"] is None and prow["ceiling_p10_mhz"] is None
    assert prow["misses"] == 0 and prow["ceil_f_mhz"] == 0.0
    assert ic.source_row(NIGHT, "psk", (1, 0), psk.counts, NOW)["miss_pairs"] == 0


def _wd_spot(t, tx, rx, freq=14097050):
    return "('%s', 14, '%s', 'XX00', '%s', 'XX00', %d, -10, 'KIWI_0')" % (_ts(t), rx, tx, freq)


def _noise(t, site, band="20"):
    return "('%s', '%s', 'KIWI_0', 'XX00', '%s', -120, -70, 0, 0)" % (_ts(t), site, band)


def test_chdb_miss_query_proof_of_listening_and_the_heard_slots():
    s = _chdb()
    h = NIGHT
    t1, t2, t3 = h + 120, h + 240, h + 360
    TXP, NEAR1, NEAR2 = (38.0, -90.0), (38.0, -88.0), (38.0, -89.0)
    A, B, C, D, E, F = (40.0, -75.0), (40.0, -74.0), (41.0, -75.0), (39.0, -75.0), \
        (42.0, -76.0), (39.0, -76.0)
    rows = []
    # the transmitter K0TX: on the air in slots 1-3 (two receivers each)
    for t in (t1, t2, t3):
        rows += [_wspr(t, tx="K0TX", rx="W9NEAR", tx_ll=TXP, rx_ll=NEAR1, tx_loc="EM18",
                       rx_loc="EM28"),
                 _wspr(t, tx="K0TX", rx="W9NEAR2", tx_ll=TXP, rx_ll=NEAR2, tx_loc="EM18",
                       rx_loc="EM28")]
    # RXA heard others in slots 1-3: spot proof, 3 slots
    # RXB heard others in slots 1-2 only: 2 slots, not enough alone
    # RXC decoded nothing but logged noise on 20 m in slot 2: noise proof
    # RXD logged noise on 40 m only: no proof on 20 m
    # RXE logged noise in slots 1-3 and heard K0TX in slot 3 (on wsprdaemon.spots only):
    # heard, so never a miss
    # RXF heard others in slots 4-6, when K0TX was silent: no overlap
    for t in (t1, t2, t3):
        rows.append(_wspr(t, tx="G0OTH", rx="RXA", tx_ll=(51.0, 0.0), rx_ll=A, tx_loc="IO91",
                          rx_loc="FN20"))
    for t in (t1, t2):
        rows.append(_wspr(t, tx="G0OTH", rx="RXB", tx_ll=(51.0, 0.0), rx_ll=B, tx_loc="IO91",
                          rx_loc="FN20"))
    for rx, ll in (("RXC", C), ("RXD", D), ("RXE", E)):   # positions from a spot on 30 m
        rows.append(_wspr(h + 1200, tx="G0OTH", rx=rx, tx_ll=(51.0, 0.0), rx_ll=ll,
                          tx_loc="IO91", rx_loc="FN21", freq=10140100, band=10))
    for t in (h + 480, h + 600, h + 720):
        rows.append(_wspr(t, tx="G0OTH", rx="RXF", tx_ll=(51.0, 0.0), rx_ll=F, tx_loc="IO91",
                          rx_loc="FN29"))
    s.query("INSERT INTO wspr.rx VALUES " + ", ".join(rows))
    s.query("INSERT INTO wsprdaemon.noise VALUES " + ", ".join([
        _noise(t2, "rxc"), _noise(t1, "RXD", "40"), _noise(t2, "RXD", "40"),
        _noise(h - 120, "RXC"), _noise(h + H, "RXC"),        # outside the hour: ignored
        _noise(t1, "RXE"), _noise(t2, "RXE"), _noise(t3, "RXE")]))
    s.query("INSERT INTO wsprdaemon.spots %s VALUES " % WD_SPOTS_COLS +
            _wd_spot(t3, "K0TX", "RXE"))
    got = ic.read_misses(_ChdbSrc(s), h)
    rb = b"".join(s.query(f(h, h + H), "RowBinary").bytes()
                  for f in (ic.miss_heard_sql, ic.miss_wd_sql, ic.miss_noise_sql))
    by_rx = {}
    for r in got:
        d = ic.gc_dist_km(TXP, (float(r["rx_lat"]), float(r["rx_lon"])))
        by_rx[round(float(r["rx_lat"]), 1), round(float(r["rx_lon"]), 1)] = (
            int(r["n_hit"]), int(r["n_noise"]), int(r["n_spot"]), int(r["khz"]), round(d))
    assert by_rx[A][:3] == (0, 0, 3) and by_rx[A][3] == 14097
    assert by_rx[B][:3] == (0, 0, 2)
    assert by_rx[C][:3] == (0, 1, 0)        # noise in slot 2 (site names compare in upper case)
    assert by_rx[E][:3] == (1, 2, 0)        # heard in slot 3: missed in 1-2, but heard
    assert D not in by_rx and F not in by_rx
    assert NEAR1 not in by_rx and NEAR2 not in by_rx     # under 900 km
    pts, counts = ic.miss_points(got, np.full(ic.N_CELLS, 300.0), h)
    assert counts["miss_pairs"] == 2       # A (3 spot slots) and C (1 noise slot); B too few
    # no callsign, locator or site in what the query returns
    assert not any(c.encode() in rb for c in ("K0TX", "RXA", "RXC", "EM18", "FN20", "rxc"))


def test_miss_pairs_matches_one_slow_reference():
    # random hours of decodes, wsprdaemon decodes and noise; the vectorised pairing must equal a
    # plain loop over every (band, transmitter, receiver) written from the rules
    rng = random.Random(7)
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
    noise.append((14, 0b111, 999))        # a site with no position: dropped
    H_ = np.array(heard, dtype=ic.MISS_HEARD_DTYPE)
    got = ic.miss_pairs(H_, np.array(wd, dtype=ic.MISS_WD_DTYPE),
                        np.array(noise, dtype=ic.MISS_NOISE_DTYPE))
    pos = {}
    for r in heard:
        pos.setdefault(("t", r[7]), (r[0], r[1]))
        pos.setdefault(("r", r[8]), (r[2], r[3]))
    want = set()
    for band in (7, 14):
        hm = {}
        for r in heard:
            if r[5] == band:
                hm[(r[7], r[8])] = hm.get((r[7], r[8]), 0) | r[6]
        for w in wd:
            if w[0] == band:
                hm[(w[2], w[3])] = hm.get((w[2], w[3]), 0) | w[1]
        on = {}
        for t in {r[7] for r in heard if r[5] == band}:
            m = 0
            for k in range(30):
                if sum(1 for r in heard if r[5] == band and r[7] == t and (r[6] >> k) & 1) >= 2:
                    m |= 1 << k
            on[t] = m
        dec = {}
        for r in heard:
            if r[5] == band:
                dec[r[8]] = dec.get(r[8], 0) | r[6]
        nz = {}
        for n in noise:
            if n[0] == band and ("r", n[2]) in pos:
                nz[n[2]] = nz.get(n[2], 0) | n[1]
        for t, tm in on.items():
            if not tm:
                continue
            for r in set(dec) | set(nz):
                d = ic.gc_dist_km(pos[("t", t)], pos[("r", r)])
                if t == r or not (ic.MIN_PATH_KM <= d <= ic.SINGLE_HOP_MAX_KM):
                    continue
                h = hm.get((t, r), 0)
                nh = bin(h).count("1")
                nn = bin(tm & nz.get(r, 0) & ~h & 0xFFFFFFFF).count("1")
                ns = bin(tm & dec.get(r, 0) & ~h & 0xFFFFFFFF).count("1")
                if nh or nn or ns:
                    want.add((round(pos[("t", t)][0], 3), round(pos[("r", r)][0], 3), nh, nn, ns))
    have = {(round(float(r["tx_lat"]), 3), round(float(r["rx_lat"]), 3), int(r["n_hit"]),
             int(r["n_noise"]), int(r["n_spot"])) for r in got}
    assert len(want) > 50 and have == want


def test_migrate_adds_the_columns_to_a_live_table_and_replace_days_still_swaps():
    s = _chdb()
    ch = _ChdbCh(s)
    old_cells = [c for c in publish.SCHEMAS["iono_cell_hourly"]
                 if c[0] not in ic.ADDED_COLUMNS["iono_cell_hourly"]]
    old_src = [c for c in publish.SCHEMAS["iono_source_hourly"]
               if c[0] not in ic.ADDED_COLUMNS["iono_source_hourly"]]
    for t, sch in (("iono_cell_hourly", old_cells), ("iono_source_hourly", old_src)):
        s.query(publish._history_create_sql(t, t, sch))
    s.query("INSERT INTO sigmondb_public.iono_cell_hourly VALUES (%d, 'wspr', 37.5, -87.5, 3, "
            "4, 3.5, 7.04, 1500, 6, 6, 0, 0, 37.6, -87.4, %d)" % (DAY, NOW))
    s.query("INSERT INTO sigmondb_public.iono_source_hourly VALUES (%d, 'wspr', 6, 0, 6, 6, 0, "
            "0, 0, %d)" % (DAY, NOW))
    for _ in range(2):          # IF NOT EXISTS: a second run changes nothing
        ic.migrate(ch)
    q = lambda sql: str(s.query(sql, "TSV")).strip()   # noqa: E731
    assert q("SELECT ceiling_mhz IS NULL, ceiling_p10_mhz IS NULL, ceil_f_mhz, misses FROM "
             "sigmondb_public.iono_cell_hourly") == "1\t1\t0\t0"
    assert q("SELECT miss_pairs, miss_kept FROM sigmondb_public.iono_source_hourly") == "0\t0"
    cols = q("SELECT name FROM system.columns WHERE database = 'sigmondb_public' AND table = "
             "'iono_cell_hourly' ORDER BY position").split("\n")
    assert cols == [c for c, _ in publish.SCHEMAS["iono_cell_hourly"]]
    # the swap from a stage made with the full schema works on the migrated table
    row = {c: 0 for c, _ in publish.SCHEMAS["iono_cell_hourly"]}
    row.update(hour_utc=DAY + H, source="wspr", ceiling_mhz=4.5, ceiling_p10_mhz=None,
               ceiling_min_mhz=4.0, floor_mhz=None, floor_max_mhz=None, floor_p90_mhz=None,
               misses=21)
    kept = ic.read_stored(ch, "iono_cell_hourly", DAY, [DAY])
    assert len(kept) == 1 and kept[0]["ceiling_mhz"] is None
    publish.replace_days(ch, "iono_cell_hourly", kept + [row], [DAY], now=NOW)
    assert q("SELECT toUInt32(hour_utc), ceiling_mhz, misses FROM "
             "sigmondb_public.iono_cell_hourly ORDER BY 1") == "%d\t\\N\t0\n%d\t4.5\t21" % (
        DAY, DAY + H)
    # on a host where the tables do not exist yet, migrate adds no column; it creates only
    # the band clocks' table, empty
    s.query("DROP TABLE sigmondb_public.iono_cell_hourly")
    s.query("DROP TABLE sigmondb_public.iono_source_hourly")
    s.query("DROP TABLE IF EXISTS sigmondb_public.iono_bandclock_hourly")
    ic.migrate(ch)
    assert q("EXISTS TABLE sigmondb_public.iono_cell_hourly") == "0"
    assert q("SELECT count() FROM sigmondb_public.iono_bandclock_hourly") == "0"


def test_one_station_s_misses_cannot_pull_the_lead_ceiling_down():
    # 30 misses: 25 low ones all from one transmitter to one receiver's neighbours, 5 higher ones
    # from different stations; the 10th percentile alone would sit on the one transmitter's misses
    low = [_miss(3300.0 - k, f_khz=14097, tx=1, rx=100 + k % 2) for k in range(25)]
    high = [_miss(1500.0 + 10 * k, f_khz=14097, tx=10 + k, rx=200 + k) for k in range(5)]
    pts, counts = _kept(*(low + high))
    acc = ic.HourCells()
    acc.add_misses(pts, counts)
    (row,) = acc.rows(NIGHT, "wspr", NOW)
    c = np.sort(pts["ceiling"])
    assert row["ceiling_p10_mhz"] > float(np.percentile(c, 10)) + 0.5
    assert row["ceiling_p10_mhz"] == row["ceiling_mhz"]


def test_build_hours_codar_with_a_listen_dict(monkeypatch):
    # The hourly run passes listen={} (band clocks) and SOURCES ends with codar, whose
    # cells come from cells_for_hour, not build_hour.  On wd30, 2026-12-21 21:25Z:
    # "'HourCells' object has no attribute 'listen'" and the whole day went unwritten.
    monkeypatch.setattr(ic, "read_codar", lambda src, a, b, now: ({}, {}, {}, None))
    h = 1_766_350_800  # 2026-12-21T21:00Z, a whole hour
    listen = {}
    cells, srows = ic.build_hours(None, [h], {}, built_at=h, sources=("codar",),
                                  out=lambda *a: None, listen=listen)
    assert cells == []
    assert [r["source"] for r in srows] == ["codar"]
    assert listen == {}
