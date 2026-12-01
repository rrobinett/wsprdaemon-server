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


def make_cases(seed=20261201):
    """The cases fixtures/iono_cells_parity.json was made from (rebuild: see _regenerate)."""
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
    return {"floor": floor, "dist": dist, "point": point, "cell": cell, "cps": cps,
            "model": {"hour": DAY + 5 * H, "rows": model_rows},
            "hour": {"rows": rows, "heights": heights, "hour": DAY + 5 * H}}


def _ask_node(cases):
    p = subprocess.run(["node", PARITY_JS, LOGIC_JS], input=json.dumps(cases).encode(),
                       capture_output=True, check=True, timeout=120)
    return json.loads(p.stdout)


def _regenerate():   # python -c "from tests.test_sigmondb_iono_cells import _regenerate as r; r()"
    cases = make_cases()
    with open(PARITY_JSON, "w") as f:
        json.dump({"logic_js": "tasks/iono-map/live/logic.js", "cases": cases,
                   "answers": _ask_node(cases)}, f, separators=(",", ":"))
        f.write("\n")


@pytest.fixture(scope="module")
def parity():
    with open(PARITY_JSON) as f:
        return json.load(f)


def _close(a, b):
    return abs(a - b) <= TOL


def test_the_three_worked_floors():
    for (f, d, h), want, clamped in (((8.912, 1673, 300), 3.49, False),
                                     ((8.912, 3000, 300), 2.72, False),
                                     ((6.661, 4000, 300), 1.98, True)):
        got, c = ic.curved_floor(f, d, h)
        assert round(got, 2) == want and c is clamped


def test_fixture_cases_are_the_generator_s(parity):
    assert parity["cases"] == json.loads(json.dumps(make_cases()))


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


def test_control_point_parity_one_hop_and_two(parity):
    for (a, b), want in zip(parity["cases"]["cps"], parity["answers"]["cps"]):
        got = ic.control_points(a, b, ic.gc_dist_km(a, b))
        assert len(got) == len(want)
        for ((la, lo), hop), (wla, wlo, whop) in zip(got, want):
            assert _close(la, wla) and _close(lo, wlo) and _close(hop, whop)
    assert [len(w) for w in parity["answers"]["cps"][:4]] == [0, 1, 2, 0]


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
        a[k] = (r["tx_lat"], r["tx_lon"], r["rx_lat"], r["rx_lon"], r["freq_hz"] // 1000, r["n"])
    return a


def _heights(hmap):
    h = np.full(ic.N_CELLS, ic.H_ASSUMED_KM)
    for c, v in hmap.items():
        h[int(c)] = v
    return h


@pytest.mark.parametrize("chunk", [1000, 37, 1])
def test_an_hour_s_cells_match_cells_for_hour(parity, chunk):
    hc = parity["cases"]["hour"]
    arr = _paths_array(hc["rows"])
    acc = ic.cells_for_hour((arr[k:k + chunk] for k in range(0, len(arr), chunk)),
                            _heights(hc["heights"]))
    want = parity["answers"]["hour"]
    assert acc.counts["short"] == want["dropped"]["short"]
    assert acc.counts["long"] == want["dropped"]["long"]
    assert acc.counts["paths"] == len(hc["rows"])
    rows = acc.rows(hc["hour"], "wspr", NOW)
    assert len(rows) == len(want["cells"]) > 50
    for row, (cell, floor, f, paths, heard, clamped, lat, lon) in zip(rows, want["cells"]):
        assert ic.cell_of(row["cell_lat"], row["cell_lon"]) == cell
        assert _close(acc.floor[cell], floor) and _close(acc.f[cell], f)
        assert (row["paths"], row["spots"], row["clamped"]) == (paths, heard, clamped)
        assert row["lat"] == round(lat, 1)
        assert row["lon"] == (-180.0 if round(lon, 1) >= 180 else round(lon, 1))
    assert any(r["paths"] > 3 for r in rows) and any(r["clamped"] for r in rows)


def test_parity_live_against_logic_js(parity):
    if not shutil.which("node") or not os.path.exists(LOGIC_JS):
        pytest.skip("node or logic.js not at hand")
    assert _ask_node(parity["cases"]) == parity["answers"]


# --- cuts, hops and cells -------------------------------------------------------------------

def _along_equator(d_km):
    return (0.0, 0.0), (0.0, d_km / ic.R_E * 180 / math.pi)


def _one(d_km, f_khz=14097, n=1, at=(0.0, 0.0)):
    a, b = _along_equator(d_km)
    return (at[0] + a[0], at[1] + a[1], at[0] + b[0], at[1] + b[1], f_khz, n)


def _arr(*paths):
    return np.array(list(paths), dtype=ic.PATH_DTYPE)


def test_the_500_and_8000_km_cuts_and_the_hop_switch_at_3500():
    pts, counts = ic.path_points(_arr(_one(499.0), _one(501.0), _one(3499.0), _one(3501.0),
                                      _one(7999.0), _one(8001.0)), np.full(ic.N_CELLS, 300.0))
    assert counts == {"paths": 6, "short": 1, "long": 1}
    # 501 and 3499 km: one point each, hop = length; 3501 and 7999: two each, hop 4000
    hops = sorted(pts["hop"].tolist())
    assert len(hops) == 6
    assert hops[0] == pytest.approx(501.0, abs=0.05) and hops[1] == pytest.approx(3499.0, abs=0.05)
    assert hops[2:] == [4000.0] * 4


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


def test_the_highest_floor_wins_with_its_frequency_and_hop():
    paths = _arr(_one(1000.0, f_khz=7040), _one(1000.0, f_khz=14097), _one(1000.0, f_khz=3570))
    acc = ic.cells_for_hour([paths[:1], paths[1:]], np.full(ic.N_CELLS, 300.0))
    (row,) = acc.rows(DAY, "wspr", NOW)
    assert row["f_mhz"] == 14.097 and row["paths"] == 3
    assert row["floor_mhz"] == round(ic.curved_floor(14.097, 1000.0, 300.0)[0], 4)
    assert row["hop_km"] == pytest.approx(1000.0, abs=0.05)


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
    a = _arr(*[_one(1000.0 + k) for k in range(10)])
    b = a.tobytes()
    out = list(ic.chunks_of([b[:7], b[7:100], b[100:]], chunk_paths=4))
    assert [len(x) for x in out] == [4, 4, 2]
    assert np.concatenate(out).tobytes() == b
    with pytest.raises(ic.IonoCellsError):
        list(ic.chunks_of([b[:-3]], chunk_paths=4))


# --- the contract ---------------------------------------------------------------------------

def test_the_tables_carry_the_contract_and_nothing_that_identifies():
    assert publish.SCHEMAS["iono_cell_hourly"] == [
        ("hour_utc", "DateTime('UTC')"), ("source", "LowCardinality(String)"),
        ("cell_lat", "Float32"), ("cell_lon", "Float32"), ("floor_mhz", "Float32"),
        ("f_mhz", "Float32"), ("hop_km", "Float32"), ("paths", "UInt32"), ("spots", "UInt32"),
        ("clamped", "UInt32"), ("lat", "Float32"), ("lon", "Float32"),
        ("built_at_utc", "DateTime('UTC')")]
    assert publish.SCHEMAS["iono_source_hourly"] == [
        ("hour_utc", "DateTime('UTC')"), ("source", "LowCardinality(String)"),
        ("spots", "UInt32"), ("paths", "UInt32"), ("kept", "UInt32"),
        ("dropped_short", "UInt32"), ("dropped_long", "UInt32"), ("dropped_bad", "UInt32"),
        ("built_at_utc", "DateTime('UTC')")]
    for t in ("iono_cell_hourly", "iono_source_hourly"):
        names = " ".join(c for c, _ in publish.SCHEMAS[t])
        assert not re.search(r"sign|call|loc|tx_|rx_|grid", names)
        assert t not in publish.ALL_TABLES
        ddl = publish._history_create_sql(t, t, publish.SCHEMAS[t])
        assert "PARTITION BY toDate(hour_utc) ORDER BY (source, hour_utc" in ddl
    acc = ic.cells_for_hour([_arr(_one(1000.0))], np.full(ic.N_CELLS, 300.0))
    (row,) = acc.rows(DAY, "wspr", NOW)
    assert list(row) == [c for c, _ in publish.SCHEMAS["iono_cell_hourly"]]
    srow = ic.source_row(DAY, "wspr", (5, 1), acc.counts, NOW)
    assert list(srow) == [c for c, _ in publish.SCHEMAS["iono_source_hourly"]]
    # the path query returns positions, kHz and counts only: no sign, no locator
    sel = ic.path_sql("psk", DAY, DAY + H).split(" FROM ")[0]
    assert "sign" not in sel and "_loc" not in sel


def test_queries_filter_on_time_first_modes_and_hf():
    for source in ic.SOURCES:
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


def test_public_web_may_read_the_tables():
    sql = re.sub(r"--[^\n]*", "", open(os.path.join(ROOT, "sigmondb", "sql",
                                                    "public_web_grants.sql")).read())
    granted = re.findall(r"GRANT SELECT ON (\S+) TO public_web;", sql)
    assert ic.DATABASE == "sigmondb_public" and "sigmondb_public.*" in granted


def test_window_is_the_previous_and_current_utc_day():
    w = ic.window(NOW)
    assert w["days"] == [DAY - D, DAY] and w["until"] == DAY + 5 * H
    assert ic.window(DAY + 25 * 60)["days"] == [DAY - D]
    assert ic.window(NOW, since=DAY - 10 * D)["days"][0] == DAY - 10 * D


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
EU = (52.0, 0.0)       # IO92-ish
NA = (40.0, -95.0)     # EM10-ish
FAR = (42.0, -85.0)    # ~860 km from NA


def _ts(sec):
    return datetime.fromtimestamp(sec, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _psk(t, mode="FT8", freq=14075500, tx="K0TX", rx="W9RX", tx_ll=NA, rx_ll=FAR,
         tx_loc="EM10", rx_loc="EN52", band=14):
    return ("('%s', %d, '%s', '%s', %s, %s, '%s', '%s', %s, %s, '%s', 0, 0, 0, %d, -5, 'v')"
            % (_ts(t), band, mode, rx, rx_ll[0], rx_ll[1], rx_loc, tx, tx_ll[0], tx_ll[1],
               tx_loc, freq))


_ID = [0]


def _wspr(t, freq=14097050, tx="DL1ABC", rx="G4XYZ", tx_ll=(50.0, 10.0), rx_ll=EU,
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


def _chdb():
    chdb_session = pytest.importorskip("chdb.session")
    s = chdb_session.Session()
    for db in ("pskreporter", "wspr", "sigmondb_public"):
        s.query("CREATE DATABASE IF NOT EXISTS %s" % db)
    for t, ddl in (("pskreporter.rx", PSK_DDL), ("wspr.rx", WSPR_DDL)):
        s.query("DROP TABLE IF EXISTS %s" % t)
        s.query(ddl)
    for t in ("iono_cell_hourly", "iono_source_hourly", "iono_model_hourly"):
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


def test_chdb_run_replaces_days_keeps_others_and_the_pages_queries_run(monkeypatch):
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
    s.query("INSERT INTO pskreporter.rx VALUES " + ", ".join([
        _psk(old + 100), _psk(DAY - D + 100), _psk(DAY + 4 * H + 100),
        _psk(DAY + 4 * H + 200, tx="DL1ABC", rx="W9RX", tx_ll=(50.0, 10.0), tx_loc="JO50",
             freq=21074000, band=21),                       # ~7,100 km: two control points
        _psk(DAY + 4 * H + 300, rx_ll=(40.5, -95.0), rx_loc="EM10")]))   # 56 km: short
    s.query("INSERT INTO wspr.rx VALUES " + _wspr(DAY + 4 * H + 100))
    lines = []
    src = _ChdbSrc(s)
    assert ic.run(src, ["h"], "u", "p", now=NOW, since=old, out=lines.append) == []
    q = lambda sql: str(s.query(sql, "TSV")).strip()   # noqa: E731
    assert q("SELECT toDate(hour_utc) AS d, source, count(), sum(paths) FROM "
             "sigmondb_public.iono_cell_hourly GROUP BY d, source ORDER BY d, source") == (
        "2026-11-26\tpsk\t1\t1\n2026-11-30\tpsk\t1\t1\n"
        "2026-12-01\tpsk\t3\t3\n2026-12-01\twspr\t1\t1")
    # one source row per hour per source: 5 days x 24 + 5 hours, x 2 sources
    assert q("SELECT count() FROM sigmondb_public.iono_source_hourly") == str(2 * (5 * 24 + 5))
    assert q("SELECT spots, paths, kept, dropped_short, dropped_long, dropped_bad FROM "
             "sigmondb_public.iono_source_hourly WHERE source = 'psk' AND hour_utc = %d"
             % (DAY + 4 * H)) == "3\t3\t2\t1\t0\t0"
    # the 04Z floors reflect at round(420.4) = 420 km; the 26 Nov one at 300
    hop = ic.gc_dist_km(NA, FAR)
    f420 = round(ic.curved_floor(14.076, hop, 420.0)[0], 4)
    f300 = round(ic.curved_floor(14.076, hop, 300.0)[0], 4)
    assert q("SELECT round(floor_mhz, 4) FROM sigmondb_public.iono_cell_hourly WHERE "
             "hour_utc = %d AND source = 'psk' AND f_mhz < 15" % (DAY + 4 * H)) == str(f420)
    assert q("SELECT round(floor_mhz, 4) FROM sigmondb_public.iono_cell_hourly WHERE "
             "hour_utc = %d" % (old + 0)) == str(f300)
    assert any("lacks" in ln for ln in lines)
    # a later run without the backfill: the old day stays, today does not double
    s.query("INSERT INTO pskreporter.rx VALUES " + _psk(DAY + 4 * H + 400, freq=7074000, band=7))
    s.query("ALTER TABLE pskreporter.rx DELETE WHERE time < '%s' SETTINGS mutations_sync = 2"
            % _ts(DAY - D))
    for _ in range(2):
        assert ic.run(src, ["h"], "u", "p", now=NOW, out=lambda x: None) == []
    assert q("SELECT toDate(hour_utc) AS d, count(), sum(paths) FROM "
             "sigmondb_public.iono_cell_hourly WHERE source = 'psk' GROUP BY d ORDER BY d") == (
        "2026-11-26\t1\t1\n2026-11-30\t1\t1\n2026-12-01\t3\t4")
    assert q("EXISTS TABLE sigmondb_public.iono_cell_hourly__stage") == "0"
    # the page's queries
    a, b = DAY, DAY + D
    data = json.loads(str(s.query(
        "SELECT toUInt32(hour_utc) AS hour, source, cell_lat, cell_lon, round(floor_mhz, 2) "
        "AS floor, round(f_mhz, 3) AS f, round(hop_km) AS hop, paths, spots, clamped, lat, lon "
        "FROM sigmondb_public.iono_cell_hourly WHERE hour_utc >= %d AND hour_utc < %d AND "
        "source IN ('wspr', 'psk') FORMAT JSONCompact" % (a, b), "JSONCompact")))
    assert [m["name"] for m in data["meta"]] == ["hour", "source", "cell_lat", "cell_lon",
                                                 "floor", "f", "hop", "paths", "spots",
                                                 "clamped", "lat", "lon"]
    assert len(data["data"]) == 4
    two = [r for r in data["data"] if r[5] == 21.074]
    # at 420 km a 4,000 km hop still has a ray above the horizon (at 300 km it would graze)
    assert len(two) == 2 and all(r[6] == 4000 and r[9] == 0 for r in two)
    data = json.loads(str(s.query(
        "SELECT toUInt32(hour_utc) AS hour, source, spots, paths, kept, dropped_short, "
        "dropped_long, dropped_bad FROM sigmondb_public.iono_source_hourly WHERE hour_utc >= "
        "%d AND hour_utc < %d FORMAT JSONCompact" % (a, b), "JSONCompact")))
    assert [m["name"] for m in data["meta"]] == ["hour", "source", "spots", "paths", "kept",
                                                 "dropped_short", "dropped_long", "dropped_bad"]
    assert len(data["data"]) == 2 * 5
    assert [DAY + 4 * H, "psk", 4, 4, 3, 1, 0, 0] in data["data"]
    # no callsign or locator anywhere in what was written
    dump = q("SELECT * FROM sigmondb_public.iono_cell_hourly FORMAT TSV") + \
        q("SELECT * FROM sigmondb_public.iono_source_hourly FORMAT TSV")
    assert not any(c in dump for c in CALLS + LOCS + ("JO50",))
    # retention: a day past 365 goes
    s.query("INSERT INTO sigmondb_public.iono_cell_hourly VALUES (%d, 'psk', 0, 0, 1, 1, 1, 1, "
            "1, 0, 0, 0, 0)" % (DAY - 400 * D))
    publish.replace_days(ch, "iono_cell_hourly", [], [], now=NOW,
                         schema=publish.SCHEMAS["iono_cell_hourly"])
    assert q("SELECT count() FROM sigmondb_public.iono_cell_hourly WHERE hour_utc < %d"
             % (DAY - 30 * D)) == "0"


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
    assert [f[:2] for f in fails] == [("source", "2026-11-30"), ("source", "2026-12-01")]
    assert all("pw-x" not in f[2] for f in fails)
    assert not any(s.startswith(("INSERT", "ALTER", "CREATE", "DROP")) for s in host.log)
