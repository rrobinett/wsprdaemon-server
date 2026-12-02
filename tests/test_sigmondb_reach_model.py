"""sigmondb reach: IRI's MUF over the view-from-here bins (sigmondb/reach_model.py)."""
from sigmondb import iono_cells as ic
from sigmondb import reach, reach_model as rm

STN = reach.Station("T1", "EN34aa", 44.5, -93.0, "", "", ())


def test_one_hop_muf_matches_hand_calculation():
    m = rm.path_muf((40, -95), (40, -60), 3000.0, lambda c: 7.0, lambda c: 300.0)
    assert abs(m - 7.0 / ic.curved_floor(1.0, 3000.0, 300.0)[0]) < 1e-6


def test_hops_split_equally():
    h = rm.hops((0, 0), (0, 80), 9000.0)
    assert len(h) == 3 and all(abs(x[1] - 3000.0) < 1e-9 for x in h)
    assert abs(h[0][0][1] - ic.gc_point((0, 0), (0, 80), 1 / 6)[1]) < 1e-9


def test_long_path_takes_its_weakest_hop():
    a, b, d = (0.0, 0.0), (0.0, 80.0), 9000.0
    weak = ic.cell_of(*rm.hops(a, b, d)[1][0])
    m = rm.path_muf(a, b, d, lambda c: 4.0 if c == weak else 9.0, lambda c: 300.0)
    assert abs(m - 4.0 / ic.curved_floor(1.0, 3000.0, 300.0)[0]) < 1e-6


def test_missing_model_cell_gives_none():
    assert rm.path_muf((40, -95), (40, -60), 3000.0, lambda c: None, lambda c: 300.0) is None


def test_bad_height_falls_back_to_assumed():
    m = rm.path_muf((40, -95), (40, -60), 3000.0, lambda c: 7.0, lambda c: None)
    assert abs(m - 7.0 / ic.curved_floor(1.0, 3000.0, ic.H_ASSUMED_KM)[0]) < 1e-6


def test_corrected_clamps_into_the_bracket():
    assert rm.corrected_fof2(6.0, 7.0, None) == 7.0
    assert rm.corrected_fof2(9.0, None, 8.0) == 8.0
    assert rm.corrected_fof2(7.5, 7.0, 8.0) == 7.5
    assert rm.corrected_fof2(7.5, 8.0, 7.0) == 7.5


def test_lead_bracket_takes_highest_floor_lowest_ceiling():
    rows = [{"cell": 5, "floor_p90_mhz": 4.0, "ceiling_p10_mhz": 9.0},
            {"cell": 5, "floor_p90_mhz": 6.0, "ceiling_p10_mhz": 7.0},
            {"cell": 6, "floor_p90_mhz": None, "ceiling_p10_mhz": None}]
    assert rm.lead_bracket(rows) == {5: (6.0, 7.0), 6: (None, None)}


def test_model_rows_cover_every_bin_twice():
    rows = rm.model_rows(STN, lambda c: 7.0, lambda c: 300.0, {})
    assert len(rows) == 2 * 36 * 32
    assert {r["band"] for r in rows} == {0} and {r["model"] for r in rows} == {"iri", "iri_corrected"}
    assert set(rows[0]) == set(rm.MODEL_COLUMNS) and rows[0]["station"] == "T1"
    assert all(r["muf_mhz"] is not None for r in rows)
    # no bracket: corrected equals plain
    assert [r["muf_mhz"] for r in rows[:1152]] == [r["muf_mhz"] for r in rows[1152:]]


def test_bracket_lifts_corrected_only():
    class All(dict):
        def get(self, k, d=None):
            return (20.0, None)
    rows = rm.model_rows(STN, lambda c: 5.0, lambda c: 300.0, All())
    plain = [r["muf_mhz"] for r in rows if r["model"] == "iri"]
    corr = [r["muf_mhz"] for r in rows if r["model"] == "iri_corrected"]
    assert all(c > p for p, c in zip(plain, corr))


def test_hour_without_model_gives_no_rows():
    assert rm.model_rows(STN, lambda c: None, lambda c: None, {}) == []
