"""The receiver seed: typed grid6 centres for every reporter that sends arrivals."""
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sigmondb.receivers import grid_pos_sigma_m, grid_to_latlon, load_receivers  # noqa: E402

SEED = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                    "sigmondb", "seed", "receivers.toml")
ARRIVAL_REPORTERS = {
    "AB4EJ": "EM63fj", "AB4EJ-RX888": "EM63fj", "AC0G/B1B": "EM38ww", "AC0G/S": "EM38ww",
    "AC1SN": "FN42hn", "KJ6MKI": "CM88oi",
    "KPH2": "CM88mc", "N8UR-SIGMOND": "EM79vr", "W0WWV": "DN70mq",
    "W3USR/PENTHOUSE": "FN21ej", "KE9AEY": "EN53tj", "KV0S/B4": "EM38tv", "WW0WWV": "DN70mq",
    "WB7ABP": "CM88ok", "KFS/NW": "CM87tj", "KFS/SE": "CM87tj", "KFS/SW": "CM87tj",
    "KFS/OMNI": "CM87tj",
}


def _rows():
    return {r["reporter_id"]: r for r in load_receivers(SEED)}


def test_seed_parses_with_unique_reporters():
    rows = load_receivers(SEED)
    assert len({r["reporter_id"] for r in rows}) == len(rows)


def test_listed_reporters_are_grid_centres_with_typed_grid_sigma():
    rows = _rows()
    for rid, grid in ARRIVAL_REPORTERS.items():
        r = rows[rid]
        lat, lon = grid_to_latlon(grid)
        assert r["pos_source"] == "typed_grid"
        assert (r["lat"], r["lon"]) == (lat, lon)
        assert r["pos_sigma_m"] == grid_pos_sigma_m(grid)


def test_no_row_is_finer_than_grid6():
    text = open(SEED).read()
    grids = re.findall(r'^grid\s*=\s*"([^"]*)"', text, re.M)
    assert grids and all(len(g) == 6 for g in grids)
    for r in load_receivers(SEED):
        assert r["pos_source"] == "typed_grid"


def test_empty_radiod_ids_do_not_collide():
    ids = [r["radiod_id"] for r in load_receivers(SEED) if r["radiod_id"]]
    assert len(ids) == len(set(ids))


def test_transporters_get_no_row():
    assert not set(_rows()) & {"KFS-MAIN", "KFS/MAIN"}
