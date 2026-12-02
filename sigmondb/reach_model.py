"""IRI's MUF over every (bearing, distance) bin around a station, plain and corrected.

Pure functions.  The hourly job supplies fof2_at(cell) and hmF2 at(cell) (floats or None) and
the per-cell evidence bracket.  One MUF is the lowest, over the hops of a path, of
foF2 / curved_floor(1, hop, hmF2): the same secant law the cells' floors use.
"""
import math

from sigmondb import iono_cells as ic
from sigmondb import reach

MODEL_COLUMNS = ("station", "model", "kind", "band", "bearing_bin", "dist_bin", "muf_mhz",
                 "open", "reliability", "luf_mhz")
MODELS = ("iri", "iri_corrected")


def hops(a, b, d_km):
    """[((lat, lon), hop_km)]: n = ceil(d / 3500) equal hops, reflecting mid-hop."""
    n = max(1, math.ceil(d_km / ic.SINGLE_HOP_MAX_KM))
    return [(ic.gc_point(a, b, (2 * k - 1) / (2 * n)), d_km / n) for k in range(1, n + 1)]


def path_muf(a, b, d_km, fof2_at, hmf2_at):
    """The weakest hop's MUF; None when any reflection point has no model foF2."""
    best = None
    for pt, hop_km in hops(a, b, d_km):
        cell = ic.cell_of(*pt)
        f = fof2_at(cell)
        if f is None:
            return None
        m = f / ic.curved_floor(1.0, hop_km, ic.height_ok(hmf2_at(cell)))[0]
        best = m if best is None else min(best, m)
    return best


def corrected_fof2(iri, floor, ceiling):
    """IRI raised to the observed floor or lowered to the ceiling; a crossed bracket leaves it."""
    if floor is not None and ceiling is not None and ceiling < floor:
        return iri
    if floor is not None and iri < floor:
        return floor
    if ceiling is not None and iri > ceiling:
        return ceiling
    return iri


def lead_bracket(cell_rows):
    """{cell: (highest floor_p90_mhz, lowest ceiling_p10_mhz)} across sources."""
    out = {}
    for r in cell_rows:
        fl, ce = out.get(r["cell"], (None, None))
        f, c = r.get("floor_p90_mhz"), r.get("ceiling_p10_mhz")
        if f is not None and (fl is None or f > fl):
            fl = f
        if c is not None and (ce is None or c < ce):
            ce = c
        out[r["cell"]] = (fl, ce)
    return out


def _memo(fn):
    seen = {}

    def get(cell):
        if cell not in seen:
            seen[cell] = fn(cell)
        return seen[cell]
    return get


def model_rows(station, fof2_at, hmf2_at, bracket):
    """2 x 36 x 32 rows (iri, iri_corrected), band 0 (MUF only); [] when the hour has no model."""
    iri = _memo(fof2_at)
    hm = _memo(hmf2_at)

    def corrected(cell):
        f = iri(cell)
        if f is None:
            return None
        fl, ce = bracket.get(cell, (None, None))
        return corrected_fof2(f, fl, ce)

    a = (station.lat, station.lon)
    n_d = len(reach.DIST_EDGES_KM) - 1
    out = {m: [] for m in MODELS}
    for bb in range(reach.N_BEARINGS):
        for db in range(n_d):
            b = reach.bin_centre(a[0], a[1], bb, db)
            d = ic.gc_dist_km(a, b)
            for m, fn in (("iri", iri), ("iri_corrected", corrected)):
                out[m].append({"station": station.station, "model": m, "kind": "any", "band": 0,
                               "bearing_bin": bb, "dist_bin": db,
                               "muf_mhz": path_muf(a, b, d, fn, hm),
                               "open": None, "reliability": None, "luf_mhz": None})
    if all(r["muf_mhz"] is None for r in out["iri"]):
        return []
    return out["iri"] + out["iri_corrected"]
