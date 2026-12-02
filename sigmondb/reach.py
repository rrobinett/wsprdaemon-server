"""Shared bins, bands and the SigMonD station roster for "the view from here".

BINS.  From a station, the world splits into 36 bearing sectors of 10 degrees (sector 0 holds
  bearings 0 to under 10, clockwise from north) and 32 distance rings: 250 km wide out to
  4,000 km, then 500 km wide out to 12,000 km (DIST_EDGES_KM).  A path beyond 12,000 km, or of
  zero length, falls in no bin.

BANDS.  AMATEUR_BANDS serve wspr, psk and msk144 (ITU Region 2 edges).  HFDL_BANDS serve hfdl.

ROSTER.  sigmondb/seed/reach_stations.toml lists the fleet's SigMonD receivers, each at the
  centre of its 6-character grid square, never at its exact site.  Co-located stations
  (AC0G-B1A, AC0G-B1B and others sharing a grid) stay separate rows.
"""
import bisect
import math
import tomllib
from pathlib import Path
from typing import NamedTuple

from sigmondb.iono_cells import R_E, deg, gc_dist_km, rad
from sigmondb.receivers import grid_to_latlon

BEARING_DEG = 10
N_BEARINGS = 360 // BEARING_DEG
DIST_EDGES_KM = tuple(float(k) for k in list(range(0, 4000, 250)) + list(range(4000, 12001, 500)))
MIN_SCORED_KM = 1000.0
ES_MIN_MHZ = 21.0
ES_MAX_KM = 2300.0
DEFAULT_ROSTER = Path(__file__).parent / "seed" / "reach_stations.toml"


def azimuth_deg(lat0, lon0, lat1, lon1):
    """Initial great-circle bearing from point 0 to point 1, degrees in [0, 360)."""
    p0, p1, dl = rad(lat0), rad(lat1), rad(lon1 - lon0)
    y = math.sin(dl) * math.cos(p1)
    x = math.cos(p0) * math.sin(p1) - math.sin(p0) * math.cos(p1) * math.cos(dl)
    a = deg(math.atan2(y, x)) % 360.0
    return 0.0 if a >= 360.0 else a


def bin_of(lat0, lon0, lat1, lon1):
    """(bearing bin, distance bin) of point 1 seen from point 0; None past 12,000 km or at zero
    distance."""
    d = gc_dist_km((lat0, lon0), (lat1, lon1))
    if d <= 0.0 or d >= DIST_EDGES_KM[-1]:
        return None
    b = min(int(azimuth_deg(lat0, lon0, lat1, lon1) // BEARING_DEG), N_BEARINGS - 1)
    return b, bisect.bisect_right(DIST_EDGES_KM, d) - 1


def bin_centre(lat0, lon0, bearing_bin, dist_bin):
    """(lat, lon) of the point at the sector's mid-bearing and the ring's mid-distance."""
    brg = rad((bearing_bin + 0.5) * BEARING_DEG)
    ang = (DIST_EDGES_KM[dist_bin] + DIST_EDGES_KM[dist_bin + 1]) / 2.0 / R_E
    p0, l0 = rad(lat0), rad(lon0)
    p1 = math.asin(math.sin(p0) * math.cos(ang) + math.cos(p0) * math.sin(ang) * math.cos(brg))
    l1 = l0 + math.atan2(math.sin(brg) * math.sin(ang) * math.cos(p0),
                         math.cos(ang) - math.sin(p0) * math.sin(p1))
    return deg(p1), (deg(l1) + 180.0) % 360.0 - 180.0


class Band(NamedTuple):
    id: int
    name: str
    lo_mhz: float
    hi_mhz: float
    centre_mhz: float


def _band(i, name, lo, hi):
    return Band(i, name, lo, hi, round((lo + hi) / 2.0, 4))


AMATEUR_BANDS = (
    _band(1, "160 m", 1.8, 2.0), _band(3, "80 m", 3.5, 4.0), _band(5, "60 m", 5.25, 5.45),
    _band(7, "40 m", 7.0, 7.3), _band(10, "30 m", 10.1, 10.15), _band(14, "20 m", 14.0, 14.35),
    _band(18, "17 m", 18.068, 18.168), _band(21, "15 m", 21.0, 21.45),
    _band(24, "12 m", 24.89, 24.99), _band(28, "10 m", 28.0, 29.7), _band(50, "6 m", 50.0, 54.0),
)
HFDL_BANDS = (
    _band(103, "HFDL 2.9–8", 2.9, 8.0), _band(108, "HFDL 8–14", 8.0, 14.0),
    _band(114, "HFDL 14–22", 14.0, 22.0),
)


def band_of(source, f_mhz):
    """Band id of a frequency for a source; None outside every band of that source."""
    if source in ("wspr", "psk", "msk144"):
        for b in AMATEUR_BANDS:
            if b.lo_mhz <= f_mhz <= b.hi_mhz:
                return b.id
    elif source == "hfdl":
        for b in HFDL_BANDS:
            if b.lo_mhz <= f_mhz < b.hi_mhz:
                return b.id
    return None


def scorable(f_mhz, d_km, source):
    """A path scores only from 1,000 km, and not on 21 MHz or above under 2,300 km (sporadic
    E); MSK144 never (meteor scatter)."""
    if source == "msk144" or d_km < MIN_SCORED_KM:
        return False
    return not (f_mhz >= ES_MIN_MHZ and d_km < ES_MAX_KM)


def grid6_centre(grid6):
    """Centre of a 6-character grid square, rounded to 4 decimals."""
    if len(grid6) != 6:
        raise ValueError("grid6 must have 6 characters: %r" % (grid6,))
    lat, lon = grid_to_latlon(grid6)
    return round(lat, 4), round(lon, 4)


class Station(NamedTuple):
    station: str
    grid6: str
    lat: float
    lon: float
    wspr_rx: str
    psk_rx: str
    hfdl_reporters: tuple


def load_roster(path=DEFAULT_ROSTER):
    """One Station per [[station]] table; lat/lon are the grid6 centre."""
    with open(Path(path), "rb") as fh:
        doc = tomllib.load(fh)
    out = []
    for t in doc.get("station", []):
        lat, lon = grid6_centre(t["grid6"])
        out.append(Station(t["station"], t["grid6"], lat, lon, t.get("wspr_rx", ""),
                           t.get("psk_rx", ""), tuple(t.get("hfdl_reporters", []))))
    return out
