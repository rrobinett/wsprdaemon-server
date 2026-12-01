"""sigmondb_public.iono_cell_hourly and iono_source_hourly: hourly foF2 floors per 5-degree
square from worldwide WSPR and PSK Reporter spots, for the public Ionosphere page.

WHAT A FLOOR IS.  A path from transmitter to receiver that was heard proves that the F2 layer
  carried its frequency f.  Where the path met the layer (its control points), the
  curved-Earth secant law gives a lower bound on foF2: f cos(i), i the angle of incidence at
  the layer.  The method is the page's own for HFDL (tasks/iono-map/live/logic.js: IONO,
  gcDistKm, gcPoint, curvedFloor, cellOf, controlPoints, modelHeightFor, cellsForHour),
  ported here line for line; tests/test_sigmondb_iono_cells.py checks the port against
  logic.js under node to 1e-9.
  - A path shorter than MIN_PATH_KM (1,000 here; 500 on the page's HFDL map) and one longer
    than TWO_HOP_MAX_KM (8,000) are dropped: the short one may have come by scatter,
    short-skip, tropo or ground wave (see MIN_PATH_KM), the long one gives no firm hop
    geometry.
  - Up to SINGLE_HOP_MAX_KM (3,500): one hop, one control point at the great-circle
    midpoint, hop = the path's length.
  - 3,500 to 8,000 km: two control points TWO_HOP_INSET_KM (2,000) in from each end, each
    treated as a hop of TWO_HOP_HOP_KM (4,000).
  - Each control point reflects at IRI's hmF2 for its cell and hour, read from
    sigmondb_public.iono_model_hourly (rounded to whole km, as the page reads it), when
    HM_MIN_KM <= hmF2 <= HM_MAX_KM; else, and for every hour the model lacks, at
    H_ASSUMED_KM (300).  The model's grid starts 2026-11-29 (IRI_FIRST_DAY): a backfill of
    earlier days runs on 300 km throughout, and the run says so in its log.
  - A hop too long for a ray above the horizon at that height takes a grazing ray
    (elevation 0); the control point counts as "clamped".
  - Cells: 5 degrees, index j*72 + i, row j from the south pole and column i from 180 W
    (cell_of, as cellOf); the table carries each cell's centre, as iono_model_hourly does.

SOURCES (wd30's ClickHouse, read with the credentials in /etc/wsprdaemon/clickhouse.conf):
  wspr  wspr.rx, WSPRnet's worldwide spots, every row.
  psk   pskreporter.rx, PSK Reporter's spots in PSK_MODES: FT8, FT4, JS8, CW and WSPR (PSK
        Reporter's own WSPR spots belong to 'psk'; the two sources stay apart on the page).
        The meteor-scatter modes (MSK144, FSK441, JT6M, JTMS, FSK315, ISCAT) stay out, and
        so does Q65 (it also carries EME and tropo): a meteor trail, not the F2 layer,
        carries those paths.  Every other mode stays out too.
  HF ONLY: frequency from 1.8 to 30 MHz (HF_MIN_HZ, HF_MAX_HZ).  6 m and up stay out:
  there sporadic E carries most paths, and an Es path would set a floor that does not
  belong to F2.  The cut goes on the frequency, not the band column (PSK Reporter files
  1.74 MHz under band 1).

ONE PATH, ONE COUNT.  Within an hour, a path (transmitter locator, receiver locator,
  frequency rounded to 1 kHz) counts once whatever its number of spots; it keeps the spot
  count (`spots`).  Locators compare in upper case.  The path's frequency is the rounded
  one.  ClickHouse does this grouping (path_sql); Python receives one row per path: the two
  ends' positions (as the table gives them; they derive from the locators), the frequency in
  kHz, the spot count and a hash of each end's locator (for INDEPENDENT PATHS only), as
  RowBinary, and computes the floors with numpy in chunks of CHUNK_PATHS paths (a busy PSK
  Reporter hour holds about 1.5 million paths).  Callsigns and locators never leave the
  query, and no end position or locator hash reaches the tables.

SPORADIC E.  A path on 21 MHz or above (ES_MIN_MHZ) shorter than 2,300 km (ES_MAX_KM) is held
  back from every floor statistic and counted in es_paths.  Sporadic E, at about 105 km,
  carries 21-28 MHz up to about 2,300 km in one hop; at the solar flux of late 2026 the F2
  layer mostly cannot carry those frequencies that short, and such a path, read as F2, would
  set a floor far above the real foF2.  The dry run of 2026-12-01 11Z showed it: 28 MHz over
  500-600 km set floors of 17.7 and 19.5 MHz over Switzerland, where IRI gave 8.3.  The
  counts stay, for a later sporadic-E layer.

INDEPENDENT PATHS.  One path proves little: a mislabelled frequency, a wrong locator or an
  odd mode sets a floor no other path supports.  So a cell's floor_mhz is the highest value
  v such that at least two of its kept paths with floor >= v share neither transmitter
  locator nor receiver locator (the full locators, compared in upper case, as the dedupe
  does).  Walking the cell's paths down by floor, the first one with an independent partner
  at or above its own floor sets it, and f_mhz and hop_km are that path's (two_path_floor).
  A cell without such a pair has floor_mhz NULL (the page draws it hollow: one path only),
  and f_mhz, hop_km are those of its highest path.  floor_max_mhz keeps the plain maximum.
  A path's floor in a cell is its higher control point's there.

THE PAGE'S LEAD VALUE, floor_p90_mhz: the 90th percentile of the cell's kept path floors
  (linear between closest ranks, numpy's default), only where the cell holds P90_MIN_PATHS
  (5) or more kept paths; else NULL.  It is a robust estimate of where most paths reach,
  not a strict lower bound: a tenth of the cell's paths prove more.  floor_mhz remains the
  strict bound two independent paths prove.

DROPPED, and counted per hour and source in iono_source_hourly.  spots and spots_bad count
  spots; every paths_* column counts deduplicated paths:
  spots        every spot of the source's modes in the hour on HF or at frequency 0.
  spots_bad    of those, spots with an empty or invalid locator at either end (LOC_RE), a
               position out of range or exactly (0, 0), or frequency 0 (PSK Reporter's band
               -1: its band is unknown).
  paths        the distinct paths among the good spots, = paths_kept + paths_short +
               paths_long + paths_es.
  paths_short  under MIN_PATH_KM (1,000).  paths_long  over TWO_HOP_MAX_KM.
  paths_es     held back as possible sporadic E.
  paths_kept   the paths behind the floors.

A CELL'S ROW (HourCells, after cellsForHour): the floors above; paths with a kept control
  point in the cell (a path with both its points there counts once), the spots behind those
  paths, the kept control points that took a grazing ray (each one), es_paths, and the
  unit-vector mean position of the kept control points, to 0.1 degree.  A cell that holds
  only held-back paths still gets a row: paths 0, the floors NULL, f_mhz and hop_km 0, and
  the position of its held-back points.  Where two paths set the same floor, the lower
  frequency, then the shorter hop, comes first (the page breaks ties by row order, which
  carries no meaning).

THE RUN (cli iono-cells, sigmondb-iono-cells.timer, hourly at :25, after iono-model at :20).
  Hourly it recomputes the last LOOKBACK_H (6) completed hours, where late spots still
  land; the run whose current hour is NIGHTLY_HOUR (03 UTC, so the 03:25 run) also
  rebuilds yesterday whole.  --from backfills whole days from an earlier day on.  An hour of
  a touched day that a host lacks (a first run, a failed one) is recomputed too.  The run
  goes day by day: it computes both sources' rows for the day's recomputed hours, reads the
  host's stored rows for the day's other completed hours back, and swaps the merged day in
  whole with publish.replace_days (stage table, ALTER TABLE ... REPLACE PARTITION), in both
  tables, as iono_driver does.  A day whose source read fails is not written, nor is a host's
  day whose stored rows cannot be read: the hosts keep their last rows.  Days older than the
  retention (365) go.  Neither table is in publish.ALL_TABLES, and the daily Parquet export
  (export.py) does not cover them.

Credentials for the public hosts as the publisher's (CH_PUB_USER, CH_PUB_PASSWORD,
CH_PUB_HOSTS; the unit's EnvironmentFile); passwords go only into Basic auth headers and are
scrubbed from every message (publish.ChHttp).  public_web reads both tables through its grant
on sigmondb_public.* (sigmondb/sql/public_web_grants.sql).
"""
import json
import math
from datetime import date, datetime, timezone

from sigmondb import publish

CELL_TABLE = "iono_cell_hourly"
SOURCE_TABLE = "iono_source_hourly"
DATABASE = publish.DATABASE
CELL_SCHEMA = publish.SCHEMAS[CELL_TABLE]
SOURCE_SCHEMA = publish.SCHEMAS[SOURCE_TABLE]
SOURCES = ("wspr", "psk")
LOOKBACK_H = 6
NIGHTLY_HOUR = 3
IRI_FIRST_DAY = date(2026, 11, 29)
CHUNK_PATHS = 200_000

# logic.js IONO, the values the floor depends on.
R_E = 6371.0
H_ASSUMED_KM = 300.0
HM_MIN_KM, HM_MAX_KM = 150.0, 600.0
SINGLE_HOP_MAX_KM = 3500.0
TWO_HOP_MAX_KM = 8000.0
TWO_HOP_INSET_KM = 2000.0
TWO_HOP_HOP_KM = 4000.0
# Shorter paths are dropped.  The page's HFDL method uses 500 km; this job uses 1,000.  Below
# about 1,000 km, scatter and short-skip carry paths the secant formula cannot describe: on
# 2026-12-01 at 05 local, stations in Oklahoma and New Mexico were heard on 20 m from 251 to
# 1,000 km at night, with IRI's foF2 near 3 MHz.  Such paths read as floors of 9-10 MHz.
MIN_PATH_KM = 1000.0
# floor_p90_mhz needs at least this many kept paths in the cell, else NULL.
P90_MIN_PATHS = 5
# Possible sporadic E, held back from every floor (module docstring, SPORADIC E).
ES_MIN_MHZ = 21.0
ES_MAX_KM = 2300.0
CELL_DEG = 5
NLAT, NLON = 36, 72
N_CELLS = NLAT * NLON

HF_MIN_HZ, HF_MAX_HZ = 1_800_000, 30_000_000
PSK_MODES = ("FT8", "FT4", "JS8", "CW", "WSPR")
SOURCE_TABLES = {"wspr": ("wspr.rx", None), "psk": ("pskreporter.rx", PSK_MODES)}
# A Maidenhead locator of 4, 6, 8 or 10 characters, either case.
LOC_RE = "^[A-Ra-r]{2}[0-9]{2}([A-Xa-x]{2}([0-9]{2}([A-Xa-x]{2})?)?)?$"


class IonoCellsError(Exception):
    """A source or the model could not be read; the day it concerns is not written."""


# --- the method, scalar (logic.js, line for line) -----------------------------------------

def rad(x):
    return x * math.pi / 180


def deg(x):
    return x * 180 / math.pi


def gc_dist_km(a, b):
    """gcDistKm: great-circle distance, km, between (lat, lon) points in degrees."""
    la1, lo1, la2, lo2 = rad(a[0]), rad(a[1]), rad(b[0]), rad(b[1])
    s = math.sin((la2 - la1) / 2) ** 2 + \
        math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * R_E * math.asin(min(1.0, math.sqrt(s)))


def gc_point(a, b, frac):
    """gcPoint: the point `frac` of the way along the great circle from a to b."""
    la1, lo1, la2, lo2 = rad(a[0]), rad(a[1]), rad(b[0]), rad(b[1])
    d = gc_dist_km(a, b) / R_E
    if d < 1e-9:
        return (a[0], a[1])
    A, B = math.sin((1 - frac) * d) / math.sin(d), math.sin(frac * d) / math.sin(d)
    x = A * math.cos(la1) * math.cos(lo1) + B * math.cos(la2) * math.cos(lo2)
    y = A * math.cos(la1) * math.sin(lo1) + B * math.cos(la2) * math.sin(lo2)
    z = A * math.sin(la1) + B * math.sin(la2)
    return (deg(math.atan2(z, math.hypot(x, y))), deg(math.atan2(y, x)))


def curved_floor(f_mhz, d_km, h_km):
    """curvedFloor: (floor MHz, clamped) of one hop of ground range d_km reflecting at
    virtual height h_km, by the curved-Earth secant law (Davies 1990; Martyn's factor 1):
      theta = d / 2R; tan D = (cos theta - R/(R+h)) / sin theta; sin i = R cos D / (R+h);
      foF2 >= f cos i.  D < 0 (no ray above the horizon reaches that far): D = 0, clamped."""
    R, theta = R_E, d_km / (2 * R_E)
    D = math.atan2(math.cos(theta) - R / (R + h_km), math.sin(theta))
    clamped = D < 0
    if clamped:
        D = 0.0
    sin_i = min(1.0, R * math.cos(D) / (R + h_km))
    return f_mhz * math.sqrt(1 - sin_i * sin_i), clamped


def cell_of(lat, lon):
    """cellOf: the 5-degree cell index j*72 + i; longitude wraps, the poles fall into the
    edge rows."""
    j = min(NLAT - 1, max(0, math.floor((lat + 90) / CELL_DEG)))
    w = math.fmod(math.fmod(lon + 180, 360) + 360, 360)     # JS % is fmod
    i = min(NLON - 1, max(0, math.floor(w / CELL_DEG)))
    return j * NLON + i


def cell_centre(cell):
    """(lat, lon) of a cell's centre, as iono_model_hourly's cell_lat, cell_lon."""
    j, i = divmod(int(cell), NLON)
    return (-87.5 + CELL_DEG * j, -177.5 + CELL_DEG * i)


def control_points(a, b, d, min_path_km=MIN_PATH_KM):
    """controlPoints: [((lat, lon), hop_km)] of a path of ground range d (the page's own cut
    is min_path_km=500)."""
    if not (d >= min_path_km) or d > TWO_HOP_MAX_KM:
        return []
    if d <= SINGLE_HOP_MAX_KM:
        return [(gc_point(a, b, 0.5), d)]
    f = TWO_HOP_INSET_KM / d
    return [(gc_point(a, b, f), TWO_HOP_HOP_KM), (gc_point(a, b, 1 - f), TWO_HOP_HOP_KM)]


def height_ok(h):
    """modelHeightFor: the model's hmF2 where it is plausible, else H_ASSUMED_KM."""
    return h if (h is not None and math.isfinite(h) and HM_MIN_KM <= h <= HM_MAX_KM) \
        else H_ASSUMED_KM


# --- the method, vectorised ---------------------------------------------------------------

def _np():
    import numpy
    return numpy


def gc_dist_km_v(la1d, lo1d, la2d, lo2d):
    np = _np()
    la1, lo1, la2, lo2 = (np.asarray(x, dtype=np.float64) * np.pi / 180
                          for x in (la1d, lo1d, la2d, lo2d))
    s = np.sin((la2 - la1) / 2) ** 2 + np.cos(la1) * np.cos(la2) * np.sin((lo2 - lo1) / 2) ** 2
    return 2 * R_E * np.arcsin(np.minimum(1.0, np.sqrt(s)))


def gc_point_v(la1d, lo1d, la2d, lo2d, frac):
    np = _np()
    la1d, lo1d = np.asarray(la1d, dtype=np.float64), np.asarray(lo1d, dtype=np.float64)
    la1, lo1, la2, lo2 = (np.asarray(x, dtype=np.float64) * np.pi / 180
                          for x in (la1d, lo1d, la2d, lo2d))
    d = gc_dist_km_v(la1d, lo1d, la2d, lo2d) / R_E
    tiny = d < 1e-9
    sd = np.where(tiny, 1.0, np.sin(d))
    A, B = np.sin((1 - frac) * d) / sd, np.sin(frac * d) / sd
    x = A * np.cos(la1) * np.cos(lo1) + B * np.cos(la2) * np.cos(lo2)
    y = A * np.cos(la1) * np.sin(lo1) + B * np.cos(la2) * np.sin(lo2)
    z = A * np.sin(la1) + B * np.sin(la2)
    lat = np.arctan2(z, np.hypot(x, y)) * 180 / np.pi
    lon = np.arctan2(y, x) * 180 / np.pi
    return np.where(tiny, la1d, lat), np.where(tiny, lo1d, lon)


def curved_floor_v(f_mhz, d_km, h_km):
    np = _np()
    theta = np.asarray(d_km, dtype=np.float64) / (2 * R_E)
    h = np.asarray(h_km, dtype=np.float64)
    D = np.arctan2(np.cos(theta) - R_E / (R_E + h), np.sin(theta))
    clamped = D < 0
    D = np.where(clamped, 0.0, D)
    sin_i = np.minimum(1.0, R_E * np.cos(D) / (R_E + h))
    return np.asarray(f_mhz, dtype=np.float64) * np.sqrt(1 - sin_i * sin_i), clamped


def cell_of_v(lat, lon):
    np = _np()
    lat, lon = np.asarray(lat, dtype=np.float64), np.asarray(lon, dtype=np.float64)
    j = np.clip(np.floor((lat + 90) / CELL_DEG), 0, NLAT - 1)
    w = np.fmod(np.fmod(lon + 180, 360) + 360, 360)
    i = np.clip(np.floor(w / CELL_DEG), 0, NLON - 1)
    return (j * NLON + i).astype(np.int64)


def heights_v(hm):
    """modelHeightFor over a whole hour's grid: N_CELLS hmF2 values (NaN where absent) ->
    the reflection height of each cell."""
    np = _np()
    hm = np.asarray(hm, dtype=np.float64)
    ok = np.isfinite(hm) & (hm >= HM_MIN_KM) & (hm <= HM_MAX_KM)
    return np.where(ok, hm, H_ASSUMED_KM)


# --- one hour: paths -> control points -> cells ----------------------------------------------

# txh, rxh: cityHash64 of the upper-cased locators, for the independence test only (they
# never reach a table).
PATH_DTYPE = [("tx_lat", "<f4"), ("tx_lon", "<f4"), ("rx_lat", "<f4"), ("rx_lon", "<f4"),
              ("khz", "<u4"), ("n", "<u4"), ("txh", "<u8"), ("rxh", "<u8")]


def is_es(f_mhz, d_km, es_min_mhz=ES_MIN_MHZ):
    """Possible sporadic E (module docstring, SPORADIC E): held back from every floor."""
    return f_mhz >= es_min_mhz and d_km < ES_MAX_KM


def path_points(paths, heights, es_min_mhz=ES_MIN_MHZ, min_path_km=MIN_PATH_KM):
    """One chunk of paths (a numpy record array of PATH_DTYPE) -> (points, counts).
    points: a dict of arrays, one entry per control point: cell, lat, lon, hop, f, floor,
    clamped, n, txh, rxh, es (the path may be sporadic E), first (False for a two-hop
    path's second point when its first lies in the same cell: the path then counts once
    there) and item (the path's floor in that cell: its higher point's, on the first).
    counts: paths, short, long, es."""
    np = _np()
    tla, tlo = paths["tx_lat"].astype(np.float64), paths["tx_lon"].astype(np.float64)
    rla, rlo = paths["rx_lat"].astype(np.float64), paths["rx_lon"].astype(np.float64)
    f = paths["khz"].astype(np.float64) / 1000.0
    n = paths["n"].astype(np.int64)
    d = gc_dist_km_v(tla, tlo, rla, rlo)
    short = ~(d >= min_path_km)
    long_ = d > TWO_HOP_MAX_KM
    keep = ~short & ~long_
    es = keep & (f >= es_min_mhz) & (d < ES_MAX_KM)
    one = keep & (d <= SINGLE_HOP_MAX_KM)
    two = keep & (d > SINGLE_HOP_MAX_KM)
    counts = {"paths": int(len(d)), "short": int(short.sum()), "long": int(long_.sum()),
              "es": int(es.sum())}
    i1, i2 = np.nonzero(one)[0], np.nonzero(two)[0]
    fr = TWO_HOP_INSET_KM / d[i2]
    lat1, lon1 = gc_point_v(tla[i1], tlo[i1], rla[i1], rlo[i1], 0.5)
    lat2a, lon2a = gc_point_v(tla[i2], tlo[i2], rla[i2], rlo[i2], fr)
    lat2b, lon2b = gc_point_v(tla[i2], tlo[i2], rla[i2], rlo[i2], 1 - fr)
    lat = np.concatenate([lat1, lat2a, lat2b])
    lon = np.concatenate([lon1, lon2a, lon2b])
    hop = np.concatenate([d[i1], np.full(2 * len(i2), TWO_HOP_HOP_KM)])
    idx = np.concatenate([i1, i2, i2])
    cell = cell_of_v(lat, lon)
    floor, clamped = curved_floor_v(f[idx], hop, heights[cell])
    first = np.ones(len(idx), dtype=bool)
    a, m = len(i1), len(i1) + len(i2)
    same = cell[m:] == cell[a:m]
    first[m:] = ~same
    item = floor.copy()
    item[a:m] = np.where(same, np.maximum(floor[a:m], floor[m:]), floor[a:m])
    return ({"cell": cell, "lat": lat, "lon": lon, "hop": hop, "f": f[idx], "floor": floor,
             "clamped": clamped, "n": n[idx], "txh": paths["txh"][idx],
             "rxh": paths["rxh"][idx], "es": es[idx], "first": first, "item": item},
            counts)


def two_path_floor(floors, txs, rxs):
    """The highest v such that two paths with floor >= v share neither transmitter nor
    receiver locator, and the index of the path that sets it (the lower of the pair); or
    (None, None).  floors in descending order.  Walks down the floors; a tie group joins
    the set before any of its members is tested, so a partner may tie.  Among the set S,
    the paths that share an end with path k number cnt_tx[k] + cnt_rx[k] - cnt_pair[k]
    (k itself included), so k has an independent partner when |S| exceeds that."""
    cnt_tx, cnt_rx, cnt_pair = {}, {}, {}
    size, k, n = 0, 0, len(floors)
    while k < n:
        g = k
        while g < n and floors[g] == floors[k]:
            t, r = txs[g], rxs[g]
            cnt_tx[t] = cnt_tx.get(t, 0) + 1
            cnt_rx[r] = cnt_rx.get(r, 0) + 1
            cnt_pair[(t, r)] = cnt_pair.get((t, r), 0) + 1
            size += 1
            g += 1
        for j in range(k, g):
            t, r = txs[j], rxs[j]
            if size - (cnt_tx[t] + cnt_rx[r] - cnt_pair[(t, r)]) > 0:
                return floors[j], j
        k = g
    return None, None


class HourCells:
    """The cells of one source and hour, built up from chunks of control points; the floor
    statistics wait for the whole hour (rows())."""

    def __init__(self):
        np = _np()
        self.paths = np.zeros(N_CELLS, dtype=np.int64)
        self.spots = np.zeros(N_CELLS, dtype=np.int64)
        self.clamped = np.zeros(N_CELLS, dtype=np.int64)
        self.es_paths = np.zeros(N_CELLS, dtype=np.int64)
        self.v = np.zeros((3, N_CELLS))       # F2 control points
        self.v_es = np.zeros((3, N_CELLS))    # held-back points: an Es-only cell's position
        self.items = []
        self.counts = {"paths": 0, "short": 0, "long": 0, "es": 0}

    def add(self, pts, counts=None):
        np = _np()
        for k, v in (counts or {}).items():
            self.counts[k] += v
        cell = pts["cell"]
        if len(cell) == 0:
            return
        es, first = pts["es"], pts["first"]
        f2, item = ~es, first & ~es
        self.paths += np.bincount(cell[item], minlength=N_CELLS)
        self.spots += np.bincount(cell[item], weights=pts["n"][item],
                                  minlength=N_CELLS).astype(np.int64)
        self.clamped += np.bincount(cell[f2], weights=pts["clamped"][f2],
                                    minlength=N_CELLS).astype(np.int64)
        self.es_paths += np.bincount(cell[first & es], minlength=N_CELLS)
        la, lo = pts["lat"] * np.pi / 180, pts["lon"] * np.pi / 180
        for k, comp in enumerate((np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo),
                                  np.sin(la))):
            self.v[k] += np.bincount(cell[f2], weights=comp[f2], minlength=N_CELLS)
            self.v_es[k] += np.bincount(cell[es], weights=comp[es], minlength=N_CELLS)
        self.items.append({k: pts[src][item] for k, src in (
            ("cell", "cell"), ("floor", "item"), ("f", "f"), ("hop", "hop"), ("txh", "txh"),
            ("rxh", "rxh"))})

    def floors(self):
        """{cell: (floor, f, hop, floor_max, floor_p90)}, floor None without a pair."""
        np = _np()
        if not self.items:
            return {}
        it = {k: np.concatenate([x[k] for x in self.items]) for k in self.items[0]}
        if len(it["cell"]) == 0:
            return {}
        # descending floor per cell; ties: lower frequency, then shorter hop
        order = np.lexsort((it["hop"], it["f"], -it["floor"], it["cell"]))
        cell, floor = it["cell"][order], it["floor"][order]
        f, hop = it["f"][order], it["hop"][order]
        txh, rxh = it["txh"][order], it["rxh"][order]
        starts = np.nonzero(np.r_[True, cell[1:] != cell[:-1]])[0]
        ends = np.r_[starts[1:], len(cell)]
        out = {}
        for s, e in zip(starts.tolist(), ends.tolist()):
            seg = floor[s:e]
            n = e - s
            # the 90th percentile, linear between closest ranks (numpy's default), from
            # P90_MIN_PATHS kept paths on (module docstring, THE PAGE'S LEAD VALUE)
            p90 = None
            if n >= P90_MIN_PATHS:
                q = 0.9 * (n - 1)
                lo = int(math.floor(q))
                a_lo = seg[n - 1 - lo]
                a_hi = seg[n - 1 - min(lo + 1, n - 1)]
                p90 = float(a_lo + (a_hi - a_lo) * (q - lo))
            v, j = two_path_floor(seg.tolist(), txh[s:e].tolist(), rxh[s:e].tolist())
            out[int(cell[s])] = (v, float(f[s + j]) if j is not None else None,
                                 float(hop[s + j]) if j is not None else None,
                                 float(seg[0]), p90, float(f[s]), float(hop[s]))
        return out

    def rows(self, hour, source, built_at):
        """The table rows, one per cell with a control point, in cell order.  Without a
        two-path floor, floor_mhz is None and f_mhz, hop_km come from the highest path;
        in a cell that holds only held-back (Es) paths, the floors are None and f_mhz,
        hop_km 0."""
        np = _np()
        fl = self.floors()
        out = []

        def r4(x):
            return None if x is None else round(x, 4)
        for c in np.nonzero(self.paths + self.es_paths)[0]:
            x, y, z = self.v[:, c] if self.paths[c] else self.v_es[:, c]
            lat = round(math.degrees(math.atan2(z, math.hypot(x, y))), 1)
            lon = round(math.degrees(math.atan2(y, x)), 1)
            lon = -180.0 if lon >= 180.0 else lon
            cla, clo = cell_centre(c)
            v, f, hop, fmax, p90, fm, hm = fl.get(int(c), (None,) * 7)
            if v is None:
                f, hop = fm or 0.0, hm or 0.0
            out.append({"hour_utc": int(hour), "source": source, "cell_lat": cla,
                        "cell_lon": clo, "floor_mhz": r4(v), "floor_max_mhz": r4(fmax),
                        "floor_p90_mhz": r4(p90), "f_mhz": round(float(f), 6),
                        "hop_km": round(float(hop), 1), "paths": int(self.paths[c]),
                        "spots": int(self.spots[c]), "clamped": int(self.clamped[c]),
                        "es_paths": int(self.es_paths[c]), "lat": lat, "lon": lon,
                        "built_at_utc": int(built_at)})
        return out


def cells_for_hour(chunks, heights, es_min_mhz=ES_MIN_MHZ, min_path_km=MIN_PATH_KM):
    """Paths (an iterable of PATH_DTYPE record arrays) -> HourCells.  es_min_mhz=inf and
    min_path_km=500 give the page's HFDL method (the parity test): no sporadic-E hold-back,
    the 500 km cut."""
    acc = HourCells()
    for paths in chunks:
        pts, counts = path_points(paths, heights, es_min_mhz, min_path_km)
        acc.add(pts, counts)
    return acc


# --- the source queries ---------------------------------------------------------------------

def _range(c):
    return "%s_lat BETWEEN -90 AND 90 AND %s_lon BETWEEN -180 AND 180 AND NOT (%s_lat = 0 " \
           "AND %s_lon = 0)" % (c, c, c, c)


GOOD = ("match(tx_loc, '" + LOC_RE + "') AND match(rx_loc, '" + LOC_RE + "') AND "
        + _range("tx") + " AND " + _range("rx") + " AND frequency != 0")


def _where(source, a, b):
    table, modes = SOURCE_TABLES[source]
    w = "time >= toDateTime(%d) AND time < toDateTime(%d)" % (int(a), int(b))
    if modes:
        w += " AND mode IN (" + ", ".join("'%s'" % m for m in modes) + ")"
    return table, w


def path_sql(source, a, b):
    """One row per path of [a, b): the ends' positions, kHz and spot count, as RowBinary in
    PATH_DTYPE's layout.  Time first; then mode, the HF cut and the validity checks."""
    table, w = _where(source, a, b)
    return ("/* iono_cells:paths */ SELECT toFloat32(any(tx_lat)) AS tla, "
            "toFloat32(any(tx_lon)) AS tlo, toFloat32(any(rx_lat)) AS rla, "
            "toFloat32(any(rx_lon)) AS rlo, toUInt32(intDiv(frequency + 500, 1000)) AS khz, "
            "toUInt32(count()) AS n, cityHash64(upper(tx_loc)) AS txh, "
            "cityHash64(upper(rx_loc)) AS rxh FROM %s WHERE %s AND frequency >= %d AND frequency <= %d "
            "AND %s GROUP BY upper(tx_loc), upper(rx_loc), khz FORMAT RowBinary"
            % (table, w, HF_MIN_HZ, HF_MAX_HZ, GOOD))


def summary_sql(source, a, b):
    """Per hour of [a, b): every spot of the source's modes on HF or at frequency 0, and how
    many of them are bad (GOOD fails)."""
    table, w = _where(source, a, b)
    return ("/* iono_cells:summary */ SELECT toUInt32(toStartOfHour(time)) AS hour, "
            "count() AS spots, countIf(NOT (%s)) AS bad FROM %s WHERE %s AND (frequency = 0 "
            "OR (frequency >= %d AND frequency <= %d)) GROUP BY hour ORDER BY hour FORMAT TSV"
            % (GOOD, table, w, HF_MIN_HZ, HF_MAX_HZ))


def model_sql(a, b, database=DATABASE):
    """IRI's hmF2 for the hours of [a, b), rounded as the page reads it (ionoModelQuery)."""
    return ("/* iono_cells:model */ SELECT toUInt32(hour_utc) AS hour, cell_lat, cell_lon, "
            "round(hmf2_km) AS hmf2 FROM %s.iono_model_hourly WHERE hour_utc >= %d AND "
            "hour_utc < %d FORMAT TSV" % (database, int(a), int(b)))


class SourceCh:
    """wd30's own ClickHouse over HTTP (publish.ChHttp), streaming RowBinary path rows."""

    def __init__(self, base_url, user, password, timeout=600.0, urlopen=None):
        self.ch = publish.ChHttp(base_url, user, password, timeout=timeout, urlopen=urlopen)

    def scrub(self, text):
        return self.ch.scrub(text)

    def run(self, sql):
        return self.ch.run(sql)

    def stream(self, sql, block=1 << 20):
        """The response body of sql, as a list of byte blocks of up to `block` bytes."""
        def consume(resp):
            out = []
            while True:
                b = resp.read(block)
                if not b:
                    return out
                out.append(b)
        return self.ch._post(sql, None, consume)


def chunks_of(blocks, chunk_paths=CHUNK_PATHS):
    """Byte blocks of RowBinary path rows -> PATH_DTYPE record arrays of up to chunk_paths
    rows.  Raises IonoCellsError when the bytes do not end on a whole row."""
    np = _np()
    dt = np.dtype(PATH_DTYPE)
    size = dt.itemsize * chunk_paths
    buf = bytearray()
    for b in blocks:
        buf += b
        while len(buf) >= size:
            yield np.frombuffer(bytes(buf[:size]), dtype=dt)
            del buf[:size]
    if len(buf) % dt.itemsize:
        raise IonoCellsError("the path rows end mid-row (%d stray bytes)"
                             % (len(buf) % dt.itemsize))
    if buf:
        yield np.frombuffer(bytes(buf), dtype=dt)


def read_summary(src, source, a, b):
    """{hour: (spots, bad)} over [a, b)."""
    out = {}
    for line in src.run(summary_sql(source, a, b)).splitlines():
        if not line.strip():
            continue
        f = line.split("\t")
        if len(f) != 3:
            raise IonoCellsError("unexpected summary row: %r" % line[:120])
        out[int(f[0])] = (int(f[1]), int(f[2]))
    return out


def read_heights(chs, a, b, out=print):
    """{hour: N_CELLS reflection heights (heights_v)} for the hours of [a, b) the model
    holds, from the first host that answers; {} when none does (every hour then runs on
    H_ASSUMED_KM)."""
    np = _np()
    for host, ch in chs:
        try:
            if ch.run("EXISTS TABLE %s.iono_model_hourly" % DATABASE).strip() != "1":
                text = ""
            else:
                text = ch.run(model_sql(a, b))
        except Exception as e:
            msg = ch.scrub(str(e) if isinstance(e, publish.PublishError)
                           else "%s: %s" % (type(e).__name__, e))
            out("%s iono_model_hourly: read FAILED: %s" % (host, msg))
            continue
        grids = {}
        for line in text.splitlines():
            f = line.split("\t")
            if len(f) != 4:
                continue
            g = grids.setdefault(int(f[0]), np.full(N_CELLS, np.nan))
            g[cell_of(float(f[1]), float(f[2]))] = float(f[3])
        return {h: heights_v(g) for h, g in grids.items()}
    return {}


# --- the run --------------------------------------------------------------------------------

def _day_of(t):
    return datetime.fromtimestamp(int(t), timezone.utc).date()


def plan_hours(now, since=None):
    """(hours to recompute, until): until is the start of the current UTC hour.  Hourly, the
    last LOOKBACK_H completed hours; in the NIGHTLY_HOUR run, also the whole of yesterday;
    with `since` (unix, a backfill), every hour from the start of its UTC day on."""
    until = int(now) // 3600 * 3600
    if since is not None:
        return list(range(int(since) // 86400 * 86400, until, 3600)), until
    hours = set(range(until - LOOKBACK_H * 3600, until, 3600))
    if (until // 3600) % 24 == NIGHTLY_HOUR:
        y = until // 86400 * 86400 - 86400
        hours |= set(range(y, y + 86400, 3600))
    return sorted(hours), until


def _exists(ch, table):
    return ch.run("EXISTS TABLE %s.%s" % (DATABASE, table)).strip() == "1"


def stored_hours(ch, a, b):
    """{(hour, source)} that iono_source_hourly holds over [a, b) on one host."""
    if not _exists(ch, SOURCE_TABLE):
        return set()
    out = set()
    for line in ch.run("/* iono_cells:stored_hours */ SELECT DISTINCT toUInt32(hour_utc) AS h, "
                       "source FROM %s.%s WHERE hour_utc >= %d AND hour_utc < %d FORMAT TSV"
                       % (DATABASE, SOURCE_TABLE, int(a), int(b))).splitlines():
        f = line.split("\t")
        if len(f) == 2:
            out.add((int(f[0]), f[1]))
    return out


def read_stored(ch, table, day, hours):
    """The stored rows of `table` for the given hours of one UTC day, as JSON-ready dicts in
    the schema's column order (DateTime columns as unix seconds); [] when absent."""
    hours = set(hours)
    if not hours or not _exists(ch, table):
        return []
    cols = ", ".join("toUInt32(%s) AS %s" % (c, c) if t.startswith("DateTime") else c
                     for c, t in publish.SCHEMAS[table])
    text = ch.run("/* iono_cells:stored */ SELECT %s FROM %s.%s WHERE hour_utc >= %d AND "
                  "hour_utc < %d FORMAT JSONEachRow" % (cols, DATABASE, table, int(day),
                                                         int(day) + 86400))
    rows = [json.loads(ln) for ln in text.splitlines() if ln.strip()]
    return [r for r in rows if int(r["hour_utc"]) in hours]


def build_hour(src, source, hour, heights, chunk_paths=CHUNK_PATHS):
    """HourCells of one source and hour."""
    blocks = src.stream(path_sql(source, hour, hour + 3600))
    return cells_for_hour(chunks_of(blocks, chunk_paths), heights)


def source_row(hour, source, summary, counts, built_at):
    spots, bad = summary
    return {"hour_utc": int(hour), "source": source, "spots": int(spots),
            "spots_bad": int(bad), "paths": int(counts["paths"]),
            "paths_kept": int(counts["paths"] - counts["short"] - counts["long"]
                              - counts["es"]),
            "paths_short": int(counts["short"]), "paths_long": int(counts["long"]),
            "paths_es": int(counts["es"]), "built_at_utc": int(built_at)}


def build_hours(src, hours, heights, built_at, sources=SOURCES, out=print, clock=None,
                chunk_paths=CHUNK_PATHS):
    """(cell rows, source rows) of the given hours (all in one UTC day)."""
    import time
    clock = clock or time.monotonic
    np = _np()
    cells, srows = [], []
    for source in sources:
        t0 = clock()
        summary = read_summary(src, source, hours[0], hours[-1] + 3600)
        n_cells = n_paths = 0
        for h in hours:
            acc = build_hour(src, source, h, heights.get(h, np.full(N_CELLS, H_ASSUMED_KM)),
                             chunk_paths)
            rows = acc.rows(h, source, built_at)
            cells += rows
            srows.append(source_row(h, source, summary.get(h, (0, 0)), acc.counts, built_at))
            n_cells += len(rows)
            n_paths += acc.counts["paths"]
        out("%s %s: %d h, %d paths, %d cell-hours, %.1f s" % (
            _day_of(hours[0]), source, len(hours), n_paths, n_cells, clock() - t0))
    return cells, srows


def run(src, hosts, user, password, now=None, since=None, sources=SOURCES,
        retention_days=publish.HISTORY_RETENTION_DAYS, dry_run=False, timeout=120.0,
        urlopen=None, out=print, chunk_paths=CHUNK_PATHS):
    """One run (module docstring, THE RUN).  Returns the failures as (host or 'source',
    table or day, message)."""
    now = publish.now_utc() if now is None else now
    built_at = int(now)
    hours, until = plan_hours(now, since)
    if not hours:
        out("iono-cells: no completed hour to build")
        return []
    chs = [(h, publish.ChHttp(h, user, password, timeout=timeout, urlopen=urlopen))
           for h in hosts]
    fails = []

    def host_failed(host, ch, what, e):
        msg = ch.scrub(str(e) if isinstance(e, publish.PublishError)
                       else "%s: %s" % (type(e).__name__, e))
        fails.append((host, what, msg))
        out("%s %s: FAILED: %s" % (host, what, msg))

    days = sorted({h // 86400 * 86400 for h in hours})
    rebuild = set(hours)
    live = []
    for host, ch in chs:      # an hour a host lacks is rebuilt, not left empty
        try:
            have = stored_hours(ch, days[0], days[-1] + 86400)
        except Exception as e:
            host_failed(host, ch, "stored hours", e)
            continue
        live.append((host, ch))
        lack = {h for d in days for h in range(d, min(d + 86400, until), 3600)
                if any((h, s) not in have for s in sources)}
        if lack - rebuild:
            out("%s: lacks %d earlier hour(s); rebuilding them" % (host, len(lack - rebuild)))
        rebuild |= lack
    first = min(rebuild)
    heights = read_heights(live or chs, first, until, out)
    n_hours = len(rebuild)
    missing = len([h for h in rebuild if h not in heights])
    if missing:
        early = _day_of(first) < IRI_FIRST_DAY
        out("iono_model_hourly lacks %d of %d hour(s): those reflect at %g km%s" % (
            missing, n_hours, H_ASSUMED_KM,
            " (the IRI grid starts %s)" % IRI_FIRST_DAY if early else ""))
    for day in days:
        todo = sorted(h for h in rebuild if day <= h < day + 86400)
        keep = [h for h in range(day, min(day + 86400, until), 3600) if h not in rebuild]
        try:
            cells, srows = build_hours(src, todo, heights, built_at, sources, out=out,
                                       chunk_paths=chunk_paths)
        except Exception as e:
            msg = src.scrub(str(e) if isinstance(e, publish.PublishError)
                            else "%s: %s" % (type(e).__name__, e))
            fails.append(("source", _day_of(day).isoformat(), msg))
            out("%s: source read FAILED, day not written: %s" % (_day_of(day), msg))
            continue
        if dry_run:
            out("%s: dry run, would write %d cell rows and %d source rows for %d hour(s), "
                "keeping %d stored hour(s)" % (_day_of(day), len(cells), len(srows),
                                               len(todo), len(keep)))
            continue
        for host, ch in live:
            try:
                kept = {t: read_stored(ch, t, day, keep) for t in (CELL_TABLE, SOURCE_TABLE)}
            except Exception as e:
                host_failed(host, ch, "stored rows %s" % _day_of(day), e)
                continue
            for table, rows, schema in ((CELL_TABLE, cells, CELL_SCHEMA),
                                        (SOURCE_TABLE, srows, SOURCE_SCHEMA)):
                try:
                    n = publish.replace_days(ch, table, kept[table] + rows, [day],
                                             retention_days=retention_days, now=now,
                                             schema=schema, database=DATABASE)
                    out("%s %s %s: %d rows (%d h rebuilt, %d h kept)" % (
                        host, table, _day_of(day), n, len(todo), len(keep)))
                except Exception as e:
                    host_failed(host, ch, table, e)
    return fails
