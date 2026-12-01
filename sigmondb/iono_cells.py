"""sigmondb_public.iono_cell_hourly and iono_source_hourly: hourly foF2 floors per 5-degree
square from worldwide WSPR and PSK Reporter spots, for the public Ionosphere page.

WHAT A FLOOR IS.  A path from transmitter to receiver that was heard proves that the F2 layer
  carried its frequency f.  Where the path met the layer (its control points), the
  curved-Earth secant law gives a lower bound on foF2: f cos(i), i the angle of incidence at
  the layer.  The method is the page's own for HFDL (tasks/iono-map/live/logic.js: IONO,
  gcDistKm, gcPoint, curvedFloor, cellOf, controlPoints, modelHeightFor, cellsForHour),
  ported here line for line; tests/test_sigmondb_iono_cells.py checks the port against
  logic.js under node to 1e-9.
  - A path shorter than MIN_PATH_KM (500) could be ground wave or line of sight, and one
    longer than TWO_HOP_MAX_KM (8,000) gives no firm hop geometry: both are dropped.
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
  kHz and the spot count, as RowBinary, and computes the floors in chunks of CHUNK_PATHS
  paths with numpy (a busy PSK Reporter hour holds about 1.5 million paths).
  Callsigns and locators never leave the query, and no end position reaches the tables.

DROPPED, and counted per hour and source in iono_source_hourly:
  dropped_bad    spots (not paths) with an empty or invalid locator at either end (LOC_RE),
                 a position out of range or exactly (0, 0), or frequency 0 (PSK Reporter's
                 band -1: its band is unknown).
  dropped_short  paths under MIN_PATH_KM.
  dropped_long   paths over TWO_HOP_MAX_KM.
  spots counts every spot of the source's modes in the hour on HF or at frequency 0; paths
  the distinct paths among the good ones; kept = paths - dropped_short - dropped_long.

A CELL'S ROW (cells_from_points, as cellsForHour): the highest floor any control point set
  in the cell, the frequency and hop of that point; paths with a control point in the cell
  (a path with both its points there counts once), the spots behind those paths, the
  control points that took a grazing ray (each one), and the unit-vector mean position of
  the control points, to 0.1 degree.  When two control points set the same floor, the lower
  frequency, then the shorter hop, wins (the page breaks ties by row order, which carries
  no meaning).

THE RUN (cli iono-cells, sigmondb-iono-cells.timer, hourly at :25, after iono-model at :20).
  It rebuilds every completed UTC hour of the previous and current UTC day (LOOKBACK_H, as
  meteor_spot: late spots land on the next run), and nothing else; --from backfills from an
  earlier day.  It goes day by day: both sources' rows for a day are computed, then the day
  is swapped in whole on every host with publish.replace_days (stage table, ALTER TABLE ...
  REPLACE PARTITION), in both tables.  A day whose source read fails is not written: the
  hosts keep its last rows.  Days older than the retention (365) go.  Neither table is in
  publish.ALL_TABLES, and the daily Parquet export (export.py) does not cover them.

Credentials for the public hosts as the publisher's (CH_PUB_USER, CH_PUB_PASSWORD,
CH_PUB_HOSTS; the unit's EnvironmentFile); passwords go only into Basic auth headers and are
scrubbed from every message (publish.ChHttp).  public_web reads both tables through its grant
on sigmondb_public.* (sigmondb/sql/public_web_grants.sql).
"""
import math
from datetime import date, datetime, timezone

from sigmondb import publish

CELL_TABLE = "iono_cell_hourly"
SOURCE_TABLE = "iono_source_hourly"
DATABASE = publish.DATABASE
CELL_SCHEMA = publish.SCHEMAS[CELL_TABLE]
SOURCE_SCHEMA = publish.SCHEMAS[SOURCE_TABLE]
SOURCES = ("wspr", "psk")
LOOKBACK_H = 24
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
MIN_PATH_KM = 500.0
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


def control_points(a, b, d):
    """controlPoints: [((lat, lon), hop_km)] of a path of ground range d."""
    if not (d >= MIN_PATH_KM) or d > TWO_HOP_MAX_KM:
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

PATH_DTYPE = [("tx_lat", "<f4"), ("tx_lon", "<f4"), ("rx_lat", "<f4"), ("rx_lon", "<f4"),
              ("khz", "<u4"), ("n", "<u4")]


def path_points(paths, heights):
    """One chunk of paths (a numpy record array of PATH_DTYPE) -> (points, counts).  points:
    a dict of arrays, one entry per control point: cell, lat, lon, hop, f, floor, clamped, n
    and first (False for a two-hop path's second point when its first lies in the same
    cell: the path then counts once there).  counts: paths, short, long."""
    np = _np()
    tla, tlo = paths["tx_lat"].astype(np.float64), paths["tx_lon"].astype(np.float64)
    rla, rlo = paths["rx_lat"].astype(np.float64), paths["rx_lon"].astype(np.float64)
    f = paths["khz"].astype(np.float64) / 1000.0
    n = paths["n"].astype(np.int64)
    d = gc_dist_km_v(tla, tlo, rla, rlo)
    short = ~(d >= MIN_PATH_KM)
    long_ = d > TWO_HOP_MAX_KM
    keep = ~short & ~long_
    one = keep & (d <= SINGLE_HOP_MAX_KM)
    two = keep & (d > SINGLE_HOP_MAX_KM)
    counts = {"paths": int(len(d)), "short": int(short.sum()), "long": int(long_.sum())}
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
    m = len(i1) + len(i2)
    first[m:] = cell[m:] != cell[len(i1):m]
    return ({"cell": cell, "lat": lat, "lon": lon, "hop": hop, "f": f[idx], "floor": floor,
             "clamped": clamped, "n": n[idx], "first": first}, counts)


class HourCells:
    """The cells of one source and hour, built up from chunks of control points."""

    def __init__(self):
        np = _np()
        self.floor = np.full(N_CELLS, -1.0)
        self.f = np.zeros(N_CELLS)
        self.hop = np.zeros(N_CELLS)
        self.paths = np.zeros(N_CELLS, dtype=np.int64)
        self.spots = np.zeros(N_CELLS, dtype=np.int64)
        self.clamped = np.zeros(N_CELLS, dtype=np.int64)
        self.v = np.zeros((3, N_CELLS))
        self.counts = {"paths": 0, "short": 0, "long": 0}

    def add(self, pts, counts=None):
        np = _np()
        for k, v in (counts or {}).items():
            self.counts[k] += v
        cell = pts["cell"]
        if len(cell) == 0:
            return
        first = pts["first"]
        self.paths += np.bincount(cell[first], minlength=N_CELLS)
        self.spots += np.bincount(cell[first], weights=pts["n"][first],
                                  minlength=N_CELLS).astype(np.int64)
        self.clamped += np.bincount(cell, weights=pts["clamped"],
                                    minlength=N_CELLS).astype(np.int64)
        la, lo = pts["lat"] * np.pi / 180, pts["lon"] * np.pi / 180
        for k, comp in enumerate((np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo),
                                  np.sin(la))):
            self.v[k] += np.bincount(cell, weights=comp, minlength=N_CELLS)
        # the highest floor per cell; ties: lower frequency, then shorter hop
        order = np.lexsort((pts["hop"], pts["f"], -pts["floor"], cell))
        c_sorted = cell[order]
        head = order[np.r_[True, c_sorted[1:] != c_sorted[:-1]]]
        c = cell[head]
        better = pts["floor"][head] > self.floor[c]
        c, head = c[better], head[better]
        self.floor[c] = pts["floor"][head]
        self.f[c] = pts["f"][head]
        self.hop[c] = pts["hop"][head]

    def rows(self, hour, source, built_at):
        """The table rows, one per cell with a control point, in cell order."""
        np = _np()
        out = []
        for c in np.nonzero(self.paths)[0]:
            x, y, z = self.v[:, c]
            lat = round(math.degrees(math.atan2(z, math.hypot(x, y))), 1)
            lon = round(math.degrees(math.atan2(y, x)), 1)
            lon = -180.0 if lon >= 180.0 else lon
            cla, clo = cell_centre(c)
            out.append({"hour_utc": int(hour), "source": source, "cell_lat": cla,
                        "cell_lon": clo, "floor_mhz": round(float(self.floor[c]), 4),
                        "f_mhz": round(float(self.f[c]), 6),
                        "hop_km": round(float(self.hop[c]), 1),
                        "paths": int(self.paths[c]), "spots": int(self.spots[c]),
                        "clamped": int(self.clamped[c]), "lat": lat, "lon": lon,
                        "built_at_utc": int(built_at)})
        return out


def cells_for_hour(chunks, heights):
    """Paths (an iterable of PATH_DTYPE record arrays) -> HourCells."""
    acc = HourCells()
    for paths in chunks:
        pts, counts = path_points(paths, heights)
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
            "toUInt32(count()) AS n FROM %s WHERE %s AND frequency >= %d AND frequency <= %d "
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


def window(now, since=None):
    """The completed hours a run rebuilds (publish.history_window over LOOKBACK_H): the
    previous and current UTC day, or from `since` (unix) on."""
    return publish.history_window(now, LOOKBACK_H, since)


def build_hour(src, source, hour, heights, chunk_paths=CHUNK_PATHS):
    """HourCells of one source and hour."""
    blocks = src.stream(path_sql(source, hour, hour + 3600))
    return cells_for_hour(chunks_of(blocks, chunk_paths), heights)


def source_row(hour, source, summary, counts, built_at):
    spots, bad = summary
    return {"hour_utc": int(hour), "source": source, "spots": int(spots),
            "paths": int(counts["paths"]),
            "kept": int(counts["paths"] - counts["short"] - counts["long"]),
            "dropped_short": int(counts["short"]), "dropped_long": int(counts["long"]),
            "dropped_bad": int(bad), "built_at_utc": int(built_at)}


def build_day(src, day_start, until, heights, built_at, sources=SOURCES, out=print,
              clock=None, chunk_paths=CHUNK_PATHS):
    """(cell rows, source rows) of one UTC day's completed hours before `until`."""
    import time
    clock = clock or time.monotonic
    np = _np()
    hours = list(range(day_start, min(day_start + 86400, until), 3600))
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
            _day_of(day_start), source, len(hours), n_paths, n_cells, clock() - t0))
    return cells, srows


def run(src, hosts, user, password, now=None, since=None, sources=SOURCES,
        retention_days=publish.HISTORY_RETENTION_DAYS, dry_run=False, timeout=120.0,
        urlopen=None, out=print, chunk_paths=CHUNK_PATHS):
    """One run.  Returns the failures as (host or 'source', table or day, message)."""
    now = publish.now_utc() if now is None else now
    built_at = int(now)
    win = window(now, since)
    if not win["days"]:
        out("iono-cells: no completed hour to build")
        return []
    chs = [(h, publish.ChHttp(h, user, password, timeout=timeout, urlopen=urlopen))
           for h in hosts]
    heights = read_heights(chs, win["since"], win["until"], out)
    n_hours = (win["until"] - win["since"]) // 3600
    missing = n_hours - len([h for h in heights if win["since"] <= h < win["until"]])
    if missing:
        early = _day_of(win["since"]) < IRI_FIRST_DAY
        out("iono_model_hourly lacks %d of %d hour(s): those reflect at %g km%s" % (
            missing, n_hours, H_ASSUMED_KM,
            " (the IRI grid starts %s)" % IRI_FIRST_DAY if early else ""))
    fails = []
    for day in win["days"]:
        try:
            cells, srows = build_day(src, day, win["until"], heights, built_at, sources,
                                     out=out, chunk_paths=chunk_paths)
        except Exception as e:
            msg = src.scrub(str(e) if isinstance(e, publish.PublishError)
                            else "%s: %s" % (type(e).__name__, e))
            fails.append(("source", _day_of(day).isoformat(), msg))
            out("%s: source read FAILED, day not written: %s" % (_day_of(day), msg))
            continue
        if dry_run:
            out("%s: dry run, would write %d cell rows and %d source rows" % (
                _day_of(day), len(cells), len(srows)))
            continue
        for host, ch in chs:
            for table, rows, schema in ((CELL_TABLE, cells, CELL_SCHEMA),
                                        (SOURCE_TABLE, srows, SOURCE_SCHEMA)):
                try:
                    n = publish.replace_days(ch, table, rows, [day],
                                             retention_days=retention_days, now=now,
                                             schema=schema, database=DATABASE)
                    out("%s %s %s: %d rows" % (host, table, _day_of(day), n))
                except Exception as e:
                    msg = ch.scrub(str(e) if isinstance(e, publish.PublishError)
                                   else "%s: %s" % (type(e).__name__, e))
                    fails.append((host, table, msg))
                    out("%s %s %s: FAILED: %s" % (host, table, _day_of(day), msg))
    return fails
