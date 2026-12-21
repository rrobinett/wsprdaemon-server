"""sigmondb_public.iono_cell_hourly and iono_source_hourly: hourly foF2 floors per 5-degree
square from worldwide WSPR and PSK Reporter spots and from CODAR ocean radars our stations
hear, and ceilings from WSPR misses (CEILINGS), for the public Ionosphere page.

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
  1.74 MHz under band 1).  For codar it goes on the group's centre: the 41-44 MHz radars
  stay out, uncounted, as off-HF spots do.
  codar  sigmondb.arrival, the CODAR (ocean radar) sweeps our stations hear: a path is one
        radar heard by one station in the hour (see CODAR below).

CODAR.  The question is only "did station S hear radar R by sky wave in this hour", so the
  job reads sigmondb.arrival (FINAL, as the publisher does), grouped by (hour, reporter,
  tx_id, group_key): every arrival row is one detection of one sweep, and an hour with any
  row means the station heard that group in that hour.  heard_state holds only the latest
  time per (reporter, tx_id, group_key), not the hours, so it cannot say this.  No arrival
  timing (delay_ns) is read: the absolute CODAR timing stays withheld and the floor does not
  need it.  HFDL rows and rows inside an active 'codar' or 'all' set-aside window stay out
  (publish._CODAR_KEPT, as for the public heard and ionosphere_hourly tables).
  - WHICH RADAR.  A path needs the radar's position, so only rows the registry attributes to
    one known radar count (codar_target):
      1. the row's own tx_id, when the registry holds that transmitter with kind 'codar' and
         a position; else
      2. sigmondb.attribution: in the latest default-policy run for the row's group_key, the
         rows that may name (attribution.row_names: a named status, a passed null test, a run
         no older than ATTRIB_MAX_AGE_H at this run's time) and list the row's reporter among
         their stations, with no co-sited alias, and whose window began before the hour
         ended.  Exactly one such radar names the pair; two or more leave it ambiguous.
    An unattributed group (the arrival's group_key alone; publish.match_group can narrow it
    to the sites sharing its centre and sweep, never to one) has no transmitter position, so
    it gives no path: its rows are skipped and counted, in spots_bad and in the run's log
    (unattributed, ambiguous, no position).  On 2026-12-01 no CODAR arrival carried a tx_id
    and no attribution run had ever named a radar, so codar writes source rows with every
    arrival in spots_bad, and no cells, until the registry names one.
  - ENDS.  The radar at its published position (publish.public_position: full precision, or
    a discovered row's grid4 centre), the station at its grid6 centre (publish.build_index,
    as receivers, heard and ionosphere_hourly place it); never the stored station position.
  - FREQUENCY.  The arrival's centre_hz, the group's centre, within 3 kHz of the radar's
    (publish.match_group); most radars sit at 4.4-5.3 MHz, some near 13, 16 and 25 MHz.
  - ONE PATH, ONE COUNT.  One path per (radar, station) and hour; spots = its arrival rows;
    a pair heard under several group_keys keeps the highest centre.  For INDEPENDENT PATHS
    each end counts by its grid6 square: co-sited stations (one coherence group, several
    reporter_ids) count as one receiver, as a shared locator does for spots.
  - GROUND WAVE.  CODAR ground wave reaches at most 150-250 km (paths.ground_range_km); the
    1,000 km cut (MIN_PATH_KM) drops every such path, as paths_short, so no ground-wave path
    reaches a floor.  The sporadic-E hold-back applies as for spots (the 25 MHz radars).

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

CEILINGS, WSPR ONLY.  A floor says the layer did at least this much; a ceiling says at most.
  A path that should have worked and did not suggests the F2 layer could not carry it: its
  maximum usable frequency stood under f, so foF2 at the bounce stayed under f cos(i), the
  same secant law as a floor.  But most misses come from something else: too little signal
  (power, antenna, noise at the receiver), the lower layer soaking up the signal by day, a
  receiver tuned elsewhere, a decoder that lost the signal under a stronger one.  Measured
  over 33 hours of 29 Nov - 1 Dec 2026, ceilings from every listened-for miss sat under the
  WSPR floors in the same square and hour in 80 % of squares (/var/tmp/wspr-ceilings-report.md).
  So a miss counts only when all of this holds (miss_pairs, miss_points):
  - THE TRANSMITTER SENT.  In the two-minute slot, at least MISS_TX_MIN_RX (2) receivers
    decoded it on that band.
  - THE RECEIVER LISTENED, on that band in that slot, and did not decode it.  Proof by noise:
    a wsprdaemon receiver logged its noise there (wsprdaemon.noise).  Proof by spots: it
    reported some other spot there (wspr.rx).  A pair counts when, in the hour, the
    receiver never decoded the transmitter on that band (in wspr.rx or wsprdaemon.spots),
    and missed it in at least MISS_MIN_NOISE_SLOTS (1) slot with noise proof or
    MISS_MIN_SPOT_SLOTS (3) slots with spot proof.  wsprdaemon receivers' misses proved far
    cleaner than the rest (report), hence the two thresholds.  A receiver with neither proof
    never makes a ceiling, however long the silence.
  - ONE HOP, 1,000 to 3,500 km, a ray above the horizon (not clamped).  A two-hop miss
    cannot say which bounce failed.
  - THE SKIP ZONE.  The miss runs shorter than every path heard on the same band with its
    bounce in the same square that hour.  A band limited by the layer fails short and works
    long; a miss longer than a path that worked more likely lacked signal.  (So a ceiling
    never contradicts a floor of its own band in its own square; the acceptance check tests
    it against the other bands, PSK Reporter and IRI.)
  - A BAND NEAR THE MUF.  Where the sun stands high, the MUF runs well above the low bands,
    so their misses come from absorption or weak signals, not from the layer.  The miss needs
    f >= CEIL_BAND_RULE's minimum for the solar zenith angle at its bounce, at the middle of
    the hour: 24 MHz with the sun within 50 deg of overhead, 18 MHz up to the horizon (90),
    10 MHz once it has set.  This rule rests on where the MUF usually lies, not on IRI, and
    it hides ceilings rather than inventing them on a day when the layer runs unusually low.
  A cell's misses give three values (HourCells.ceilings):
    ceiling_mhz      the lowest value v such that the misses at or below v come from at least
                     CEIL_MIN_ENDS (3) distinct transmitters and 3 distinct receivers (by
                     locator): the strict ceiling, ceil_f_mhz and ceil_hop_km that miss's.
    ceiling_p10_mhz  the 10th percentile of the cell's miss ceilings, from CEIL_P10_MIN_MISSES
                     (20) misses and 3 distinct transmitters and receivers, raised to ceiling_mhz
                     where that sits higher, so that one or two stations' misses cannot pull it
                     down on their own: the page's lead ceiling, where most misses allow.  Not a
                     strict bound.  (The raise halved the lead ceilings that sat under the lead
                     floor in the dry run, 2.7 % to 1.3 % of squares; report.)
    ceiling_min_mhz  the plain minimum.
  misses counts the cell's kept misses; iono_source_hourly's miss_pairs counts the proven
  single-hop misses before the skip-zone and band rules, miss_kept those after.  psk rows
  carry NULL ceilings and 0 misses: PSK Reporter records no listening.

DROPPED, and counted per hour and source in iono_source_hourly.  spots and spots_bad count
  spots; every paths_* column counts deduplicated paths:
  spots        every spot of the source's modes in the hour on HF or at frequency 0; for
               codar, every CODAR arrival row of the hour.
  spots_bad    of those, spots with an empty or invalid locator at either end (LOC_RE), a
               position out of range or exactly (0, 0), or frequency 0 (PSK Reporter's band
               -1: its band is unknown); for codar, the arrival rows that name no one radar
               with a position, or whose station has none (CODAR).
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
  tables, as iono_driver does.  Before it reads a host, a run that writes brings that host's
  tables up to the schema (migrate: ALTER TABLE ... ADD COLUMN IF NOT EXISTS for ADDED_COLUMNS);
  a host where that fails gets nothing written.  Stored hours from before the ceilings keep NULL
  ceilings until a run rebuilds them (the 03:25 run rebuilds yesterday; --from reaches further).  A day whose source read fails is not written, nor is a host's
  day whose stored rows cannot be read: the hosts keep their last rows.  Days older than the
  retention (365) go.  Neither table is in publish.ALL_TABLES; the daily Parquet export
  (export.py, JOB_TABLES) writes each day once LOOKBACK_H + 1 h have passed after it ends.

BAND CLOCKS.  The same run fills sigmondb_public.iono_bandclock_hourly (sigmondb/iono_bandclock.py)
  for every hour it rebuilds, plus any hour of a touched day that table lacks.  Its listening
  counts come from the ceilings' pairs (build_hour keeps them as acc.listen), so they cost no
  extra scan; its paths and SNR come from one query per source per 6 hours.  migrate creates the
  table where it is missing.  A failed band-clock read leaves that table as it stood and the cells
  written.

Credentials for the public hosts as the publisher's (CH_PUB_USER, CH_PUB_PASSWORD,
CH_PUB_HOSTS; the unit's EnvironmentFile); passwords go only into Basic auth headers and are
scrubbed from every message (publish.ChHttp).  public_web reads both tables through its grant
on sigmondb_public.* (sigmondb/sql/public_web_grants.sql).
"""
import hashlib
import json
import math
from datetime import date, datetime, timezone

from sigmondb import publish

CELL_TABLE = "iono_cell_hourly"
SOURCE_TABLE = "iono_source_hourly"
CLOCK_TABLE = "iono_bandclock_hourly"     # sigmondb/iono_bandclock.py
DATABASE = publish.DATABASE
CELL_SCHEMA = publish.SCHEMAS[CELL_TABLE]
SOURCE_SCHEMA = publish.SCHEMAS[SOURCE_TABLE]
SPOT_SOURCES = ("wspr", "psk")
SOURCES = SPOT_SOURCES + ("codar",)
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
# Ceilings (module docstring, CEILINGS), WSPR only.
CEIL_SOURCE = "wspr"
SLOT_S = 120                     # a WSPR slot
MISS_TX_MIN_RX = 2               # receivers that must decode a transmitter in a slot
MISS_MIN_NOISE_SLOTS = 1         # missed slots with a noise record ...
MISS_MIN_SPOT_SLOTS = 3          # ... or with other spots decoded
# (solar zenith at the bounce below this, deg; the lowest frequency whose miss counts, MHz)
CEIL_BAND_RULE = ((50.0, 24.0), (90.0, 18.0), (float("inf"), 10.0))
CEIL_MIN_ENDS = 3
CEIL_P10_MIN_MISSES = 20
CEIL_Q = 0.1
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


def wspr_band_v(khz):
    """The WSPR band of each frequency, as wspr.rx numbers it (MHz, rounded down; 13 for the
    22 m band at 13.55 MHz): the band key of the skip-zone rule.  Edges as _band_sql's."""
    np = _np()
    k = np.asarray(khz, dtype=np.int64)
    edges = np.array([2000, 4000, 6000, 8000, 11000, 14000, 15000, 19000, 22000, 25000])
    codes = np.array([1, 3, 5, 7, 10, 13, 14, 18, 21, 24, 28])
    return codes[np.searchsorted(edges, k, side="right")]


def solar_zenith_v(t_unix, lat, lon):
    """The sun's zenith angle, deg, at unix time t over (lat, lon): the Astronomical Almanac's
    low-precision formulas (as the page's solarPosition), good to about 0.01 deg."""
    np = _np()
    n = np.asarray(t_unix, dtype=np.float64) / 86400.0 + 2440587.5 - 2451545.0
    L = np.radians(np.mod(280.460 + 0.9856474 * n, 360))
    g = np.radians(np.mod(357.528 + 0.9856003 * n, 360))
    lam = L + np.radians(1.915) * np.sin(g) + np.radians(0.020) * np.sin(2 * g)
    eps = np.radians(23.439 - 4e-7 * n)
    dec = np.arcsin(np.sin(eps) * np.sin(lam))
    ra = np.arctan2(np.cos(eps) * np.sin(lam), np.cos(lam))
    gmst = np.mod(18.697374558 + 24.06570982441908 * n, 24)
    ha = np.radians(gmst * 15 + np.asarray(lon, dtype=np.float64)) - ra
    la = np.radians(np.asarray(lat, dtype=np.float64))
    cz = np.sin(la) * np.sin(dec) + np.cos(la) * np.cos(dec) * np.cos(ha)
    return np.degrees(np.arccos(np.clip(cz, -1.0, 1.0)))


def ceil_min_mhz_v(zenith):
    """CEIL_BAND_RULE: the lowest frequency whose miss counts, for each solar zenith angle."""
    np = _np()
    z = np.asarray(zenith, dtype=np.float64)
    out = np.full(z.shape, np.inf)
    for below, fmin in reversed(CEIL_BAND_RULE):
        out = np.where(z < below, fmin, out)
    return out


# txh, rxh as PATH_DTYPE's.  n_hit: slots of the hour in which the receiver decoded the
# transmitter on that band; n_noise, n_spot: slots it missed it while proven to listen.
MISS_DTYPE = [("tx_lat", "<f4"), ("tx_lon", "<f4"), ("rx_lat", "<f4"), ("rx_lon", "<f4"),
              ("khz", "<u4"), ("n_hit", "u1"), ("n_noise", "u1"), ("n_spot", "u1"),
              ("txh", "<u8"), ("rxh", "<u8")]
MISS_TXK_DTYPE = MISS_DTYPE + [("txk", "<u8")]


def miss_points(rows, heights, hour):
    """One hour's transmitter-receiver pairs (a numpy record array of MISS_DTYPE) -> (points,
    counts).  points: the kept misses (module docstring, CEILINGS), a dict of arrays: cell,
    lat, lon (the bounce), hop, f, ceiling, txh, rxh.  counts: miss_pairs (proven single-hop
    misses), miss_kept."""
    np = _np()
    tla, tlo = rows["tx_lat"].astype(np.float64), rows["tx_lon"].astype(np.float64)
    rla, rlo = rows["rx_lat"].astype(np.float64), rows["rx_lon"].astype(np.float64)
    khz = rows["khz"].astype(np.int64)
    f = khz / 1000.0
    d = gc_dist_km_v(tla, tlo, rla, rlo)
    one = (d >= MIN_PATH_KM) & (d <= SINGLE_HOP_MAX_KM)
    lat, lon = gc_point_v(tla, tlo, rla, rlo, 0.5)
    cell = cell_of_v(lat, lon)
    ceil, clamped = curved_floor_v(f, d, heights[cell])
    hit = rows["n_hit"] > 0
    proven = (rows["n_noise"] >= MISS_MIN_NOISE_SLOTS) | (rows["n_spot"] >= MISS_MIN_SPOT_SLOTS)
    miss = one & ~hit & proven
    # the skip zone: shorter than every path heard on the band with its bounce in the cell
    key = cell * 64 + wspr_band_v(khz)
    shortest = {}
    hk, hd = key[one & hit], d[one & hit]
    if len(hk):
        o = np.lexsort((hd, hk))
        hk, hd = hk[o], hd[o]
        first = np.r_[True, hk[1:] != hk[:-1]]
        shortest = dict(zip(hk[first].tolist(), hd[first].tolist()))
    dmin = np.array([shortest.get(k, np.inf) for k in key.tolist()]) if len(key) \
        else np.zeros(0)
    zen = solar_zenith_v(np.full(len(f), hour + 1800.0), lat, lon)
    kept = miss & ~clamped & (d < dmin) & (f >= ceil_min_mhz_v(zen))
    pts = {"cell": cell[kept], "lat": lat[kept], "lon": lon[kept], "hop": d[kept], "f": f[kept],
           "ceiling": ceil[kept], "txh": rows["txh"][kept], "rxh": rows["rxh"][kept]}
    return pts, {"miss_pairs": int(miss.sum()), "miss_kept": int(kept.sum())}


def ends_ceiling(ceils, txs, rxs, k=CEIL_MIN_ENDS):
    """The lowest v such that the misses with ceiling <= v come from at least k distinct
    transmitters and k distinct receivers, and the index of the miss that reaches it; or
    (None, None).  ceils in ascending order."""
    T, R = set(), set()
    for j in range(len(ceils)):
        T.add(txs[j])
        R.add(rxs[j])
        if len(T) >= k and len(R) >= k:
            return ceils[j], j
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
        self.miss_counts = {"miss_pairs": 0, "miss_kept": 0}
        self.misses = np.zeros(N_CELLS, dtype=np.int64)
        self.v_miss = np.zeros((3, N_CELLS))  # kept misses' bounces: a ceiling-only cell's
        self.miss_items = []
        # The band clocks' listening counts; only build_hour sets them (CEIL_SOURCE).  codar's
        # cells come from cells_for_hour alone, so the default must stand here.
        self.listen = None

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

    def add_misses(self, pts, counts=None):
        """Kept misses (miss_points) of the hour."""
        np = _np()
        for k, v in (counts or {}).items():
            self.miss_counts[k] += v
        cell = pts["cell"]
        if len(cell) == 0:
            return
        self.misses += np.bincount(cell, minlength=N_CELLS)
        la, lo = pts["lat"] * np.pi / 180, pts["lon"] * np.pi / 180
        for k, comp in enumerate((np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo),
                                  np.sin(la))):
            self.v_miss[k] += np.bincount(cell, weights=comp, minlength=N_CELLS)
        self.miss_items.append({k: pts[k] for k in ("cell", "ceiling", "f", "hop", "txh",
                                                     "rxh")})

    def ceilings(self):
        """{cell: (ceiling, f, hop, ceiling_min, ceiling_p10)}: ceiling None without
        CEIL_MIN_ENDS distinct ends (f, hop then the lowest miss's), p10 None under
        CEIL_P10_MIN_MISSES misses or CEIL_MIN_ENDS distinct ends, and never under ceiling."""
        np = _np()
        if not self.miss_items:
            return {}
        it = {k: np.concatenate([x[k] for x in self.miss_items]) for k in self.miss_items[0]}
        if len(it["cell"]) == 0:
            return {}
        # ascending ceiling per cell; ties: the higher frequency, then the shorter hop
        order = np.lexsort((it["hop"], -it["f"], it["ceiling"], it["cell"]))
        cell, ceil = it["cell"][order], it["ceiling"][order]
        f, hop = it["f"][order], it["hop"][order]
        txh, rxh = it["txh"][order], it["rxh"][order]
        starts = np.nonzero(np.r_[True, cell[1:] != cell[:-1]])[0]
        ends = np.r_[starts[1:], len(cell)]
        out = {}
        for s, e in zip(starts.tolist(), ends.tolist()):
            seg = ceil[s:e]
            n = e - s
            tx, rx = txh[s:e].tolist(), rxh[s:e].tolist()
            v, j = ends_ceiling(seg.tolist(), tx, rx)
            p10 = None
            if n >= CEIL_P10_MIN_MISSES and len(set(tx)) >= CEIL_MIN_ENDS and \
                    len(set(rx)) >= CEIL_MIN_ENDS:
                q = CEIL_Q * (n - 1)
                lo = int(math.floor(q))
                p10 = float(seg[lo] + (seg[min(lo + 1, n - 1)] - seg[lo]) * (q - lo))
                p10 = max(p10, v)       # v exists: the cell has CEIL_MIN_ENDS distinct ends
            jj = 0 if j is None else j
            out[int(cell[s])] = (v, float(f[s + jj]), float(hop[s + jj]), float(seg[0]), p10)
        return out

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
        hop_km 0.  A cell with kept misses but no path carries ceilings alone: paths 0, the
        floors NULL, its position the misses' bounces."""
        np = _np()
        fl = self.floors()
        ce = self.ceilings()
        out = []

        def r4(x):
            return None if x is None else round(x, 4)
        for c in np.nonzero(self.paths + self.es_paths + self.misses)[0]:
            x, y, z = self.v[:, c] if self.paths[c] else self.v_es[:, c] if self.es_paths[c] \
                else self.v_miss[:, c]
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
            cv, cf, ch, cmin, cp10 = ce.get(int(c), (None, 0.0, 0.0, None, None))
            out[-1].update({"ceiling_mhz": r4(cv), "ceiling_min_mhz": r4(cmin),
                            "ceiling_p10_mhz": r4(cp10), "ceil_f_mhz": round(float(cf), 6),
                            "ceil_hop_km": round(float(ch), 1),
                            "misses": int(self.misses[c])})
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


def _band_sql(col):
    """wspr_band_v in SQL, on a frequency in Hz."""
    return ("multiIf(%(c)s < 2000000, 1, %(c)s < 4000000, 3, %(c)s < 6000000, 5, %(c)s < 8000000, "
            "7, %(c)s < 11000000, 10, %(c)s < 14000000, 13, %(c)s < 15000000, 14, %(c)s < "
            "19000000, 18, %(c)s < 22000000, 21, %(c)s < 25000000, 24, 28)" % {"c": col})


# wsprdaemon.noise names bands in metres; the 'eu' variants share their band.
NOISE_BANDS = (("160", 1), ("80", 3), ("80eu", 3), ("60", 5), ("60eu", 5), ("40", 7),
               ("30", 10), ("22", 13), ("20", 14), ("17", 18), ("15", 21), ("12", 24),
               ("10", 28))


# The three reads behind the misses, one scan of each table per hour (miss_pairs joins them):
#   heard  wspr.rx per (band, transmitter, receiver): the slots the receiver decoded the
#          transmitter in, the ends' positions, kHz, and hashes of the callsigns (to match the
#          other tables; cityHash64 of the upper-cased sign) and of the locators (independence);
#   wd     wsprdaemon.spots per (band, transmitter, receiver): the slots, the same callsign hashes
#          (wsprdaemon receivers' decodes that never reached WSPRnet still count as heard);
#   noise  wsprdaemon.noise per (band, site): the slots a wsprdaemon receiver logged its noise in;
#          its site hashes like a WSPRnet reporter's sign (2026-11-30: 79 of 90 sites match).
# Each slot is one bit of a UInt32 (30 slots an hour).  Callsigns and sites stay in the queries.
MISS_HEARD_DTYPE = [("tx_lat", "<f4"), ("tx_lon", "<f4"), ("rx_lat", "<f4"), ("rx_lon", "<f4"),
                    ("khz", "<u4"), ("b", "u1"), ("mask", "<u4"), ("txk", "<u8"), ("rxk", "<u8"),
                    ("txh", "<u8"), ("rxh", "<u8")]
MISS_WD_DTYPE = [("b", "u1"), ("mask", "<u4"), ("txk", "<u8"), ("rxk", "<u8")]
MISS_NOISE_DTYPE = [("b", "u1"), ("mask", "<u4"), ("rxk", "<u8")]


def _slot_sql(a):
    return "groupBitOr(bitShiftLeft(toUInt32(1), toUInt8(intDiv(toUInt32(time) - %d, %d))))" % (
        int(a), SLOT_S)


def miss_heard_sql(a, b):
    """wspr.rx over [a, b), one hour, per (band, transmitter, receiver): MISS_HEARD_DTYPE."""
    t = "time >= toDateTime(%d) AND time < toDateTime(%d)" % (int(a), int(b))
    return ("/* iono_cells:miss_heard */ SELECT toFloat32(any(tx_lat)), toFloat32(any(tx_lon)), "
            "toFloat32(any(rx_lat)), toFloat32(any(rx_lon)), "
            "toUInt32(round(median(frequency) / 1000)), toUInt8(%s) AS b, %s, "
            "cityHash64(upper(tx_sign)) AS txk, cityHash64(upper(rx_sign)) AS rxk, "
            "cityHash64(upper(any(tx_loc))), cityHash64(upper(any(rx_loc))) FROM wspr.rx WHERE %s "
            "AND frequency >= %d AND frequency <= %d AND %s GROUP BY b, txk, rxk FORMAT RowBinary"
            % (_band_sql("frequency"), _slot_sql(a), t, HF_MIN_HZ, HF_MAX_HZ, GOOD))


def miss_wd_sql(a, b):
    """wsprdaemon.spots over [a, b) per (band, transmitter, receiver): MISS_WD_DTYPE."""
    t = "time >= toDateTime(%d) AND time < toDateTime(%d)" % (int(a), int(b))
    return ("/* iono_cells:miss_wd */ SELECT toUInt8(%s) AS b, %s, cityHash64(upper(tx_sign)) AS "
            "txk, cityHash64(upper(rx_sign)) AS rxk FROM wsprdaemon.spots WHERE %s AND "
            "frequency >= %d AND frequency <= %d GROUP BY b, txk, rxk FORMAT RowBinary"
            % (_band_sql("frequency"), _slot_sql(a), t, HF_MIN_HZ, HF_MAX_HZ))


def miss_noise_sql(a, b):
    """wsprdaemon.noise over [a, b) per (band, site): MISS_NOISE_DTYPE."""
    t = "time >= toDateTime(%d) AND time < toDateTime(%d)" % (int(a), int(b))
    nb = "multiIf(" + ", ".join("band = '%s', %d" % x for x in NOISE_BANDS) + ", 0)"
    return ("/* iono_cells:miss_noise */ SELECT toUInt8(%s) AS b, %s, cityHash64(upper(site)) AS "
            "rxk FROM wsprdaemon.noise WHERE %s GROUP BY b, rxk HAVING b > 0 FORMAT RowBinary"
            % (nb, _slot_sql(a), t))


def _groups(*keys):
    """Sort order and group starts of rows by the given key columns."""
    np = _np()
    order = np.lexsort(tuple(reversed(keys)))
    ks = [k[order] for k in keys]
    new = np.zeros(len(order), dtype=bool)
    if len(order):
        new[0] = True
        for k in ks:
            new[1:] |= k[1:] != k[:-1]
    return order, np.nonzero(new)[0]


def miss_pairs(heard, wd, noise, min_km=MIN_PATH_KM, max_km=SINGLE_HOP_MAX_KM, rx_keys=None,
               with_txk=False):
    """The three reads of one hour -> MISS_DTYPE rows: every pair of a transmitter on the air
    (MISS_TX_MIN_RX receivers decoded it in a slot, on that band) and a receiver proven to listen
    on that band (it decoded something there, or logged noise there), min_km (MIN_PATH_KM) to
    max_km (SINGLE_HOP_MAX_KM) apart, with the slots it decoded the transmitter in and the slots
    it missed it while proven to listen, by noise (n_noise) or by other spots (n_spot); rows with
    neither stay out.  A receiver needs a position, so one that decoded nothing on any band that
    hour drops out, noise or not.  rx_keys, a set of receiver keys (cityHash64 of the upper-cased
    sign), keeps only those receivers' pairs; every receiver still counts towards a
    transmitter being on the air (the view from here, sigmondb/reach_evidence.py).  with_txk
    returns MISS_TXK_DTYPE rows: MISS_DTYPE's plus txk, the transmitter's key (cityHash64 of the
    upper-cased sign), which names the transmitter whatever locator it sent."""
    np = _np()
    dtype = MISS_TXK_DTYPE if with_txk else MISS_DTYPE
    out = np.zeros(0, dtype=dtype)
    if len(heard) == 0:
        return out
    keep_rx = None if rx_keys is None else {int(k) for k in rx_keys}
    bits = np.arange(30, dtype=np.uint32)
    hb, htx, hrx, hm = heard["b"], heard["txk"], heard["rxk"], heard["mask"]
    # transmitters on the air, per (band, tx): slots where >= MISS_TX_MIN_RX receivers decoded it
    o, st = _groups(hb, htx)
    per_slot = ((hm[o][:, None] >> bits) & 1).astype(np.int32)
    cnt = np.add.reduceat(per_slot, st, axis=0)
    tmask = ((cnt >= MISS_TX_MIN_RX).astype(np.uint32) << bits).sum(axis=1).astype(np.uint32)
    # the transmitter's frequency: the median of its pairs' kHz; position: its first pair's
    tx_b, tx_k = hb[o][st], htx[o][st]
    en = np.r_[st[1:], len(o)]
    khz = np.empty(len(st), dtype=np.uint32)
    k_sorted = heard["khz"][o]
    for g, (s0, e0) in enumerate(zip(st.tolist(), en.tolist())):
        khz[g] = int(np.sort(k_sorted[s0:e0])[(e0 - s0 - 1) // 2])
    first = o[st]
    tx_lat, tx_lon = heard["tx_lat"][first], heard["tx_lon"][first]
    tx_h = heard["txh"][first]
    # receivers: position from their first row on any band; per (band, rx) the slots decoded
    ro, rst = _groups(hrx)
    rx_pos = {int(k): int(i) for k, i in zip(hrx[ro][rst].tolist(), ro[rst].tolist())}
    o2, st2 = _groups(hb, hrx)
    smask = np.bitwise_or.reduceat(hm[o2], st2) if len(o2) else np.zeros(0, dtype=np.uint32)
    lis = {}
    for b_, r_, m_ in zip(hb[o2][st2].tolist(), hrx[o2][st2].tolist(), smask.tolist()):
        lis[(b_, r_)] = [m_, 0]
    for b_, r_, m_ in zip(noise["b"].tolist(), noise["rxk"].tolist(), noise["mask"].tolist()):
        if r_ in rx_pos:
            lis.setdefault((b_, r_), [0, 0])[1] |= m_
    # heard pairs: WSPRnet's decodes and wsprdaemon's own
    hmask = {}
    for b_, t_, r_, m_ in zip(hb.tolist(), htx.tolist(), hrx.tolist(), hm.tolist()):
        hmask[(b_, t_, r_)] = m_
    for b_, t_, r_, m_ in zip(wd["b"].tolist(), wd["txk"].tolist(), wd["rxk"].tolist(),
                              wd["mask"].tolist()):
        hmask[(b_, t_, r_)] = hmask.get((b_, t_, r_), 0) | m_
    parts = []
    for band in sorted(set(tx_b.tolist())):
        ti = np.nonzero((tx_b == band) & (tmask != 0))[0]
        lr = [(r_, v) for (b_, r_), v in lis.items()
              if b_ == band and (keep_rx is None or r_ in keep_rx)]
        if not len(ti) or not lr:
            continue
        rk = np.array([r_ for r_, _ in lr], dtype=np.uint64)
        rs = np.array([v[0] for _, v in lr], dtype=np.uint32)
        rn = np.array([v[1] for _, v in lr], dtype=np.uint32)
        ri = np.array([rx_pos[int(r_)] for r_ in rk.tolist()])
        rla, rlo = heard["rx_lat"][ri], heard["rx_lon"][ri]
        T, R = np.meshgrid(ti, np.arange(len(rk)), indexing="ij")
        T, R = T.ravel(), R.ravel()
        d = gc_dist_km_v(tx_lat[T], tx_lon[T], rla[R], rlo[R])
        keep = (d >= min_km) & (d <= max_km) & (tx_k[T] != rk[R])
        T, R = T[keep], R[keep]
        if not len(T):
            continue
        h = np.array([hmask.get((band, t_, r_), 0) for t_, r_ in
                      zip(tx_k[T].tolist(), rk[R].tolist())], dtype=np.uint32)
        tm = tmask[T]
        n_hit = np.bitwise_count(h)
        n_noise = np.bitwise_count(tm & rn[R] & ~h)
        n_spot = np.bitwise_count(tm & rs[R] & ~h)
        sel = (n_hit > 0) | (n_noise > 0) | (n_spot > 0)
        rows = np.zeros(int(sel.sum()), dtype=dtype)
        T, R = T[sel], R[sel]
        rows["tx_lat"], rows["tx_lon"] = tx_lat[T], tx_lon[T]
        rows["rx_lat"], rows["rx_lon"] = rla[R], rlo[R]
        rows["khz"] = khz[T]
        rows["n_hit"], rows["n_noise"], rows["n_spot"] = n_hit[sel], n_noise[sel], n_spot[sel]
        rows["txh"] = tx_h[T]
        rows["rxh"] = heard["rxh"][ri[R]]
        if with_txk:
            rows["txk"] = tx_k[T]
        parts.append(rows)
    return np.concatenate(parts) if parts else out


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


def chunks_of(blocks, chunk_paths=CHUNK_PATHS, dtype=PATH_DTYPE):
    """Byte blocks of RowBinary rows -> record arrays (PATH_DTYPE, or MISS_DTYPE) of up to
    chunk_paths rows.  Raises IonoCellsError when the bytes do not end on a whole row."""
    np = _np()
    dt = np.dtype(dtype)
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


# --- codar: radars our stations hear (module docstring, CODAR) ------------------------------

CODAR_KIND = "codar"
# Why a CODAR arrival row gives no path; each counts in spots_bad and in the run's log.
CODAR_SKIPS = ("unattributed", "ambiguous", "no_tx_position", "no_station_position")


def codar_sql(a, b):
    """Per (hour, reporter, tx_id, group_key) of [a, b): the CODAR arrival rows and the
    group's centre.  Time first; then the HF cut on the centre and publish._CODAR_KEPT (no
    HFDL, no set-aside window)."""
    return ("/* iono_cells:codar */ SELECT toUInt32(toStartOfHour(time)) AS hour, reporter_id, "
            "tx_id, group_key, max(centre_hz) AS centre, count() AS n FROM sigmondb.arrival "
            "FINAL WHERE time >= toDateTime(%d) AND time < toDateTime(%d) AND centre_hz >= %d "
            "AND centre_hz <= %d AND %s GROUP BY hour, reporter_id, tx_id, group_key "
            "FORMAT JSONEachRow" % (int(a), int(b), HF_MIN_HZ, HF_MAX_HZ, publish._CODAR_KEPT))


def _registry_sql(table):
    return ("/* iono_cells:registry */ SELECT %s FROM sigmondb.%s FINAL FORMAT JSONEachRow"
            % (", ".join(publish.SOURCE_COLUMNS[table]), table))


# The latest default-policy run per group_key; row_names then checks status, null and age.
ATTRIBUTION_SQL = (
    "/* iono_cells:attribution */ SELECT group_key, tx_id, alias_tx_ids, status, mode_policy, "
    "reporter_ids, p_null, toUInt32(run_at) AS run_at, toUInt32(window_from) AS window_from "
    "FROM sigmondb.attribution WHERE mode_policy = 'default' AND (group_key, run_at) IN ("
    "SELECT group_key, max(run_at) FROM sigmondb.attribution WHERE mode_policy = 'default' "
    "GROUP BY group_key) FORMAT JSONEachRow")


def _json_rows(text):
    return [json.loads(ln) for ln in text.splitlines() if ln.strip()]


def read_codar_registry(src):
    """{"index": publish.build_index (stations at their grid6 centre, transmitters at their
    published position), "attribution": the latest default-policy run's rows per group}."""
    source = {t: _json_rows(src.run(_registry_sql(t)))
              for t in ("transmitter", "receiver", "waveform")}
    return {"index": publish.build_index(source),
            "attribution": _json_rows(src.run(ATTRIBUTION_SQL))}


def _naive(unix):
    return datetime.fromtimestamp(int(unix), timezone.utc).replace(tzinfo=None)


def attributed_names(attribution, now):
    """{(group_key, reporter_id): [(tx_id, window_from)]} from the rows that may name
    (attribution.row_names at `now`, unix) and carry no co-sited alias."""
    from sigmondb.attribution import row_names
    t = _naive(now)
    out = {}
    for r in attribution or ():
        if not r.get("tx_id") or r.get("alias_tx_ids"):
            continue
        if not row_names(dict(r, run_at=_naive(r["run_at"])), t):
            continue
        for rid in r.get("reporter_ids") or ():
            out.setdefault((r["group_key"], rid), []).append(
                (r["tx_id"], int(r.get("window_from") or 0)))
    return out


def codar_target(row, index, names):
    """(tx_id, None) for an arrival aggregate row (hour, reporter_id, tx_id, group_key) the
    registry attributes to one radar with a position, else (None, why), why in CODAR_SKIPS."""
    tx_id = row.get("tx_id") or ""
    if not tx_id:
        cand = {t for t, wf in names.get((row.get("group_key"), row.get("reporter_id")), ())
                if wf < int(row["hour"]) + 3600}
        if not cand:
            return None, "unattributed"
        if len(cand) > 1:
            return None, "ambiguous"
        tx_id = cand.pop()
    t = index["txs"].get(tx_id)
    if t is None or t.get("kind") != CODAR_KIND:
        return None, "unattributed"
    if t.get("lat") is None or t.get("lon") is None:
        return None, "no_tx_position"
    if row.get("reporter_id") not in index["stations"]:
        return None, "no_station_position"
    return tx_id, None


def _h64(text):
    return int.from_bytes(hashlib.blake2b(text.encode(), digest_size=8).digest(), "little")


def codar_paths(rows, registry, now):
    """Arrival aggregate rows -> ({hour: PATH_DTYPE array}, {hour: (spots, bad)},
    {hour: {why: rows}}, {hour: {(tx_id, reporter_id): n}}).  One path per (radar, station)
    and hour; its ends at the radar's published position and the station's grid6 centre; the
    independence keys hash each end's grid6 square."""
    np = _np()
    index = registry["index"]
    names = attributed_names(registry.get("attribution"), now)
    paths, summary, skips = {}, {}, {}
    for r in rows:
        h, n = int(r["hour"]), int(r["n"])
        spots, bad = summary.get(h, (0, 0))
        tx_id, why = codar_target(r, index, names)
        if tx_id is None:
            summary[h] = (spots + n, bad + n)
            s = skips.setdefault(h, {})
            s[why] = s.get(why, 0) + n
            continue
        summary[h] = (spots + n, bad)
        key = (tx_id, r["reporter_id"])
        p = paths.setdefault(h, {}).get(key)
        khz = int(round(float(r["centre"]) / 1000.0))
        if p is None:
            paths[h][key] = [khz, n]
        else:
            p[0], p[1] = max(p[0], khz), p[1] + n
    out = {}
    for h, pp in paths.items():
        arr = np.zeros(len(pp), dtype=PATH_DTYPE)
        for k, ((tx_id, rid), (khz, n)) in enumerate(sorted(pp.items())):
            t, st = index["txs"][tx_id], index["stations"][rid]
            arr[k] = (t["lat"], t["lon"], st[0], st[1], khz, n,
                      _h64(publish.latlon_to_grid6(t["lat"], t["lon"])),
                      _h64(publish.latlon_to_grid6(st[0], st[1])))
        out[h] = arr
    pairs = {h: {k: v[1] for k, v in pp.items()} for h, pp in paths.items()}
    return out, summary, skips, pairs


def read_codar(src, a, b, now):
    """codar_paths over [a, b), read from wd30's sigmondb."""
    rows = _json_rows(src.run(codar_sql(a, b)))
    return codar_paths(rows, read_codar_registry(src), now)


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


# Columns added after the tables first went live (2026-12-01, ceilings).  They sit last in the
# schemas, so ALTER TABLE ... ADD COLUMN, which appends, gives a live table the same column
# order as a fresh CREATE; REPLACE PARTITION from the stage needs the same structure.
ADDED_COLUMNS = {
    CELL_TABLE: ("ceiling_mhz", "ceiling_min_mhz", "ceiling_p10_mhz", "ceil_f_mhz",
                 "ceil_hop_km", "misses"),
    SOURCE_TABLE: ("miss_pairs", "miss_kept"),
    CLOCK_TABLE: ("usual_paths", "usual_share"),      # 2026-12-02, iono_bandclock USUAL PATHS
}


def migrate_sql(table):
    """ALTER TABLE statements that bring an older live table up to the schema: each added
    column, IF NOT EXISTS, with its type's default for the rows already there (NULL for the
    ceilings, 0 for the counts: no ceiling known).  Metadata only: no part gets rewritten."""
    types = dict(publish.SCHEMAS[table])
    return ["ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS `%s` %s" % (DATABASE, table, c, types[c])
            for c in ADDED_COLUMNS[table]]


def migrate(ch):
    """Run migrate_sql for both tables on one host, where they exist; create the band clocks'
    table where it is missing (empty; the run then rebuilds its touched days), and bring an
    older one up to the schema the same way."""
    for table in (CELL_TABLE, SOURCE_TABLE):
        if _exists(ch, table):
            for sql in migrate_sql(table):
                ch.run(sql)
    ch.run(publish._history_create_sql(CLOCK_TABLE, CLOCK_TABLE, publish.SCHEMAS[CLOCK_TABLE],
                                       DATABASE, if_not_exists=True))
    for sql in migrate_sql(CLOCK_TABLE):
        ch.run(sql)


def _exists(ch, table):
    return ch.run("EXISTS TABLE %s.%s" % (DATABASE, table)).strip() == "1"


def stored_hours(ch, a, b, table=SOURCE_TABLE):
    """{(hour, source)} that `table` (iono_source_hourly) holds over [a, b) on one host."""
    if not _exists(ch, table):
        return set()
    out = set()
    for line in ch.run("/* iono_cells:stored_hours */ SELECT DISTINCT toUInt32(hour_utc) AS h, "
                       "source FROM %s.%s WHERE hour_utc >= %d AND hour_utc < %d FORMAT TSV"
                       % (DATABASE, table, int(a), int(b))).splitlines():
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


def read_misses(src, hour):
    """The pair rows of one hour (miss_pairs over its three reads), as MISS_DTYPE."""
    np = _np()

    def read(sql, dtype):
        parts = list(chunks_of(src.stream(sql), 1 << 30, dtype))
        return np.concatenate(parts) if parts else np.zeros(0, dtype=dtype)
    a, b = hour, hour + 3600
    return miss_pairs(read(miss_heard_sql(a, b), MISS_HEARD_DTYPE),
                      read(miss_wd_sql(a, b), MISS_WD_DTYPE),
                      read(miss_noise_sql(a, b), MISS_NOISE_DTYPE))


def build_hour(src, source, hour, heights, chunk_paths=CHUNK_PATHS):
    """HourCells of one source and hour; for CEIL_SOURCE, with its ceilings, and the band
    clocks' listening counts from the same pairs (acc.listen, iono_bandclock.listening)."""
    from sigmondb import iono_bandclock
    blocks = src.stream(path_sql(source, hour, hour + 3600))
    acc = cells_for_hour(chunks_of(blocks, chunk_paths), heights)
    acc.listen = None
    if source == CEIL_SOURCE:
        pairs = read_misses(src, hour)
        acc.add_misses(*miss_points(pairs, heights, hour))
        acc.listen = iono_bandclock.listening(pairs)
    return acc


def source_row(hour, source, summary, counts, built_at):
    spots, bad = summary
    return {"hour_utc": int(hour), "source": source, "spots": int(spots),
            "spots_bad": int(bad), "paths": int(counts["paths"]),
            "paths_kept": int(counts["paths"] - counts["short"] - counts["long"]
                              - counts["es"]),
            "paths_short": int(counts["short"]), "paths_long": int(counts["long"]),
            "paths_es": int(counts["es"]), "built_at_utc": int(built_at),
            "miss_pairs": int(counts.get("miss_pairs", 0)),
            "miss_kept": int(counts.get("miss_kept", 0))}


def build_hours(src, hours, heights, built_at, sources=SOURCES, out=print, clock=None,
                chunk_paths=CHUNK_PATHS, listen=None):
    """(cell rows, source rows) of the given hours (all in one UTC day).  listen, a dict, gains
    {hour: the band clocks' listening counts} for CEIL_SOURCE."""
    import time
    clock = clock or time.monotonic
    np = _np()
    cells, srows = [], []
    for source in sources:
        t0 = clock()
        if source == "codar":
            cpaths, summary, skips, _pairs = read_codar(src, hours[0], hours[-1] + 3600,
                                                        built_at)
            skipped = {}
            for h in hours:
                for why, n in skips.get(h, {}).items():
                    skipped[why] = skipped.get(why, 0) + n
            if skipped:
                out("%s codar: skipped arrival rows: %s" % (_day_of(hours[0]), ", ".join(
                    "%s %d" % (w, skipped[w]) for w in CODAR_SKIPS if w in skipped)))
        else:
            summary = read_summary(src, source, hours[0], hours[-1] + 3600)
        n_cells = n_paths = 0
        for h in hours:
            hm = heights.get(h, np.full(N_CELLS, H_ASSUMED_KM))
            if source == "codar":
                acc = cells_for_hour([cpaths.get(h, np.zeros(0, dtype=PATH_DTYPE))], hm)
            else:
                acc = build_hour(src, source, h, hm, chunk_paths)
            rows = acc.rows(h, source, built_at)
            if listen is not None and acc.listen is not None:
                listen[h] = acc.listen
            cells += rows
            srows.append(source_row(h, source, summary.get(h, (0, 0)),
                                    dict(acc.counts, **acc.miss_counts), built_at))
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
    clock_lack = set()
    live = []
    for host, ch in chs:      # an hour a host lacks is rebuilt, not left empty
        try:
            if not dry_run:
                migrate(ch)
        except Exception as e:
            host_failed(host, ch, "migrate", e)
            continue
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
        try:
            have_c = stored_hours(ch, days[0], days[-1] + 86400, CLOCK_TABLE)
        except Exception as e:
            host_failed(host, ch, "stored hours %s" % CLOCK_TABLE, e)
            have_c = None
        if have_c is not None:
            clock_lack |= {h for d in days for h in range(d, min(d + 86400, until), 3600)
                           if any((h, s) not in have_c for s in sources)}
    first = min(rebuild)
    heights = read_heights(live or chs, first, until, out)
    n_hours = len(rebuild)
    missing = len([h for h in rebuild if h not in heights])
    if missing:
        early = _day_of(first) < IRI_FIRST_DAY
        out("iono_model_hourly lacks %d of %d hour(s): those reflect at %g km%s" % (
            missing, n_hours, H_ASSUMED_KM,
            " (the IRI grid starts %s)" % IRI_FIRST_DAY if early else ""))
    listen = {}
    for day in days:
        todo = sorted(h for h in rebuild if day <= h < day + 86400)
        keep = [h for h in range(day, min(day + 86400, until), 3600) if h not in rebuild]
        try:
            cells, srows = build_hours(src, todo, heights, built_at, sources, out=out,
                                       chunk_paths=chunk_paths, listen=listen)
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
    clock_hours = rebuild | (clock_lack - rebuild)
    if clock_lack - rebuild:
        out("%s lacks %d hour(s) the cells keep; rebuilding them" % (
            CLOCK_TABLE, len(clock_lack - rebuild)))
    run_clock(src, live, days, sorted(clock_hours), until, listen, built_at, sources,
              retention_days, now, dry_run, fails, out, host_failed)
    return fails


def run_clock(src, live, days, hours, until, listen, built_at, sources, retention_days, now,
              dry_run, fails, out, host_failed):
    """The band clocks of one run (sigmondb/iono_bandclock.py): rows for `hours`, then each
    touched day swapped in whole on every live host, its other hours read back as stored.  A
    failed read writes no clock day; the cells stay written."""
    from sigmondb import iono_bandclock
    try:
        rows = iono_bandclock.build(src, hours, listen, built_at, sources, out=out)
    except Exception as e:
        msg = src.scrub(str(e) if isinstance(e, publish.PublishError)
                        else "%s: %s" % (type(e).__name__, e))
        fails.append(("source", CLOCK_TABLE, msg))
        out("%s: source read FAILED, nothing written: %s" % (CLOCK_TABLE, msg))
        return
    hours = set(hours)
    for day in days:
        todo = [r for r in rows if day <= r["hour_utc"] < day + 86400]
        keep = [h for h in range(day, min(day + 86400, until), 3600) if h not in hours]
        if dry_run:
            out("%s: dry run, would write %d band-clock rows for %d hour(s), keeping %d" % (
                _day_of(day), len(todo), len([h for h in hours if day <= h < day + 86400]),
                len(keep)))
            continue
        for host, ch in live:
            try:
                kept = read_stored(ch, CLOCK_TABLE, day, keep)
                n = publish.replace_days(ch, CLOCK_TABLE, kept + todo, [day],
                                         retention_days=retention_days, now=now,
                                         schema=publish.SCHEMAS[CLOCK_TABLE], database=DATABASE)
                out("%s %s %s: %d rows" % (host, CLOCK_TABLE, _day_of(day), n))
            except Exception as e:
                host_failed(host, ch, CLOCK_TABLE, e)
