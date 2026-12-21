"""sigmondb_public.iono_bandclock_hourly: band clocks for the public Ionosphere page.  Per UTC
hour, region, amateur band and source: which paths the band carried over the region, how
strong they ran against their own usual level, and, for WSPR, which listening receivers heard
nothing.  Built by the iono-cells job (iono_cells.run), from the same sources.

REGIONS.  Thirteen boxes a reader recognises (REGIONS), each a whole number of the floors'
  5-degree cells, none overlapping.  A 5-degree cell holds too few paths per band and hour for
  a clock; these boxes hold hundreds to thousands an hour where WSPR and FT8 stations crowd
  (Europe, North America) and tens elsewhere (/var/tmp/band-clocks-report.md, coverage).
  A box spans 15 to 70 degrees of longitude, so the terminator takes one to four hours to
  cross it; the page marks sunrise and sunset at the box's centre.

A PATH JOINS A REGION by its one bounce.  Only one-hop paths count: 1,000 to 3,500 km
  (iono_cells.MIN_PATH_KM, SINGLE_HOP_MAX_KM), the bounce at the great-circle midpoint, as
  the floors and ceilings place it.  A two-hop path cannot say which of its bounces let it
  through or held it back, so it stays off the clocks.  Possible sporadic E (21 MHz and up,
  under 2,300 km: iono_cells.ES_MIN_MHZ, ES_MAX_KM) stays out of every measure and is
  counted in es_paths.

BANDS.  wspr.rx's band numbers, MHz rounded down (iono_cells.wspr_band_v): 1 (160 m), 3, 5,
  7, 10, 13 (11 to 14 MHz: 22 m), 14, 18, 21, 24, 28 (10 m).  HF only, 1.8 to 30 MHz.

A PATH within an hour: one transmitter locator, one receiver locator, one band and, for PSK
  Reporter, one mode; its SNR, the mean of its spots' SNR that hour.

THE MEASURE: SNR AGAINST THE PATH'S OWN USUAL.  SNR depends on the stations as much as on the
  ionosphere: power, antennas, the receiver's noise.  So each path's SNR in the hour is
  compared with the median of its own hourly SNR over the trailing 24 hours (that hour and the
  23 before it), when it was heard in at least ANOM_MIN_HOURS (3) of them; anom_db is the
  median of those differences over the region's paths, from ANOM_MIN_PATHS (3) such paths.
  Stations cancel: a path that always runs 20 dB strong runs 0 dB against itself.  Measured
  over 29 Nov - 1 Dec 2026 (69 hours, 13 regions), the times this measure crossed -6 dB fell
  within two hours of sunrise or sunset at the region's centre in 51 % of 307 crossings,
  against 32 % for random times; the raw median SNR managed 36 %, little better than chance.
  80 m faded a median 0.7 h after sunrise and recovered 0.5 h before sunset; 20 m faded 2.6 h
  after sunset (report).  WSPR (2.5 kHz reference bandwidth, -28 dB floor) and PSK
  Reporter (FT8 near -21 dB, CW skimmers in their own bandwidth) never pool raw SNR: snr_med
  holds the raw median per source, from WSPR's spots, or from PSK Reporter's FT8 spots only;
  the anomaly, a difference against the same path in the same mode, means the same in both.
  The baseline counts only hours a path was heard: a band shut all night gives no night hours.
  Late spots and the 24-hour window make a rebuilt hour's anomaly move by a few tenths.

NOISE.  wsprdaemon receivers log their noise with each spot (wsprdaemon.spots.rms_noise).
  For those spots, snr + rms_noise gives the signal's level at the antenna, free of the
  receiver's own noise rising and falling through the day (atmospheric noise on the low bands
  at night, above all).  level_anom_db is the same anomaly, on that level, over the region's
  wsprdaemon paths ('wspr' rows only; level_paths of them).  Measured over the same days it
  separated day from night better on 30, 20, 17 and 15 m and worse on 40 and 80 m than the
  plain SNR anomaly: the page leads with anom_db and shows this beside it.

LISTENING (WSPR only), from the ceilings' pairs (iono_cells.miss_pairs: a transmitter on the
  air in a slot, a receiver proven to listen there by its noise records or its other spots).
  Per region and band: listened, the one-hop pairs with their bounce in the region that either
  decoded each other or missed under proof (iono_cells.MISS_MIN_NOISE_SLOTS,
  MISS_MIN_SPOT_SLOTS); heard, those that decoded; missed = listened - heard; listen_rx, the
  distinct receivers among them.  No skip-zone or band rule here: a clock wants every miss,
  absorption's as much as the MUF's.

STATE, the page's three answers, and the rule "a blank is not closed":
   1  open: the region's paths on the band come from at least OPEN_MIN_ENDS (2) distinct
      transmitters and 2 distinct receivers (by locator).  One station alone, however many
      paths, stays 0: one odd decode or one mislabelled locator cannot open a band.
   0  no evidence either way: nothing heard, too little heard, or silence without proof.
  -1  listened, heard nothing (WSPR only): no path on the band over the region (one-hop F2,
      sporadic E or wsprdaemon's own decodes), and at least CLOSED_MIN_MISSES (30) proven
      misses from at least CLOSED_MIN_ENDS (3) distinct transmitters and 3 distinct
      receivers.  PSK Reporter records only what was heard, so its rows never say -1.
      WSPR beacons run at a few watts or less: -1 says such signals did not get through, not
      that no signal could.  Over 29 Nov - 1 Dec 2026, PSK Reporter's FT8 still opened the
      band in 25 % of the high-band -1 hours under 100 misses and 10 % from 100 up, and in
      most low-band -1 hours by day, where absorption costs a weak beacon more (report).  The
      page shows -1 only where no other source heard the band.
  A row exists where the band had a path, a held-back path or a proven listener over the
  region that hour; every other (hour, region, band) has no row and means "no evidence".

USUAL PATHS (usual_paths, usual_share; added 2026-12-02).  The anomaly compares only the paths
  heard this hour.  Late at night on 20 m the paths that still work tend to be the few that
  always work at night, each near its own usual, so the box read as fully open about three
  hours before dawn (report, "The baseline counts only hours a path was heard").  So each row
  also says how much of the band's usual traffic over the region it holds: usual_paths counts
  the paths (not possible sporadic E) heard in at least ANOM_MIN_HOURS of the BASE_H hours
  ending with this one, heard or not this hour, the same window and threshold the anomaly's
  baseline uses; usual_share is the part of them heard this hour.  So the paths behind
  anom_db (anom_paths) and the usual paths heard this hour agree by construction.  A share
  under 1 is normal: a path heard in 12 hours of 24 reaches a share near 0.5 at best.  The page
  compares the share with the upper quartile of the region-band's shares over its open hours
  and fades the box by 10 log10 of the ratio (logic.js, clockShareRefs, clockShade).  Measured
  over 29 Nov - 1 Dec 2026 (70 hours): 20 m's median "recovery" moved from 3.0 to 0.3 hours
  before sunrise, and the -6 dB crossings within 2 hours of a sunrise or sunset rose from 51 %
  to 66 % (report: /var/tmp/iono-next-report.md).
  usual_paths never makes a row: an hour where the usual paths all went unheard and nothing
  else happened stays without a row, "no evidence", since silence without proof proves nothing.

THE QUERIES (clock_sql, level_sql, usual_sql): one per source per run, over every hour the
  run rebuilds plus the 23 hours before the first (the baseline), with the pairing, the window
  medians and the region aggregates done in ClickHouse; a few thousand rows come back as TSV.
  usual_sql reads the same rows as clock_sql a second time (measured cost: the report).  No
  callsign, locator or end position leaves the queries or reaches the table.
"""
import math

from sigmondb import iono_cells as ic
from sigmondb import publish

TABLE = "iono_bandclock_hourly"
DATABASE = publish.DATABASE
SCHEMA = publish.SCHEMAS[TABLE]

# (id, name, south, north, west, east), degrees; whole 5-degree cells, west to east.
REGIONS = (
    ("nwna", "Alaska and western Canada", 50, 75, -170, -105),
    ("wna", "Western North America", 30, 50, -125, -105),
    ("cna", "Central North America", 25, 50, -105, -90),
    ("ena", "Eastern North America", 25, 50, -90, -65),
    ("carib", "Caribbean and Gulf of Mexico", 10, 25, -100, -60),
    ("sam", "South America", -40, 5, -80, -35),
    ("natl", "North Atlantic", 40, 60, -50, -20),
    ("weu", "Western Europe", 35, 60, -15, 5),
    ("ceu", "Central Europe", 40, 60, 5, 25),
    ("nordic", "Scandinavia and the Arctic", 60, 75, 0, 40),
    ("eeu", "Eastern Europe", 40, 60, 25, 45),
    ("easia", "East Asia", 25, 45, 115, 150),
    ("aus", "Australia and New Zealand", -45, -10, 110, 180),
)
BASE_H = 24              # the baseline window: this hour and the 23 before
# Hours per query: each reads these plus the 23 before.  A PSK Reporter query over 6 hours
# (29 read) peaked at 3.6 GiB on wd30 (2026-12-01); the nightly run's 27 hours go in 5.
CHUNK_H = 6
ANOM_MIN_HOURS = 3       # hours a path needs in its window for a baseline
ANOM_MIN_PATHS = 3       # paths with a baseline behind anom_db and level_anom_db
OPEN_MIN_ENDS = 2
CLOSED_MIN_ENDS = 3
CLOSED_MIN_MISSES = 30
# PSK Reporter modes whose SNR goes into snr_med (WSJT-X's 2.5 kHz reference bandwidth).
PSK_RAW_MODES = ("FT8",)
# A wsprdaemon noise figure outside this range (0 or -999 mark none) gives no level.
NOISE_OK_DBM = (-180.0, -100.0)


def region_of_cells():
    """An array over iono_cells' cells: the 1-based index into REGIONS of each cell's region,
    0 for none."""
    np = ic._np()
    out = np.zeros(ic.N_CELLS, dtype=np.int64)
    for k, (_, _, s, n, w, e) in enumerate(REGIONS, 1):
        for lat in range(s, n, ic.CELL_DEG):
            for lon in range(w, e, ic.CELL_DEG):
                c = ic.cell_of(lat + 2.5, lon + 2.5)
                if out[c]:
                    raise ValueError("regions overlap at %s %s" % (lat, lon))
                out[c] = k
    return out


def _region_sql(la, lo):
    """The 1-based region index of a point, 0 outside every region (the boxes of REGIONS;
    the same as region_of_cells for whole 5-degree cells)."""
    return "multiIf(%s, 0)" % ", ".join(
        "%s >= %d AND %s < %d AND %s >= %d AND %s < %d, %d" % (la, s, la, n, lo, w, lo, e, k)
        for k, (_, _, s, n, w, e) in enumerate(REGIONS, 1))


# The bounce of a one-hop path (its great-circle midpoint, iono_cells.gc_point at 0.5) and its
# length, from the row's two ends, as columns of the inner query.
_GEOM = (
    "radians(tx_lat) AS _la1, radians(rx_lat) AS _la2, radians(rx_lon - tx_lon) AS _dl, "
    "cos(_la2) * cos(_dl) AS _bx, cos(_la2) * sin(_dl) AS _by, "
    "degrees(atan2(sin(_la1) + sin(_la2), sqrt((cos(_la1) + _bx) * (cos(_la1) + _bx) + "
    "_by * _by))) AS mid_lat, "
    "((tx_lon + degrees(atan2(_by, cos(_la1) + _bx))) + 540) %% 360 - 180 AS mid_lon, "
    "2 * %(R)r * asin(least(1, sqrt(pow(sin((_la2 - _la1) / 2), 2) + cos(_la1) * cos(_la2) "
    "* pow(sin(_dl / 2), 2)))) AS dkm" % {"R": ic.R_E})


def _window_sql(pairs, a, b, extra=""):
    """Per (hour, region, band) of [a, b): the pair-hour rows `pairs` (columns h, b, reg, pk,
    txh, rxh, es, x, raw) with each pair's trailing BASE_H-hour median of x, aggregated."""
    return (
        "SELECT h, reg, b, countIf(NOT es) AS paths, countIf(es) AS es_paths, "
        "uniqExactIf(txh, NOT es) AS tx, uniqExactIf(rxh, NOT es) AS rx, "
        "quantileExactIf(0.5)(x, NOT es AND raw) AS snr_med, "
        "countIf(NOT es AND nb >= %(mh)d) AS anom_paths, "
        "quantileExactIf(0.5)(x - base, NOT es AND nb >= %(mh)d) AS anom%(extra)s "
        "FROM (SELECT *, count() OVER w AS nb, medianExact(x) OVER w AS base FROM (%(pairs)s) "
        "WINDOW w AS (PARTITION BY pk, b ORDER BY h RANGE BETWEEN %(back)d PRECEDING AND "
        "CURRENT ROW)) WHERE h >= %(a)d AND h < %(b)d GROUP BY h, reg, b ORDER BY h, reg, b "
        "FORMAT TSV" % {"mh": ANOM_MIN_HOURS, "pairs": pairs, "back": (BASE_H - 1) * 3600,
                        "a": int(a), "b": int(b), "extra": extra})


def _pairs_sql(table, where, snr, pk, raw, cols):
    return (
        "SELECT toUInt32(toStartOfHour(time)) AS h, toUInt8(%(band)s) AS b, "
        "toUInt8(%(reg)s) AS reg, %(pk)s AS pk, any(_txh) AS txh, any(_rxh) AS rxh, "
        "b >= %(esb)d AND any(dkm) < %(esk)r AS es, avg(%(snr)s) AS x, max(%(raw)s) AS raw "
        "FROM (SELECT %(cols)s, cityHash64(upper(tx_loc)) AS _txh, cityHash64(upper(rx_loc)) "
        "AS _rxh, %(geom)s FROM %(t)s WHERE %(w)s) WHERE dkm >= %(lo)r AND dkm <= %(hi)r AND "
        "reg > 0 "
        "GROUP BY h, b, reg, pk" % {
            "band": ic._band_sql("frequency"), "reg": _region_sql("mid_lat", "mid_lon"),
            "pk": pk, "esb": int(ic.ES_MIN_MHZ), "esk": ic.ES_MAX_KM, "snr": snr, "raw": raw,
            "cols": cols, "geom": _GEOM, "t": table, "w": where, "lo": ic.MIN_PATH_KM,
            "hi": ic.SINGLE_HOP_MAX_KM})


def _source_pairs(source, a, b):
    """The pair-hour rows (h, b, reg, pk, txh, rxh, es, x, raw) of one source over
    [a - 23 h, b)."""
    table, modes = ic.SOURCE_TABLES[source]
    lo = int(a) - (BASE_H - 1) * 3600
    w = ("time >= toDateTime(%d) AND time < toDateTime(%d) AND frequency >= %d AND frequency "
         "<= %d AND %s" % (lo, int(b), ic.HF_MIN_HZ, ic.HF_MAX_HZ, ic.GOOD))
    if modes:
        w += " AND mode IN (%s)" % ", ".join("'%s'" % m for m in modes)
        pk = "cityHash64(upper(tx_loc), upper(rx_loc), mode)"
        raw = "mode IN (%s)" % ", ".join("'%s'" % m for m in PSK_RAW_MODES)
        cols = "time, frequency, snr, mode, tx_loc, rx_loc, tx_lat, tx_lon, rx_lat, rx_lon"
    else:
        pk = "cityHash64(upper(tx_loc), upper(rx_loc))"
        raw = "1"
        cols = "time, frequency, snr, tx_loc, rx_loc, tx_lat, tx_lon, rx_lat, rx_lon"
    return _pairs_sql(table, w, "snr", pk, raw, cols)


def clock_sql(source, a, b):
    """Per (hour, region, band) of [a, b), one source: paths, es_paths, tx, rx, snr_med,
    anom_paths, anom (TSV, in that order after h, reg, b).  Reads [a - 23 h, b)."""
    return "/* iono_bandclock:clock */ " + _window_sql(_source_pairs(source, a, b), a, b)


def usual_sql(source, a, b):
    """Per (hour, region, band) of [a, b), one source: usual, the paths heard in at least
    ANOM_MIN_HOURS of the BASE_H hours ending with that hour (the paths with a baseline), and
    heard, how many of them were heard in that hour (TSV: h, reg, b, usual, heard).  Reads
    [a - 23 h, b).  Unlike clock_sql's window, this counts a usual path in an hour it went
    unheard; possible sporadic E stays out, as from every measure."""
    return (
        "/* iono_bandclock:usual */ SELECT hh, reg, b, count() AS usual, "
        "countIf(has(hs, hh)) AS heard FROM (SELECT pk, b, reg, groupArray(h) AS hs FROM (%(p)s) "
        "WHERE NOT es GROUP BY pk, b, reg) ARRAY JOIN range(%(a)d, %(b)d, 3600) AS hh "
        "WHERE arrayCount(x -> x <= hh AND x > hh - %(win)d, hs) >= %(mh)d "
        "GROUP BY hh, reg, b ORDER BY hh, reg, b FORMAT TSV" % {
            "p": _source_pairs(source, a, b), "a": int(a), "b": int(b),
            "win": BASE_H * 3600, "mh": ANOM_MIN_HOURS})


def read_usual(src, sql, hours):
    """{(hour, region index, band): (usual, heard)} from usual_sql, keeping only the given
    hours."""
    hours = set(int(h) for h in hours)
    out = {}
    for line in src.run(sql).splitlines():
        if not line.strip():
            continue
        f = line.split("\t")
        if len(f) != 5:
            raise ic.IonoCellsError("unexpected usual-paths row: %r" % line[:120])
        h = int(f[0])
        if h in hours:
            out[(h, int(f[1]), int(f[2]))] = (int(f[3]), int(f[4]))
    return out


def level_sql(a, b):
    """Per (hour, region, band) of [a, b): the anomaly of snr + rms_noise over wsprdaemon's own
    spots (columns as clock_sql's; only paths, anom_paths and anom get used)."""
    lo = int(a) - (BASE_H - 1) * 3600
    w = ("time >= toDateTime(%d) AND time < toDateTime(%d) AND frequency >= %d AND frequency "
         "<= %d AND rms_noise > %r AND rms_noise < %r AND %s" % (
             lo, int(b), ic.HF_MIN_HZ, ic.HF_MAX_HZ, NOISE_OK_DBM[0], NOISE_OK_DBM[1], ic.GOOD))
    pairs = _pairs_sql("wsprdaemon.spots", w, "snr + rms_noise",
                       "cityHash64(upper(tx_sign), upper(rx_sign))", "1",
                       "time, frequency, snr, rms_noise, tx_sign, rx_sign, tx_loc, rx_loc, "
                       "tx_lat, tx_lon, rx_lat, rx_lon")
    return "/* iono_bandclock:level */ " + _window_sql(pairs, a, b)


def _num(s):
    s = s.strip()
    if s in ("", "nan", "-nan", "inf", "-inf", "\\N"):
        return None
    v = float(s)
    return v if math.isfinite(v) else None


def read_clock(src, sql, hours):
    """{(hour, region index, band): (paths, es_paths, tx, rx, snr_med, anom_paths, anom)} from
    one of the queries, keeping only the given hours."""
    hours = set(int(h) for h in hours)
    out = {}
    for line in src.run(sql).splitlines():
        if not line.strip():
            continue
        f = line.split("\t")
        if len(f) != 10:
            raise ic.IonoCellsError("unexpected band-clock row: %r" % line[:120])
        h = int(f[0])
        if h in hours:
            out[(h, int(f[1]), int(f[2]))] = (int(f[3]), int(f[4]), int(f[5]), int(f[6]),
                                              _num(f[7]), int(f[8]), _num(f[9]))
    return out


def listening(rows):
    """One hour's pair rows (iono_cells.MISS_DTYPE) -> {(region index, band): (listened, heard,
    listen_rx, missed tx set, missed rx set)} over one-hop pairs with the bounce in a region
    that decoded each other or missed under proof (module docstring, LISTENING)."""
    np = ic._np()
    if len(rows) == 0:
        return {}
    tla, tlo = rows["tx_lat"].astype(np.float64), rows["tx_lon"].astype(np.float64)
    rla, rlo = rows["rx_lat"].astype(np.float64), rows["rx_lon"].astype(np.float64)
    d = ic.gc_dist_km_v(tla, tlo, rla, rlo)
    lat, lon = ic.gc_point_v(tla, tlo, rla, rlo, 0.5)
    reg = region_of_cells()[ic.cell_of_v(lat, lon)]
    hit = rows["n_hit"] > 0
    proven = (rows["n_noise"] >= ic.MISS_MIN_NOISE_SLOTS) | \
        (rows["n_spot"] >= ic.MISS_MIN_SPOT_SLOTS)
    keep = (d >= ic.MIN_PATH_KM) & (d <= ic.SINGLE_HOP_MAX_KM) & (reg > 0) & (hit | proven)
    band = ic.wspr_band_v(rows["khz"])
    out = {}
    for r, b, h, t, x in zip(reg[keep].tolist(), band[keep].tolist(), hit[keep].tolist(),
                             rows["txh"][keep].tolist(), rows["rxh"][keep].tolist()):
        e = out.setdefault((r, b), [0, 0, set(), set(), set()])
        e[0] += 1
        e[2].add(x)
        if h:
            e[1] += 1
        else:
            e[3].add(t)
            e[4].add(x)
    return {k: (v[0], v[1], len(v[2]), v[3], v[4]) for k, v in out.items()}


def state_of(source, paths, es_paths, tx, rx, heard, missed, missed_tx, missed_rx):
    """1 open, 0 no evidence, -1 listened and heard nothing (module docstring, STATE).
    missed: proven misses; missed_tx, missed_rx: their distinct ends."""
    if tx >= OPEN_MIN_ENDS and rx >= OPEN_MIN_ENDS and paths > 0:
        return 1
    if source == ic.CEIL_SOURCE and paths == 0 and es_paths == 0 and heard == 0 and \
            missed >= CLOSED_MIN_MISSES and missed_tx >= CLOSED_MIN_ENDS and \
            missed_rx >= CLOSED_MIN_ENDS:
        return -1
    return 0


def _r2(x):
    return None if x is None else round(float(x), 2)


def rows_for(source, hours, clock, level, listen, built_at, usual=None):
    """The table rows of one source for the given hours.  clock, level: read_clock's dicts
    (level {} for psk); listen: {hour: listening()} (empty for psk); usual: read_usual's dict
    (a key it lacks: no usual path).  usual never adds a row (module docstring, USUAL PATHS)."""
    usual = usual or {}
    keys = set(k for k in clock if k[0] in hours)
    for h in hours:
        for (r, b) in (listen.get(h) or {}):
            keys.add((h, r, b))
    out = []
    for h, r, b in sorted(keys):
        paths, es, tx, rx, snr, ap, anom = clock.get((h, r, b), (0, 0, 0, 0, None, 0, None))
        lv = level.get((h, r, b))
        lp, la = (lv[5], lv[6]) if lv else (0, None)
        li, he, lrx, mtx, mrx = (listen.get(h) or {}).get((r, b), (0, 0, 0, set(), set()))
        un, uh = usual.get((h, r, b), (0, 0))
        out.append({
            "hour_utc": int(h), "source": source, "region": REGIONS[r - 1][0], "band": int(b),
            "state": state_of(source, paths, es, tx, rx, he, li - he, len(mtx), len(mrx)),
            "paths": int(paths), "es_paths": int(es), "tx": int(tx), "rx": int(rx),
            "snr_med": _r2(snr),
            "anom_db": _r2(anom) if ap >= ANOM_MIN_PATHS else None, "anom_paths": int(ap),
            "level_anom_db": _r2(la) if lp >= ANOM_MIN_PATHS else None,
            "level_paths": int(lp), "listened": int(li), "heard": int(he),
            "missed": int(li - he), "listen_rx": int(lrx), "built_at_utc": int(built_at),
            "usual_paths": int(un), "usual_share": round(uh / un, 3) if un else None})
    return out


def chunks(hours, n=CHUNK_H):
    """Sorted hours -> lists of hours each within n hours of its first."""
    out = []
    for h in sorted(set(int(x) for x in hours)):
        if out and h - out[-1][0] < n * 3600:
            out[-1].append(h)
        else:
            out.append([h])
    return out


def build(src, hours, listen, built_at, sources=ic.SPOT_SOURCES, out=print, clock=None):
    """The table rows of the given hours (any days) for each source: per chunk of CHUNK_H
    hours, one clock query per source (and the level query for wspr) over [first hour - 23 h,
    last hour + 1 h).  listen: {hour: listening()} for WSPR; hours it lacks get their pairs
    read here (iono_cells.read_misses).  Only spot sources have band clocks: the run passes
    its whole SOURCES, and codar (CODAR radars, no spots) is skipped here."""
    import time
    clock = clock or time.monotonic
    hours = sorted(set(int(h) for h in hours))
    if not hours:
        return []
    rows = []
    for source in sources:
        if source not in ic.SPOT_SOURCES:
            continue
        t0 = clock()
        c, lv, li, us = {}, {}, {}, {}
        for part in chunks(hours):
            a, b = part[0], part[-1] + 3600
            c.update(read_clock(src, clock_sql(source, a, b), part))
            us.update(read_usual(src, usual_sql(source, a, b), part))
            if source == ic.CEIL_SOURCE:
                lv.update(read_clock(src, level_sql(a, b), part))
        if source == ic.CEIL_SOURCE:
            for h in hours:
                li[h] = listen[h] if h in listen else listening(ic.read_misses(src, h))
        r = rows_for(source, hours, c, lv, li, built_at, us)
        rows += r
        out("bandclock %s: %d h, %d rows (%d open, %d heard nothing), %.1f s" % (
            source, len(hours), len(r), sum(1 for x in r if x["state"] == 1),
            sum(1 for x in r if x["state"] == -1), clock() - t0))
    return rows
