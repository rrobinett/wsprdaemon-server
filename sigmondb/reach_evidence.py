"""The view from here: for each SigMonD station and hour, the far ends it heard and the far ends
it provably missed, from WSPR, FT8/FT4 (PSK Reporter) and HFDL, binned by bearing, distance and
band from the station's grid6 centre (sigmondb/reach.py).

A FAR END.  The other end of a path.  For WSPR and PSK Reporter it is a TRANSMITTER, named by
  its callsign, never by its locator string: one station reports a transmitter's 4-character
  locator and another its 6-character one (2026-12-02 13Z, AC0G/B4 on 20 m: wsprdaemon.spots
  mostly 4-character, wspr.rx mostly 6-character), and grouping by locator made one transmitter
  two far ends.  So the queries group by upper(tx_sign) and place the transmitter at the
  longest locator reported for it in the hour (6 characters over 4; ties broken by the
  locator, then the position: max((length(tx_loc), upper(tx_loc), tx_lat, tx_lon))), at that
  row's tx_lat, tx_lon as iono_cells reads them.  The callsign stays inside the query as a
  grouping key; what comes back is far = cityHash64(upper(tx_sign)), an opaque id that
  iono_cells' miss reads use for the same transmitter (txk), held in memory and never written.
  Two transmitters at one locator are two far ends.  An HFDL ground station sits at its
  published position in sigmondb_public.transmitters (tx_id 'hfdl:<gs_id>'); an aircraft, by its
  ICAO address, at the earliest position any of the station's reporters decoded from it in the
  hour, per band (a frame without an ICAO address stays out: it names no distinct aircraft).
  HFDL Paths carry far = 0 and count apart by position.  bin_paths merges a station's Paths per
  (source, band, far end) BEFORE binning: a far end heard at all that hour on that band counts
  as heard, once, and never as missed, whatever bin a miss of it would fall in.

A MISS NEEDS PROOF.  The station missed a far end only when the far end provably sent and the
  station provably listened, on that band, in the same stretch of time, and the station decoded
  nothing from it in the hour.  Silence alone proves nothing.  The proofs by source:
  WSPR    iono_cells.miss_pairs over the hour (its CEILINGS rules), kept to the station's
          receiver key and opened to 0-12,000 km: a pair with no decode in the hour (n_hit 0)
          and at least MISS_MIN_NOISE_SLOTS slot with noise proof or MISS_MIN_SPOT_SLOTS slots
          with spot proof.  Heard: wspr.rx and wsprdaemon.spots rows under the station's
          wspr_rx, best SNR per transmitter locator and band.
  FT8/FT4 pskreporter.rx, in 2-minute buckets (a WSPR slot), each mode apart: listening,
          sending and hearing all count per (station, band, mode).  A transmitter sent in a
          bucket when MISS_TX_MIN_RX (2) distinct receivers decoded it there on the band and
          mode.  The station listened in a bucket when it decoded any spot there on the band
          and mode.  The station listened for the transmitter only when the transmitter's
          frequency lies within the span the station itself decoded on that band and mode in
          the hour (its lowest to its highest decode frequency, widened by PSK_SPAN_MARGIN_HZ,
          1.5 kHz, each side): a decoder hears its own passband, not the whole band.  A miss
          needs MISS_MIN_SPOT_SLOTS (3) buckets with both and no decode of that transmitter by
          the station on that mode in the whole hour.  PSK Reporter records no noise, so spots
          are the only proof.
  HFDL    sigmondb.hfdl_frame.  Heard: ground stations (squitter, ground_to_air) and aircraft
          (air_to_ground with a position, kept only from AIR_MIN_KM, 800 km); SNR is signal
          minus noise level.  Missed, ground stations only: two or more reporters other than
          the station's decoded the ground station on that frequency in the hour (the sending),
          one of the station's reporters covered at least HFDL_LISTEN_MIN_S (1,800 s) of the hour
          on that frequency's band in sigmondb.hfdl_listen (band 'HFDL' || its whole MHz), and
          the station decoded nothing from that ground station on that frequency.  Rows inside
          an active 'hfdl' or 'all' set-aside window stay out, as for every HFDL reader.

PRIVACY.  Far-end callsigns, locators and ICAO addresses stay inside the queries; the reads
  return positions, frequencies, bit masks, SNR and the opaque far id (a hash, used in memory to
  tell transmitters apart and never written), and the rows carry only counts and SNR.

A STATION ABSENT FROM A SOURCE (an empty wspr_rx or psk_rx, no hfdl_reporters) gets one printed
  line and no Paths from that source; its other sources go on.  An hour with no receptions gives
  no Paths, no rows and no error.

THE READS.  RowBinary into numpy structured arrays, grouping done in ClickHouse, as iono_cells
  does; no raw spot leaves the server.  Per hour: WSPR one heard query, the receiver keys, and
  iono_cells' three miss reads; FT8/FT4 one query; HFDL one frame query and one listening query,
  plus the ground-station positions unless the caller passes them (gs_pos).
"""
import statistics
from typing import NamedTuple

from sigmondb import iono_cells as ic
from sigmondb import reach
from sigmondb.set_aside import not_set_aside

EVIDENCE_COLUMNS = ("station", "source", "band", "bearing_bin", "dist_bin", "heard",
                    "missed", "heard_scored", "missed_scored", "snr_best", "snr_med")
PSK_MODES = ("FT8", "FT4")
PSK_SPAN_MARGIN_HZ = 1500
AIR_MIN_KM = 800.0
HFDL_LISTEN_MIN_S = 1800.0
HFDL_GS_MIN_OTHERS = 2
WSPR_MISS_MAX_KM = reach.DIST_EDGES_KM[-1]
AMATEUR_MIN_HZ, AMATEUR_MAX_HZ = 1_800_000, 54_000_000


class Path(NamedTuple):
    """One far end, heard or provably missed by one station in one hour."""
    station: str
    source: str
    f_mhz: float
    lat: float
    lon: float
    heard: bool
    snr: object          # float, or None for a miss
    far: int = 0         # opaque far-end id (cityHash64 of the upper-cased tx_sign); 0: by position


WSPR_HEARD_DTYPE = [("st", "<u2"), ("b", "u1"), ("tx_lat", "<f4"), ("tx_lon", "<f4"),
                    ("khz", "<u4"), ("snr", "<f4"), ("far", "<u8")]
# m: the mode, 1-based in PSK_MODES; hz: a transmitter's median frequency in the hour.
# far: the transmitter's opaque id (0 on listening rows).
# kind 1: a heard transmitter (snr its best).  kind 2: the station's listening on a
# band and mode: the buckets it decoded anything in (lmask) and the span of its decode
# frequencies (lo_hz..hi_hz).  kind 0: a candidate miss, with the buckets the station decoded
# the transmitter in (hmask) and the buckets MISS_TX_MIN_RX receivers did (onair).
PSK_DTYPE = [("kind", "u1"), ("st", "<u2"), ("b", "u1"), ("m", "u1"), ("tx_lat", "<f4"),
             ("tx_lon", "<f4"), ("hz", "<u4"), ("lo_hz", "<u4"), ("hi_hz", "<u4"),
             ("hmask", "<u4"), ("onair", "<u4"), ("lmask", "<u4"), ("snr", "<f4"),
             ("far", "<u8")]
# kind 0: a ground station on a frequency, per reporter (rep, 1-based in the query's reporter
# list; 0 = every reporter off the roster, n their distinct count); kind 1: an aircraft (by its
# ICAO address) heard by a station, rep then 1-based in the stations, at the earliest fix any of
# the station's reporters decoded in the hour.
HFDL_FRAME_DTYPE = [("kind", "u1"), ("rep", "<u2"), ("b", "u1"), ("gs", "<u2"), ("khz", "<u4"),
                    ("n", "<u4"), ("lat", "<f4"), ("lon", "<f4"), ("snr", "<f4")]
HFDL_LISTEN_DTYPE = [("rep", "<u2"), ("mhz", "<u2"), ("covered", "<f4")]
GS_POS_DTYPE = [("gs", "<u2"), ("lat", "<f4"), ("lon", "<f4")]


# --- SQL ------------------------------------------------------------------------------------

def _q(s):
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _in(names):
    return "(" + ", ".join(_q(n) for n in names) + ")"


def _arr(names):
    return "[" + ", ".join(_q(n) for n in names) + "]"


def _window(a, b):
    return "time >= toDateTime(%d) AND time < toDateTime(%d)" % (int(a), int(b))


def _bands_sql(col, bands, half_open=False):
    """reach's band id of a frequency column in Hz; 0 outside every band."""
    hi = "<" if half_open else "<="
    return "multiIf(" + ", ".join(
        "%s >= %d AND %s %s %d, %d" % (col, round(b.lo_mhz * 1e6), col, hi, round(b.hi_mhz * 1e6),
                                       b.id) for b in bands) + ", 0)"


# The transmitter's position: the longest locator reported for it, ties broken by the locator
# and then the position, so lat and lon come from one row.
BEST_LOC = "max((length(tx_loc), upper(toString(tx_loc)), tx_lat, tx_lon))"
TX = "upper(toString(tx_sign))"
FAR = "cityHash64(%s)" % TX

TX_GOOD = "match(tx_loc, '" + ic.LOC_RE + "') AND " + ic._range("tx")


def rx_keys_sql(names):
    """The receiver key of each name, as iono_cells' miss reads hash it: one TSV line."""
    return ("/* reach:rx_keys */ SELECT " + ", ".join("cityHash64(upper(%s))" % _q(n)
                                                      for n in names) + " FORMAT TSV")


def wspr_heard_sql(a, b, names):
    """wspr.rx and wsprdaemon.spots over [a, b) under the given rx_signs, per (station,
    transmitter, band): WSPR_HEARD_DTYPE, st 1-based in names, at the transmitter's longest
    locator (BEST_LOC)."""
    part = ("SELECT rx_sign, tx_sign, tx_loc, tx_lat, tx_lon, frequency, snr FROM %s WHERE %s AND "
            "upper(rx_sign) IN %s AND frequency >= %d AND frequency <= %d AND " + TX_GOOD)
    w, inn = _window(a, b), _in([n.upper() for n in names])
    return ("/* reach:wspr_heard */ SELECT toUInt16(indexOf(%s, upper(toString(rx_sign)))) AS st, "
            "toUInt8(%s) AS b, toFloat32(tupleElement(%s, 3)), toFloat32(tupleElement(%s, 4)), "
            "toUInt32(round(median(frequency) / 1000)), toFloat32(max(snr)), %s FROM (%s UNION ALL "
            "%s) GROUP BY st, %s, b HAVING b > 0 FORMAT RowBinary"
            % (_arr([n.upper() for n in names]), _bands_sql("frequency", reach.AMATEUR_BANDS),
               BEST_LOC, BEST_LOC, FAR,
               part % ("wspr.rx", w, inn, AMATEUR_MIN_HZ, AMATEUR_MAX_HZ),
               part % ("wsprdaemon.spots", w, inn, AMATEUR_MIN_HZ, AMATEUR_MAX_HZ), TX))


def psk_sql(a, b, names):
    """pskreporter.rx FT8/FT4 over [a, b), PSK_DTYPE: the heard rows, the listening rows and
    the candidate misses of the stations under the given rx_signs, each per (station, band,
    mode).  A candidate already has the station's band and mode, a frequency inside its decoded
    span and MISS_MIN_SPOT_SLOTS buckets with the transmitter on the air and the station
    listening; psk_paths_of applies the whole rule again from the listening rows."""
    up = [n.upper() for n in names]
    arr, inn = _arr(up), _in(up)
    bit = "bitShiftLeft(toUInt32(1), k)"
    base = ("(SELECT time, frequency, snr, tx_sign, rx_sign, tx_loc, tx_lat, tx_lon, "
            "toUInt8(%s) AS b, toUInt8(indexOf(%s, toString(mode))) AS m, "
            "toUInt8(intDiv(toUInt32(time) - %d, %d)) AS k FROM pskreporter.rx "
            "WHERE %s AND mode IN (%s) AND frequency >= %d AND frequency <= %d)"
            % (_bands_sql("frequency", reach.AMATEUR_BANDS), _arr(PSK_MODES), int(a), ic.SLOT_S,
               _window(a, b), ", ".join(_q(m) for m in PSK_MODES), AMATEUR_MIN_HZ,
               AMATEUR_MAX_HZ))
    st = "toUInt16(indexOf(%s, upper(toString(rx_sign))))" % arr
    z = "toUInt32(0)"
    heard = ("SELECT toUInt8(1) AS kind, %s AS st, b AS bb, m AS mm, "
             "toFloat32(tupleElement(%s, 3)) AS tla, toFloat32(tupleElement(%s, 4)) AS tlo, "
             "toUInt32(round(median(frequency))) AS hz, "
             "%s AS lo, %s AS hi, %s AS hmask, %s AS onair, %s AS lmask, "
             "toFloat32(max(snr)) AS snr, %s AS far FROM %s WHERE b > 0 AND upper(rx_sign) IN %s "
             "AND %s GROUP BY st, %s, bb, mm"
             % (st, BEST_LOC, BEST_LOC, z, z, z, z, z, FAR, base, inn, TX_GOOD, TX))
    lis = ("SELECT %s AS st, b, m, groupBitOr(%s) AS lmask, toUInt32(min(frequency)) AS lo, "
           "toUInt32(max(frequency)) AS hi FROM %s WHERE b > 0 AND upper(rx_sign) IN %s "
           "GROUP BY st, b, m" % (st, bit, base, inn))
    listening = ("SELECT toUInt8(2), st, b, m, toFloat32(0), toFloat32(0), %s, lo, hi, %s, %s, "
                 "lmask, toFloat32(0), toUInt64(0) FROM (%s)" % (z, z, z, lis))
    air = ("SELECT tx, b, m, groupBitOr(if(on2, %s, toUInt32(0))) AS onair, "
           "tupleElement(max(loc), 3) AS tla, tupleElement(max(loc), 4) AS tlo, "
           "toUInt32(round(median(fq))) AS hz FROM (SELECT "
           "%s AS tx, b, m, k, uniqExact(upper(rx_sign)) >= %d AS on2, "
           "%s AS loc, median(frequency) AS fq FROM %s WHERE b > 0 "
           "AND %s GROUP BY tx, b, m, k) GROUP BY tx, b, m HAVING onair != 0"
           % (bit, TX, ic.MISS_TX_MIN_RX, BEST_LOC, base, TX_GOOD))
    hrd = ("SELECT %s AS st, %s AS tx, b, m, groupBitOr(%s) AS hmask "
           "FROM %s WHERE b > 0 AND upper(rx_sign) IN %s GROUP BY st, tx, b, m"
           % (st, TX, bit, base, inn))
    missed = ("SELECT toUInt8(0), l.st, l.b, l.m, toFloat32(o.tla), toFloat32(o.tlo), "
              "toUInt32(o.hz), %s, %s, toUInt32(ifNull(h.hmask, 0)), toUInt32(o.onair), %s, "
              "toFloat32(0), cityHash64(o.tx) FROM (%s) AS l INNER JOIN (%s) AS o ON o.b = l.b AND o.m = l.m "
              "LEFT JOIN (%s) AS h ON h.st = l.st AND h.tx = o.tx AND h.b = l.b AND h.m = l.m "
              "WHERE o.hz + %d >= l.lo AND o.hz <= l.hi + %d "
              "AND bitCount(bitAnd(o.onair, l.lmask)) >= %d"
              % (z, z, z, lis, air, hrd, PSK_SPAN_MARGIN_HZ, PSK_SPAN_MARGIN_HZ,
                 ic.MISS_MIN_SPOT_SLOTS))
    return "/* reach:psk */ %s UNION ALL %s UNION ALL %s FORMAT RowBinary" % (
        heard, listening, missed)


def hfdl_frame_sql(a, b, names, station_of=None):
    """sigmondb.hfdl_frame over [a, b): HFDL_FRAME_DTYPE rows.  Ground-station rows carry rep,
    1-based in names.  Aircraft rows carry in rep the station (station_of[i], 1-based, for
    names[i]; default one station per name): one row per (station, aircraft, band) at the
    earliest fix any of the station's reporters decoded that hour.  A frame without an ICAO
    address names no distinct aircraft and stays out."""
    w = _window(a, b) + " AND " + not_set_aside("hfdl")
    rep = "toUInt16(indexOf(%s, reporter_id))" % _arr(names)
    station_of = list(station_of) if station_of is not None else list(range(1, len(names) + 1))
    sta = "toUInt16(transform(reporter_id, %s, [%s], 0))" % (
        _arr(names), ", ".join(str(int(i)) for i in station_of))
    band = "toUInt8(%s)" % _bands_sql("freq_hz", reach.HFDL_BANDS, half_open=True)
    snr = "toFloat32(max(sig_level_db - noise_level_db))"
    gs = ("SELECT toUInt8(0) AS kind, %s AS rep, %s AS b, toUInt16(gs_id) AS gs, "
          "toUInt32(round(freq_hz / 1000)) AS khz, toUInt32(uniqExact(reporter_id)) AS n, "
          "toFloat32(0) AS plat, toFloat32(0) AS plon, %s AS snr FROM sigmondb.hfdl_frame FINAL "
          "WHERE %s AND direction IN ('squitter', 'ground_to_air') GROUP BY rep, b, gs, khz"
          % (rep, band, snr, w))
    # the earliest fix; ties broken by position, so lat and lon come from one frame
    fix = ("argMin((assumeNotNull(lat), assumeNotNull(lon)), (time, assumeNotNull(lat), "
           "assumeNotNull(lon)))")
    air = ("SELECT toUInt8(1), %s AS sta, %s AS b, toUInt16(0), "
           "toUInt32(round(any(freq_hz) / 1000)), toUInt32(count()), "
           "toFloat32(tupleElement(%s, 1)), toFloat32(tupleElement(%s, 2)), "
           "%s FROM sigmondb.hfdl_frame FINAL "
           "WHERE %s AND direction = 'air_to_ground' AND ac_icao != '' AND lat IS NOT NULL AND "
           "lon IS NOT NULL AND reporter_id IN %s GROUP BY sta, b, ac_icao"
           % (sta, band, fix, fix, snr, w, _in(names)))
    return "/* reach:hfdl_frame */ %s UNION ALL %s FORMAT RowBinary" % (gs, air)


def hfdl_listen_sql(a, b, names):
    """sigmondb.hfdl_listen over [a, b): covered seconds per (reporter, band MHz)."""
    return ("/* reach:hfdl_listen */ SELECT toUInt16(indexOf(%s, reporter_id)) AS rep, "
            "toUInt16(toUInt32OrZero(replaceOne(toString(band), 'HFDL', ''))) AS mhz, "
            "toFloat32(sum(covered_s)) FROM sigmondb.hfdl_listen FINAL WHERE %s AND "
            "reporter_id IN %s AND %s GROUP BY rep, mhz FORMAT RowBinary"
            % (_arr(names), _window(a, b), _in(names), not_set_aside("hfdl")))


def gs_positions_sql():
    """Every HFDL ground station's published position: GS_POS_DTYPE."""
    return ("/* reach:gs_positions */ SELECT toUInt16(toUInt32OrZero(substring(tx_id, 6))), "
            "toFloat32(assumeNotNull(lat)), toFloat32(assumeNotNull(lon)) FROM "
            "sigmondb_public.transmitters WHERE startsWith(tx_id, 'hfdl:') AND lat IS NOT NULL "
            "AND lon IS NOT NULL FORMAT RowBinary")


# --- reads ----------------------------------------------------------------------------------

def _read(src, sql, dtype):
    np = ic._np()
    parts = list(ic.chunks_of(src.stream(sql), 1 << 30, dtype))
    return np.concatenate(parts) if parts else np.zeros(0, dtype=dtype)


def read_rx_keys(src, names):
    """{name: receiver key}, computed by ClickHouse."""
    line = src.run(rx_keys_sql(names)).strip()
    keys = [int(x) for x in line.split("\t")] if line else []
    if len(keys) != len(names):
        raise ic.IonoCellsError("receiver keys: %d values for %d names" % (len(keys), len(names)))
    return dict(zip(names, keys))


def read_gs_positions(src):
    """{gs_id: (lat, lon)} from sigmondb_public.transmitters."""
    return {int(r["gs"]): (float(r["lat"]), float(r["lon"]))
            for r in _read(src, gs_positions_sql(), GS_POS_DTYPE)}


def _on_source(roster, field, source, out):
    """[(station, names)] of the stations with a name on this source; one line for each other."""
    on = []
    for st in roster:
        v = getattr(st, field)
        names = tuple(n for n in ((v,) if isinstance(v, str) else v) if n)
        if names:
            on.append((st, names))
        else:
            out("reach: %s has no %s on the roster; %s skipped for it" % (st.station, field,
                                                                           source))
    return on


def _names(on, fold=False):
    """The distinct names of the stations on a source, in roster order; upper-cased with fold
    (WSPR and PSK Reporter callsigns, matched as upper(rx_sign), as iono_cells hashes them)."""
    seen = []
    for _, names in on:
        for n in names:
            n = n.upper() if fold else n
            if n not in seen:
                seen.append(n)
    return seen


def _f(x):
    return round(float(x), 6)


# --- WSPR -----------------------------------------------------------------------------------

def wspr_missed(rows, station, heard=frozenset()):
    """MISS_DTYPE (or MISS_TXK_DTYPE) rows of one station -> its provable misses: never decoded
    in the hour, and missed with noise proof in MISS_MIN_NOISE_SLOTS slots or spot proof in
    MISS_MIN_SPOT_SLOTS.  heard: (band id, far) the station heard in the hour; a transmitter in
    it is never missed on that band.  miss_pairs already keys transmitters by callsign (txk),
    not locator, and counts the station's wspr.rx and wsprdaemon.spots decodes in n_hit; but its
    wspr.rx read keeps only rows with valid locators at both ends, so a decode with a bad
    locator could hide there.  This check closes that gap."""
    keyed = "txk" in (rows.dtype.names or ())
    out = []
    for r in rows:
        if int(r["n_hit"]) != 0:
            continue
        far = int(r["txk"]) if keyed else 0
        if far and (reach.band_of("wspr", int(r["khz"]) / 1000.0), far) in heard:
            continue
        if int(r["n_noise"]) >= ic.MISS_MIN_NOISE_SLOTS or \
                int(r["n_spot"]) >= ic.MISS_MIN_SPOT_SLOTS:
            out.append(Path(station.station, "wspr", int(r["khz"]) / 1000.0, _f(r["tx_lat"]),
                            _f(r["tx_lon"]), False, None, far))
    return out


def wspr_paths(src, hour, roster, out=print):
    on = _on_source(roster, "wspr_rx", "wspr", out)
    if not on:
        return []
    names = _names(on, fold=True)
    a, b = int(hour), int(hour) + 3600
    paths = []
    for r in _read(src, wspr_heard_sql(a, b, names), WSPR_HEARD_DTYPE):
        name = names[int(r["st"]) - 1] if 0 < int(r["st"]) <= len(names) else None
        for st, ns in on:
            if name in {n.upper() for n in ns}:
                paths.append(Path(st.station, "wspr", int(r["khz"]) / 1000.0, _f(r["tx_lat"]),
                                  _f(r["tx_lon"]), True, float(r["snr"]), int(r["far"])))
    heard = _read(src, ic.miss_heard_sql(a, b), ic.MISS_HEARD_DTYPE)
    if len(heard) == 0:
        return paths
    wd = _read(src, ic.miss_wd_sql(a, b), ic.MISS_WD_DTYPE)
    noise = _read(src, ic.miss_noise_sql(a, b), ic.MISS_NOISE_DTYPE)
    keys = read_rx_keys(src, names)
    for st, ns in on:
        rows = ic.miss_pairs(heard, wd, noise, min_km=0.0, max_km=WSPR_MISS_MAX_KM,
                             rx_keys={keys[n.upper()] for n in ns}, with_txk=True)
        got = {(reach.band_of("wspr", p.f_mhz), p.far) for p in paths
               if p.station == st.station and p.heard}
        paths += wspr_missed(rows, st, got)
    return paths


# --- FT8/FT4 --------------------------------------------------------------------------------

def psk_listened(f_hz, lo_hz, hi_hz):
    """True when a transmitter at f_hz lies in the station's decoded span, widened by
    PSK_SPAN_MARGIN_HZ each side."""
    return lo_hz - PSK_SPAN_MARGIN_HZ <= f_hz <= hi_hz + PSK_SPAN_MARGIN_HZ


def psk_paths_of(rows, on, names):
    """PSK_DTYPE rows -> Paths: heard rows as they come; a candidate becomes a miss only when
    the station listened on its band and mode (a kind 2 row), its frequency lies in the
    station's decoded span there (psk_listened), the station never decoded it on that mode in
    the hour, and MISS_MIN_SPOT_SLOTS buckets had it on the air and the station listening."""
    listening = {(int(r["st"]), int(r["b"]), int(r["m"])): r for r in rows if int(r["kind"]) == 2}
    out = []
    for r in rows:
        i, kind = int(r["st"]), int(r["kind"])
        if kind == 2 or not 0 < i <= len(names):
            continue
        f = int(r["hz"]) / 1e6
        heard = kind == 1
        if not heard:
            li = listening.get((i, int(r["b"]), int(r["m"])))
            if li is None or not psk_listened(int(r["hz"]), int(li["lo_hz"]), int(li["hi_hz"])):
                continue
            hm = int(r["hmask"])
            both = int(r["onair"]) & int(li["lmask"]) & ~hm & 0xFFFFFFFF
            if hm != 0 or bin(both).count("1") < ic.MISS_MIN_SPOT_SLOTS:
                continue
        for st, ns in on:
            if names[i - 1] in {n.upper() for n in ns}:
                out.append(Path(st.station, "psk", _f(f), _f(r["tx_lat"]), _f(r["tx_lon"]),
                                heard, float(r["snr"]) if heard else None, int(r["far"])))
    return out


def psk_paths(src, hour, roster, out=print):
    on = _on_source(roster, "psk_rx", "psk", out)
    if not on:
        return []
    names = _names(on, fold=True)
    rows = _read(src, psk_sql(int(hour), int(hour) + 3600, names), PSK_DTYPE)
    return psk_paths_of(rows, on, names)


# --- HFDL -----------------------------------------------------------------------------------

def hfdl_paths_of(frames, listen, gs_pos, on, names, out=print):
    """HFDL_FRAME_DTYPE and HFDL_LISTEN_DTYPE rows -> Paths (module docstring, HFDL)."""
    paths = []
    for si, (st, ns) in enumerate(on, 1):
        mine = {names.index(n) + 1 for n in ns}
        heard, others, unplaced = {}, {}, set()
        for r in frames:
            rep, kind = int(r["rep"]), int(r["kind"])
            if kind == 1:            # rep holds the station here (hfdl_frame_sql)
                if rep != si:
                    continue
                lat, lon = float(r["lat"]), float(r["lon"])
                if ic.gc_dist_km((st.lat, st.lon), (lat, lon)) < AIR_MIN_KM:
                    continue
                paths.append(Path(st.station, "hfdl", int(r["khz"]) / 1000.0, _f(lat), _f(lon),
                                  True, float(r["snr"])))
                continue
            key = (int(r["gs"]), int(r["khz"]))
            if rep in mine:
                heard[key] = max(heard.get(key, float("-inf")), float(r["snr"]))
            else:
                others[key] = others.get(key, 0) + int(r["n"])
        covered = {}
        for r in listen:
            if int(r["rep"]) in mine:
                k = (int(r["rep"]), int(r["mhz"]))
                covered[k] = covered.get(k, 0.0) + float(r["covered"])
        listened = {mhz for (_, mhz), s in covered.items() if s >= HFDL_LISTEN_MIN_S}
        for (gs, khz), snr in sorted(heard.items()):
            if gs not in gs_pos:
                unplaced.add(gs)
                continue
            paths.append(Path(st.station, "hfdl", khz / 1000.0, _f(gs_pos[gs][0]),
                              _f(gs_pos[gs][1]), True, snr))
        for (gs, khz), n in sorted(others.items()):
            if n < HFDL_GS_MIN_OTHERS or khz // 1000 not in listened or (gs, khz) in heard:
                continue
            if gs not in gs_pos:
                unplaced.add(gs)
                continue
            paths.append(Path(st.station, "hfdl", khz / 1000.0, _f(gs_pos[gs][0]),
                              _f(gs_pos[gs][1]), False, None))
        if unplaced:
            out("reach: hfdl %s: ground station(s) %s have no position in "
                "sigmondb_public.transmitters; left out" % (
                    st.station, ", ".join(str(g) for g in sorted(unplaced))))
    return paths


def hfdl_paths(src, hour, roster, out=print, gs_pos=None):
    """gs_pos: {gs_id: (lat, lon)}; None reads sigmondb_public.transmitters through src."""
    on = _on_source(roster, "hfdl_reporters", "hfdl", out)
    if not on:
        return []
    names = _names(on)
    a, b = int(hour), int(hour) + 3600
    station_of = [next(i for i, (_, ns) in enumerate(on, 1) if n in ns) for n in names]
    frames = _read(src, hfdl_frame_sql(a, b, names, station_of), HFDL_FRAME_DTYPE)
    if len(frames) == 0:
        return []
    listen = _read(src, hfdl_listen_sql(a, b, names), HFDL_LISTEN_DTYPE)
    if gs_pos is None:
        gs_pos = read_gs_positions(src)
    return hfdl_paths_of(frames, listen, gs_pos, on, names, out)


# --- bins -----------------------------------------------------------------------------------

def bin_paths(paths, roster):
    """Rows keyed by EVIDENCE_COLUMNS, one per (station, source, band, bearing bin, distance
    bin) with evidence, counting distinct far ends.  First each station's Paths merge per
    (source, band, far end): the far end is Path.far when set, else its position.  A far end
    heard at all counts as heard, at its first heard Path's position and frequency, with its
    best SNR; one only missed sits at its first Path's.  Then each far end falls in one bin.  A
    far end is scored when reach.scorable passes for its frequency and its distance from the
    station's grid6 centre.  snr_best: the best SNR of the heard far ends; snr_med: the median
    of each heard far end's best; both None without one."""
    by_name = {s.station: s for s in roster}
    ends = {}
    for p in paths:
        if p.station not in by_name:
            continue
        band = reach.band_of(p.source, p.f_mhz)
        if band is None:
            continue
        who = ("far", p.far) if p.far else ("pos", round(p.lat, 4), round(p.lon, 4))
        key = (p.station, p.source, band, who)
        e = ends.get(key)
        if e is None or (p.heard and not e["heard"]):
            snr = e["snr"] if e is not None else None
            e = ends[key] = {"heard": p.heard, "p": p, "snr": snr}
        if p.heard and p.snr is not None and (e["snr"] is None or p.snr > e["snr"]):
            e["snr"] = p.snr
    acc = {}
    for (station, source, band, _), e in ends.items():
        st, p = by_name[station], e["p"]
        bins = reach.bin_of(st.lat, st.lon, p.lat, p.lon)
        if bins is None:
            continue
        d = ic.gc_dist_km((st.lat, st.lon), (p.lat, p.lon))
        e["scored"] = reach.scorable(p.f_mhz, d, source)
        acc.setdefault((station, source, band) + bins, []).append(e)
    rows = []
    for key in sorted(acc):
        h = [e for e in acc[key] if e["heard"]]
        m = [e for e in acc[key] if not e["heard"]]
        snrs = [e["snr"] for e in h if e["snr"] is not None]
        rows.append(dict(zip(EVIDENCE_COLUMNS, key + (
            len(h), len(m), sum(e["scored"] for e in h), sum(e["scored"] for e in m),
            max(snrs) if snrs else None,
            float(statistics.median(snrs)) if snrs else None))))
    return rows
