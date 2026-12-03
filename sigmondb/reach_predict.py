"""Transmitter kinds, the monthly sunspot number, reliability arithmetic, and the inputs and
outputs of the two programs.

Pure functions.  One VOACAP / P.533 run, made for a reference transmitter, yields a median
SNR and its lower and upper decile spreads.  offset_db shifts that SNR to a kind's power and
required SNR; reliability and reliability_p533 turn the shifted margin into the fraction of
days the path closes.

PROGRAMS.  voacap_deck writes one voacapl deck (method 20) for a station-hour: one circuit per
  bin, the far end transmitting from the bin centre, the station receiving at its grid centre.
  parse_voacap reads voacapl's output back, keyed (bearing_bin, dist_bin, band).
  iturhfprop_input writes one ITURHFProp input for one far end (P.533); parse_iturhfprop reads
  its report, keyed band.  Both programs: isotropic antennas at both ends, rural man-made
  noise, 1 Hz bandwidth (so a required SNR in dB-Hz goes straight in).
"""
import datetime
import json
import math
import re
from typing import Callable, NamedTuple, Optional

from sigmondb import reach

REF_POWER_KW = 1.0
REF_REQ_SNR_DBHZ = 0.0
OPEN_RELIABILITY = 0.5
# Standard-normal 90th percentile: the decile spreads divide by it to give sigma.
Z90 = 1.2816

# NOAA SWPC predicted solar cycle; rows carry "time-tag" (YYYY-MM) and "predicted_ssn".
SSN_URL = "https://services.swpc.noaa.gov/json/solar-cycle/predicted-solar-cycle.json"

MODEL_BANDS = (1, 3, 5, 7, 10, 14, 18, 21, 24, 28, 103, 108, 114)
_AMATEUR = (1, 3, 5, 7, 10, 14, 18, 21, 24, 28)


class Kind(NamedTuple):
    name: str
    power_kw: float
    req_snr_dbhz: float
    bands: tuple


# Builder's values under the spec; Michael may change them; every cached row records them.
KINDS = {
    # -28 dB in 2.5 kHz = 6 dB-Hz
    "wspr": Kind("wspr", 0.005, 6.0, _AMATEUR),
    # FT8/FT4: -21 dB in 2.5 kHz = 13 dB-Hz
    "psk": Kind("psk", 0.1, 13.0, _AMATEUR),
    # HFDL: +10 dB in 2.5 kHz = 44 dB-Hz
    "hfdl": Kind("hfdl", 3.0, 44.0, (103, 108, 114)),
}


def predicted_ssn(month, fetch):
    """The predicted sunspot number for 'YYYY-MM', rounded; LookupError if absent."""
    for row in json.loads(fetch(SSN_URL)):
        if row.get("time-tag") == month and isinstance(row.get("predicted_ssn"), (int, float)):
            return int(round(row["predicted_ssn"]))
    raise LookupError(f"no predicted sunspot number for {month}")


def offset_db(power_kw, req_snr_dbhz):
    """dB to add to the reference run's SNR for a kind's power and required SNR."""
    return 10.0 * math.log10(power_kw / REF_POWER_KW) - req_snr_dbhz


def reliability(snr_med_db, snr_lo_db, snr_hi_db, offset_db):
    """VOACAP's split normal: P(SNR + offset >= 0).

    Sigma is snr_lo / 1.2816 when the margin is at or above the median's, snr_hi / 1.2816
    below it.  A zero spread is a step.
    """
    m = snr_med_db + offset_db
    spread = snr_lo_db if m >= 0 else snr_hi_db
    if spread <= 0:
        return 1.0 if m >= 0 else 0.0
    sigma = spread / Z90
    return 0.5 * (1.0 + math.erf(m / (sigma * math.sqrt(2.0))))


def reliability_p533(snr_med_db, snr_lo_db, snr_hi_db, offset_db):
    """ITU-R P.533 (P.842 hyperbola); snr_lo_db is DlSN, snr_hi_db is DuSN."""
    m = snr_med_db + offset_db
    spread = snr_lo_db if m >= 0 else snr_hi_db
    if spread <= 0:
        return 1.0 if m >= 0 else 0.0
    if m >= 0:
        pct = min(130.0 - 80.0 / (1.0 + m / snr_lo_db), 100.0)
    else:
        pct = max(80.0 / (1.0 + (-m) / snr_hi_db) - 30.0, 0.0)
    return pct / 100.0



# --- program inputs and outputs ---------------------------------------------------------------

# Both programs, both ends.  ITURHFProp reads only antenna types 11/13/14 and ships curtain
# arrays; VOACAP stays isotropic too so the two compare like for like.
ANTENNA = "isotropic"

# The scorer's band centres (reach._band: (lo + hi) / 2), so prediction and score agree.
BAND_FREQ_MHZ = {b.id: b.centre_mhz for b in reach.AMATEUR_BANDS + reach.HFDL_BANDS
                 if b.id in MODEL_BANDS}

# voacapl's FREQUENCY card holds 11 frequencies; 13 model bands make two decks per station-hour.
VOACAP_MAX_FREQS = 11
VOACAP_BAND_GROUPS = (_AMATEUR, KINDS["hfdl"].bands)

# Rural man-made noise: VOACAP takes -153 dBW in 1 Hz at 3 MHz; P.533 names the environment.
VOACAP_NOISE_DBW = 153.0
P533_NOISE = "RURAL"
# ITURHFProp's P.372 noise data on wd30 (the job runs there as wsprdaemon).
P372_DATA_DIR = "/home/wsprdaemon/reach-models/ITU-R-HF/P372/Data/"
P533_REPORT = "RPT_D | RPT_BMUF | RPT_PR | RPT_SNR | RPT_SNRD | RPT_SNRXX | RPT_BCR"


class PathPred(NamedTuple):
    """One path, one band.  snr_* in dB (1 Hz); snr_lo_db / snr_hi_db are the decile spreads
    below and above the median.  None where the program gave nothing."""
    muf_mhz: Optional[float]
    snr_med_db: Optional[float]
    snr_lo_db: Optional[float]
    snr_hi_db: Optional[float]
    luf_mhz: Optional[float]


NULL_PRED = PathPred(None, None, None, None, None)


def _hour_card(utc_hour):
    """Both programs count hours 1..24; UTC hour 0 is their 24."""
    if not 0 <= utc_hour <= 23:
        raise ValueError("utc_hour must be 0..23: %r" % (utc_hour,))
    return utc_hour or 24


def _year(year):
    return datetime.datetime.now(datetime.timezone.utc).year if year is None else year


def _band_of_freq(f_mhz, bands):
    """The band in bands whose centre this printed frequency is; None if none is."""
    best = min(bands, key=lambda b: abs(BAND_FREQ_MHZ[b] - f_mhz), default=None)
    if best is None or abs(BAND_FREQ_MHZ[best] - f_mhz) > 0.006:
        return None
    return best


def _voa_ll(lat, lon):
    return "%5.2f%s   %6.2f%s" % (abs(lat), "N" if lat >= 0 else "S",
                                  abs(lon), "W" if lon < 0 else "E")


def voacap_deck(station, month, utc_hour, ssn, bands, power_kw, req_snr_dbhz, *, year=None):
    """voacapl deck, method 20: one circuit per bin (36 x 32), at most 11 bands.

    The station (a reach.Station) receives at its grid6 centre; each far end transmits from
    reach.bin_centre.  Cards carry 2 decimals of a degree.  voacapl takes the transmitter's
    power from the transmit ANTENNA card's last field (kW; 0 there means 1 kW), not SYSTEM, and
    the required SNR from SYSTEM.  year labels the run only; the SSN drives the model.
    """
    bands = tuple(bands)
    if not bands or len(bands) > VOACAP_MAX_FREQS:
        raise ValueError("a VOACAP deck holds 1..%d bands, got %d" % (VOACAP_MAX_FREQS, len(bands)))
    if not 0.0 < round(power_kw, 4) < 100000.0:
        raise ValueError("power_kw must print as a positive f10.4: %r" % (power_kw,))
    lat0, lon0 = reach.grid6_centre(station.grid6)
    hour = _hour_card(utc_hour)
    freqs = "".join("%5.2f" % BAND_FREQ_MHZ[b] for b in bands)
    freqs += " 0.00" * (VOACAP_MAX_FREQS - len(bands))
    lines = [
        "COMMENT    view from here %s %04d-%02d %02d UTC" % (station.station, _year(year), month,
                                                         utc_hour),
        "LINEMAX      55",
        "COEFFS    CCIR",
        "TIME       %4d %4d    1    1" % (hour, hour),
        "MONTH      %4d%6.2f" % (_year(year), month),
        "SUNSPOT   %4d." % ssn,
        "LABEL     %-20s%-20s" % ("FAR", station.station[:20]),
        # power (ignored here, see ANTENNA), noise, min angle, req. rel, req. SNR, multipath
        "SYSTEM    %4.0f.%4.0f. 3.00  90.%5.1f 3.00 0.10" % (max(power_kw, 1.0),
                                                        VOACAP_NOISE_DBW, req_snr_dbhz),
        "FPROB      1.00 1.00 1.00 0.00",
        "ANTENNA       1    1    2   30     0.000[default/isotrope     ]  0.0%10.4f" % power_kw,
        "ANTENNA       2    2    2   30     0.000[default/isotrope     ]  0.0    0.0000",
        "FREQUENCY " + freqs,
        "METHOD       20    0",
    ]
    rx = _voa_ll(lat0, lon0)
    for b in range(reach.N_BEARINGS):
        for d in range(len(reach.DIST_EDGES_KM) - 1):
            tx = _voa_ll(*reach.bin_centre(lat0, lon0, b, d))
            lines.append("CIRCUIT   %s    %s  S     0" % (tx, rx))
            lines.append("EXECUTE")
    lines.append("QUIT")
    return "\n".join(lines) + "\n"


_LL = r"(\d+\.\d+)\s*([NS])\s+(\d+\.\d+)\s*([EW])"
_CIRCUIT = re.compile(r"^\s*CIRCUIT\s+" + _LL + r"\s+" + _LL)
_PAGE_PATH = re.compile(r"^\s+" + _LL + r"\s+-\s+" + _LL + r"\s")


def _ll(m, i):
    lat = float(m.group(i)) * (1 if m.group(i + 1) == "N" else -1)
    lon = float(m.group(i + 2)) * (1 if m.group(i + 3) == "E" else -1)
    return round(lat, 2), round(lon, 2)


def _num(field):
    """A number, or None for anything else: a blank, text, and NaN or infinity too (a NaN
    margin would read as reliability 0, a firm "closed"; missing is never closed)."""
    try:
        x = float(field)
    except ValueError:
        return None
    return x if math.isfinite(x) else None


def _complete(muf, snr_med, snr_lo, snr_hi):
    """A PathPred only when MUF and the whole SNR triple parsed; otherwise all-None, so a page
    or row cut short (say, a run killed on a timeout) never reaches reliability() half-filled."""
    if None in (muf, snr_med, snr_lo, snr_hi):
        return NULL_PRED
    return PathPred(muf, snr_med, snr_lo, snr_hi, None)


def parse_voacap(text):
    """voacapl method-20 output -> {(bearing_bin, dist_bin, band): PathPred}.

    The deck echo at the top names the circuits and the frequencies; every circuit's bins and
    bands get a key.  A circuit without a page, or with a page cut short, maps to all-None.
    Each page gives the MUF (FREQ row, second field), SNR, SNR LW and SNR UP per frequency.
    The page prints SNR to 1 dB (a known limit, up to about 0.03 in reliability).  Method 20
    prints no LUF.
    """
    lines = text.splitlines()
    bands, circuits = None, {}
    for ln in lines:
        if ln.lstrip().startswith("FREQUENCY") and bands is None:
            body = ln[ln.index("FREQUENCY") + 10:]
            fs = [_num(body[5 * i:5 * i + 5]) for i in range(VOACAP_MAX_FREQS)]
            bands = [_band_of_freq(f, MODEL_BANDS) if f else None for f in fs]
        m = _CIRCUIT.match(ln)
        if m:
            tx, rx = _ll(m, 1), _ll(m, 5)
            circuits[(tx, rx)] = reach.bin_of(rx[0], rx[1], tx[0], tx[1])
    out = {}
    if not bands:
        return out
    for key in circuits.values():
        if key is not None:
            for band in bands:
                if band is not None:
                    out[(key[0], key[1], band)] = NULL_PRED
    page, rows = None, {}

    def flush():
        if page is None or circuits.get(page) is None:
            return
        b, d = circuits[page]
        freq = rows.get("FREQ")
        muf = _num(freq[1]) if freq else None
        for i, band in enumerate(bands):
            if band is None:
                continue
            vals = [_num(rows[r][2 + i]) if r in rows else None
                    for r in ("SNR", "SNR LW", "SNR UP")]
            out[(b, d, band)] = _complete(muf, *vals)

    for ln in lines:
        m = _PAGE_PATH.match(ln)
        if m:
            flush()
            page, rows = (_ll(m, 1), _ll(m, 5)), {}
            continue
        if page is not None and len(ln) > 66:
            # 13 fields of 5 characters from column 1 (UT or blank, MUF, 11 frequencies), then
            # the row's name
            label = ln[66:].strip()
            if label:
                rows[label] = [ln[1 + 5 * i:6 + 5 * i].strip() for i in range(13)]
    flush()
    return out


def iturhfprop_input(station, month, utc_hour, ssn, far_lat, far_lon, bands, power_kw,
                     req_snr_dbhz, *, year=None, data_dir=P372_DATA_DIR):
    """ITURHFProp input for one path: the far end transmits from (far_lat, far_lon), the station
    receives at its grid6 centre (the one-point receiver area too).  Path.txpower is dB(kW);
    Path.hour counts 1..24.  Positions carry 4 decimals, as grid6_centre gives them.
    """
    lat0, lon0 = reach.grid6_centre(station.grid6)
    if power_kw <= 0:
        raise ValueError("power_kw must be positive: %r" % (power_kw,))
    rx = ("%.4f" % lat0, "%.4f" % lon0)
    lines = [
        'PathName "view from here %s"' % station.station,
        'PathTXName "FAR"',
        "Path.L_tx.lat %.4f" % far_lat,
        "Path.L_tx.lng %.4f" % far_lon,
        'TXAntFilePath "ISOTROPIC"',
        "TXGOS 0.0",
        'PathRXName "%s"' % station.station,
        "Path.L_rx.lat %s" % rx[0],
        "Path.L_rx.lng %s" % rx[1],
        'RXAntFilePath "ISOTROPIC"',
        "RXGOS 0.0",
        'AntennaOrientation "TX2RX"',
        "Path.year %d" % _year(year),
        "Path.month %d" % month,
        "Path.hour %d" % _hour_card(utc_hour),
        "Path.SSN %d" % ssn,
        "Path.frequency " + ",".join(repr(BAND_FREQ_MHZ[b]) for b in bands),
        "Path.txpower %.4f" % (10.0 * math.log10(power_kw)),
        "Path.BW 1.0",
        "Path.SNRr %.1f" % req_snr_dbhz,
        "Path.SNRXXp 90",
        'Path.ManMadeNoise "%s"' % P533_NOISE,
        'Path.Modulation "ANALOG"',
        'Path.SorL "SHORTPATH"',
        'RptFileFormat "%s"' % P533_REPORT,
    ]
    for corner in ("LL", "LR", "UL", "UR"):
        lines += ["%s.lat %s" % (corner, rx[0]), "%s.lng %s" % (corner, rx[1])]
    lines += ["latinc 1.0", "lnginc 1.0", 'DataFilePath "%s"' % data_dir]
    return "\n".join(lines) + "\n"


_COLUMN = re.compile(r"^Column\s+(\d+):\s+(\S+)")


def parse_iturhfprop(text, bands=MODEL_BANDS):
    """ITURHFProp report -> {band: PathPred} for every band in bands; a band without a row
    maps to all-None, as does a row missing BMUF, SNR, DuSN or DlSN.  MUF = BMUF;
    snr_lo = DlSN, snr_hi = DuSN.  P.533 reports no LUF."""
    out = {b: NULL_PRED for b in bands}
    cols, inside = {}, False
    for ln in text.splitlines():
        m = _COLUMN.match(ln.strip())
        if m:
            cols[m.group(2)] = int(m.group(1)) - 1
            continue
        if "Calculated Parameters" in ln:
            inside = "End" not in ln
            continue
        if not inside or "," not in ln:
            continue
        f = [x.strip() for x in ln.split(",")]
        try:
            band = _band_of_freq(float(f[cols["Frequency"]]), bands)
        except (KeyError, IndexError, ValueError):
            continue
        if band is None:
            continue

        def col(name):
            i = cols.get(name)
            return _num(f[i]) if i is not None and i < len(f) else None

        out[band] = _complete(col("BMUF"), col("SNR"), col("DlSN"), col("DuSN"))
    return out
