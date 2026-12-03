"""Transmitter kinds, the monthly sunspot number, and reliability arithmetic.

Pure functions.  One VOACAP / P.533 run, made for a reference transmitter, yields a median
SNR and its lower and upper decile spreads.  offset_db shifts that SNR to a kind's power and
required SNR; reliability and reliability_p533 turn the shifted margin into the fraction of
days the path closes.
"""
import json
import math
from typing import Callable, NamedTuple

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
        if row.get("time-tag") == month:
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
