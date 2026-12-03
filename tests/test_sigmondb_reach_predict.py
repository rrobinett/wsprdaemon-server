"""sigmondb reach: transmitter kinds, the predicted sunspot number, reliability arithmetic,
and the VOACAP / ITURHFProp inputs and outputs."""
import math
import re
from pathlib import Path

import pytest

from sigmondb import reach
from sigmondb import reach_predict as rp
from sigmondb.reach_predict import (ANTENNA, BAND_FREQ_MHZ, KINDS, MODEL_BANDS,
                                    VOACAP_BAND_GROUPS, PathPred, iturhfprop_input, offset_db,
                                    parse_iturhfprop, parse_voacap, predicted_ssn, reliability,
                                    reliability_p533, voacap_deck)

BOTH = [reliability, reliability_p533]
DATA = Path(__file__).parent / "data" / "reach_predict"
# AC0G-ND, public grid EN16ov; the station only ever appears at its grid centre
ND = reach.Station("AC0G-ND", "EN16ov", *reach.grid6_centre("EN16ov"), "", "", ())
NULL = PathPred(None, None, None, None, None)


def test_kinds_and_bands():
    assert KINDS["wspr"].power_kw == 0.005 and KINDS["wspr"].req_snr_dbhz == 6.0
    assert KINDS["psk"].power_kw == 0.1 and KINDS["psk"].req_snr_dbhz == 13.0
    assert KINDS["hfdl"].bands == (103, 108, 114)
    assert 50 not in MODEL_BANDS


def test_predicted_ssn_reads_the_month():
    body = b'[{"time-tag":"2026-12","predicted_ssn":80.9},{"time-tag":"2027-01","predicted_ssn":79.2}]'
    assert predicted_ssn("2026-12", lambda url: body) == 81


def test_predicted_ssn_refuses_a_missing_month():
    with pytest.raises(LookupError):
        predicted_ssn("2031-01", lambda url: b'[]')


@pytest.mark.parametrize("f", BOTH)
def test_reliability_is_half_at_the_median(f):
    assert f(13.0, 7.0, 6.0, -13.0) == pytest.approx(0.5)


@pytest.mark.parametrize("f", BOTH)
def test_reliability_uses_the_upper_spread_above_the_median(f):
    # required SNR at the upper decile (median 10 + 6 = 16 dB): 10 % of days reach it
    assert f(10.0, 8.0, 6.0, -16.0) == pytest.approx(0.10, abs=0.01)


@pytest.mark.parametrize("f", BOTH)
def test_reliability_uses_the_lower_spread_below_the_median(f):
    # required SNR at the lower decile (median 10 - 8 = 2 dB): 90 % of days reach it
    assert f(10.0, 8.0, 6.0, -2.0) == pytest.approx(0.90, abs=0.01)


def test_the_curves_differ_between_deciles():
    assert reliability_p533(10.0, 8.0, 6.0, -6.0) == pytest.approx(0.7667, abs=1e-3)
    assert reliability(10.0, 8.0, 6.0, -6.0) == pytest.approx(0.739, abs=2e-3)


def test_p533_clamps():
    assert reliability_p533(10.0, 8.0, 6.0, 100.0) == 1.0
    assert reliability_p533(10.0, 8.0, 6.0, -100.0) == 0.0
    assert 0.0 <= reliability(10.0, 8.0, 6.0, -100.0) <= reliability(10.0, 8.0, 6.0, 100.0) <= 1.0


@pytest.mark.parametrize("f", BOTH)
def test_zero_spread_is_a_step(f):
    assert f(10.0, 0.0, 0.0, 1.0) == 1.0
    assert f(10.0, 0.0, 0.0, -10.5) == 0.0
    assert f(10.0, -3.0, -3.0, -10.0) == 1.0
    # each side uses its own spread: lo above the margin's zero, hi below it
    assert f(10.0, 6.0, 0.0, -10.5) == 0.0
    assert f(10.0, 0.0, 6.0, -9.5) == 1.0


def test_offset_db():
    assert offset_db(0.005, 6.0) == pytest.approx(-29.01, abs=0.01)
    assert offset_db(rp.REF_POWER_KW, rp.REF_REQ_SNR_DBHZ) == 0.0


def test_predicted_ssn_refuses_a_null_month():
    for body in (b'[{"time-tag":"2026-12","predicted_ssn":null}]', b'[{"time-tag":"2026-12"}]'):
        with pytest.raises(LookupError):
            predicted_ssn("2026-12", lambda url: body)


# --- program inputs and outputs ---------------------------------------------------------------


def test_band_freqs_are_the_scorer_centres():
    assert set(BAND_FREQ_MHZ) == set(MODEL_BANDS)
    assert BAND_FREQ_MHZ[7] == 7.15 and BAND_FREQ_MHZ[14] == 14.175
    assert (BAND_FREQ_MHZ[103], BAND_FREQ_MHZ[108], BAND_FREQ_MHZ[114]) == (5.45, 11.0, 18.0)
    assert ANTENNA == "isotropic"
    assert sorted(b for g in VOACAP_BAND_GROUPS for b in g) == sorted(MODEL_BANDS)
    assert all(len(g) <= 11 for g in VOACAP_BAND_GROUPS)


def test_voacap_deck_has_one_circuit_per_bin():
    deck = voacap_deck(ND, 12, 18, 81, KINDS["wspr"].bands, rp.REF_POWER_KW,
                       rp.REF_REQ_SNR_DBHZ, year=2026)
    lines = deck.splitlines()
    circuits = [ln for ln in lines if ln.startswith("CIRCUIT")]
    assert len(circuits) == 36 * 32 == len([ln for ln in lines if ln == "EXECUTE"])
    # the far end transmits (first point), the station receives at its grid centre (second)
    assert all(ln[30:46] == "46.90N    96.79W" for ln in circuits)
    lat, lon = reach.bin_centre(ND.lat, ND.lon, 0, 0)
    assert circuits[0][10:16] == "%5.2fN" % lat
    assert "METHOD       20    0" in lines
    assert "SUNSPOT     81." in lines
    assert "MONTH      2026 12.00" in lines
    assert "TIME         18   18    1    1" in lines
    assert lines[-1] == "QUIT"
    freq = next(ln for ln in lines if ln.startswith("FREQUENCY"))
    assert freq[10:30] == " 1.90 3.75 5.35 7.15"


def test_voacap_deck_writes_power_on_the_transmit_antenna_and_req_snr_on_system():
    lines = voacap_deck(ND, 12, 0, 81, (103, 108, 114), 0.005, 6.0, year=2026).splitlines()
    tx = next(ln for ln in lines if ln.startswith("ANTENNA       1"))
    rx = next(ln for ln in lines if ln.startswith("ANTENNA       2"))
    assert tx[-10:] == "    0.0050" and "isotrope" in tx and "isotrope" in rx
    system = next(ln for ln in lines if ln.startswith("SYSTEM"))
    assert system == "SYSTEM       1. 153. 3.00  90.  6.0 3.00 0.10"
    assert "TIME         24   24    1    1" in lines     # VOACAP counts hours 1..24
    assert next(ln for ln in lines if ln.startswith("FREQUENCY"))[10:25] == " 5.4511.0018.00"


def test_voacap_deck_refuses_what_it_cannot_write():
    with pytest.raises(ValueError):
        voacap_deck(ND, 12, 18, 81, MODEL_BANDS, 1.0, 0.0, year=2026)     # 13 > 11 frequencies
    with pytest.raises(ValueError):
        voacap_deck(ND, 12, 18, 81, (7,), 0.00001, 0.0, year=2026)      # 0.0000 kW reads as 1 kW


def test_iturhfprop_input_puts_the_station_at_the_receiver():
    far = reach.bin_centre(ND.lat, ND.lon, 5, 9)
    text = iturhfprop_input(ND, 12, 18, 81, far[0], far[1], (7, 14, 28), 0.005, 6.0, year=2026)
    kv = dict(ln.split(" ", 1) for ln in text.splitlines() if ln.strip())
    assert (kv["Path.L_rx.lat"], kv["Path.L_rx.lng"]) == ("46.8958", "-96.7917")
    for corner in ("LL", "LR", "UL", "UR"):
        assert (kv[corner + ".lat"], kv[corner + ".lng"]) == ("46.8958", "-96.7917")
    assert (kv["Path.L_tx.lat"], kv["Path.L_tx.lng"]) == ("%.4f" % far[0], "%.4f" % far[1])
    assert kv["Path.frequency"] == "7.15,14.175,28.85"
    assert kv["Path.txpower"] == "%.4f" % (10 * math.log10(0.005))
    assert kv["Path.SNRr"] == "6.0" and kv["Path.BW"] == "1.0"
    assert kv["Path.hour"] == "18" and kv["Path.month"] == "12" and kv["Path.SSN"] == "81"
    assert kv["TXAntFilePath"] == kv["RXAntFilePath"] == '"ISOTROPIC"'
    assert kv["Path.ManMadeNoise"] == '"RURAL"'
    assert "RPT_SNRD" in kv["RptFileFormat"] and "RPT_BMUF" in kv["RptFileFormat"]
    hour0 = iturhfprop_input(ND, 1, 0, 81, far[0], far[1], (7,), 1.0, 0.0, year=2027)
    assert "Path.hour 24" in hour0.splitlines()


def test_no_position_finer_than_the_grid_centre():
    deck = voacap_deck(ND, 12, 18, 81, (7,), 1.0, 0.0, year=2026)
    assert not re.search(r"\d\.\d{3,}[NSEW]", deck)
    far = reach.bin_centre(ND.lat, ND.lon, 0, 0)
    text = iturhfprop_input(ND, 12, 18, 81, far[0], far[1], (7,), 1.0, 0.0, year=2026)
    for ln in text.splitlines():
        if ln.split(" ")[0].endswith((".lat", ".lng")):
            assert re.fullmatch(r"-?\d+\.\d{4}", ln.split(" ")[1])


# Fixtures: AC0G-ND (EN16ov centre) receiving, December 2026, 00 UTC, SSN 81, reference
# transmitter, made on wd30 from voacap_deck / iturhfprop_input.  VOACAP: amateur deck trimmed
# to bins (0, 0), (5, 9), (9, 31).  P.533: one path from bin (5, 9), all 13 bands.
VOACAP_OUT = DATA / "voacap_en16ov_2026-12_00z.out"
P533_OUT = DATA / "p533_en16ov_2026-12_00z_b5d9.txt"


def test_parse_voacap_reads_the_fixture():
    got = parse_voacap(VOACAP_OUT.read_text())
    assert set(got) == {(b, d, band) for b, d in ((0, 0), (5, 9), (9, 31))
                        for band in KINDS["wspr"].bands}
    assert got[(5, 9, 21)] == PathPred(16.0, 27.0, 26.7, 25.5, None)
    assert got[(0, 0, 7)] == PathPred(7.1, 77.0, 20.8, 12.3, None)
    # the long path's page carries an extra RANGLE row
    assert got[(9, 31, 1)] == PathPred(17.7, -59.0, 13.2, 8.6, None)
    assert got[(9, 31, 28)].snr_med_db == 4.0


def test_parse_voacap_leaves_a_missing_circuit_null():
    text = VOACAP_OUT.read_text()
    pages = text.split("     CCIR Coefficients")
    dropped = "     CCIR Coefficients".join(p for p in pages if "55.36 N   65.13 W -" not in p)
    got = parse_voacap(dropped)
    assert len(got) == 30
    assert all(got[(5, 9, band)] == NULL for band in KINDS["wspr"].bands)
    assert got[(0, 0, 7)].snr_med_db == 77.0 and got[(9, 31, 1)].muf_mhz == 17.7


def test_parse_iturhfprop_reads_the_fixture():
    got = parse_iturhfprop(P533_OUT.read_text())
    assert set(got) == set(MODEL_BANDS)
    assert got[7] == PathPred(14.85, 55.08, 16.18, 11.77, None)
    # 18.118 MHz (17 m) and 18.0 MHz (HFDL 14-22) stay apart
    assert got[18] == PathPred(14.85, 37.60, 17.47, 14.55, None)
    assert got[114] == PathPred(14.85, 37.86, 17.46, 14.55, None)
    assert parse_iturhfprop(P533_OUT.read_text(), bands=(103,)) == {
        103: PathPred(14.85, 53.04, 16.39, 11.86, None)}


def test_parse_iturhfprop_empty_is_all_null():
    assert parse_iturhfprop("") == {b: NULL for b in MODEL_BANDS}
    assert parse_iturhfprop("", bands=(103, 108, 114)) == {b: NULL for b in (103, 108, 114)}
    head = P533_OUT.read_text().split("************************ Calculated Parameters")[0]
    assert parse_iturhfprop(head) == {b: NULL for b in MODEL_BANDS}


def test_fixtures_hold_no_position_finer_than_a_grid_centre():
    lat0, lon0 = reach.grid6_centre("EN16ov")
    text = P533_OUT.read_text()
    assert "%.6f" % lat0 in text and "%.6f" % abs(lon0) in text
    for m in re.finditer(r"(\d+\.\d+) [NSEW]", text):
        assert re.fullmatch(r"\d+\.\d{4}00", m.group(1))
    pairs = re.findall(r"(\d+\.\d+) ?[NS]\s+(\d+\.\d+) ?[EW]", VOACAP_OUT.read_text())
    assert len(pairs) == 12           # 3 CIRCUIT cards and 3 page headers, two points each
    assert all(re.fullmatch(r"\d+\.\d\d", x) for pair in pairs for x in pair)


@pytest.mark.parametrize("grid", ["EN16ov", "QF56od", "KP20le"])
def test_every_deck_circuit_comes_back_to_its_own_bin(grid):
    # a deck's echo alone (no pages): every bin x band keyed, all null, despite 2-decimal cards
    st = reach.Station("X", grid, *reach.grid6_centre(grid), "", "", ())
    got = parse_voacap(voacap_deck(st, 6, 12, 100, (103, 108, 114), 1.0, 0.0, year=2026))
    assert set(got) == {(b, d, band) for b in range(36) for d in range(32)
                        for band in (103, 108, 114)}
    assert set(got.values()) == {NULL}


def test_parse_voacap_nulls_a_page_cut_short():
    # a run killed partway: the last page stops before its SNR LW / SNR UP rows
    text = VOACAP_OUT.read_text()
    cut = text[:text.rindex("RPWRG")]
    cut = cut[:cut.rindex("\n") + 1]
    got = parse_voacap(cut)
    assert all(got[(9, 31, band)] == NULL for band in KINDS["wspr"].bands)
    assert got[(5, 9, 21)] == PathPred(16.0, 27.0, 26.7, 25.5, None)


def test_parse_iturhfprop_nulls_a_short_row():
    text = P533_OUT.read_text()
    row7 = next(ln for ln in text.splitlines() if ",    7.150," in ln)
    short = text.replace(row7, ",".join(row7.split(",")[:7]))       # through SNR; no DuSN/DlSN
    got = parse_iturhfprop(short)
    assert got[7] == NULL
    assert got[14].snr_med_db == 57.44
    blank = text.replace(row7, row7.replace("  16.18,", "   nan?,"))  # DlSN unreadable
    assert parse_iturhfprop(blank)[7] == NULL


@pytest.mark.parametrize("field", ["nan", "-nan", "NaN", "inf", "-inf", "Infinity", " nan "])
def test_a_non_finite_number_reads_as_missing(field):
    """A NaN or infinite field must never reach reliability(): NaN compares false with 0, so
    it would come out 0.0, a firm "closed".  Missing is never closed."""
    from sigmondb import reach_predict as rp
    assert rp._num(field) is None
    text = P533_OUT.read_text()
    row7 = next(ln for ln in text.splitlines() if ",    7.150," in ln)
    nan = text.replace(row7, row7.replace("  16.18,", "%7s," % field.strip()))   # DlSN
    got = parse_iturhfprop(nan)
    assert got[7] == NULL and got[14].snr_med_db == 57.44
