"""sigmondb reach: transmitter kinds, the predicted sunspot number, reliability arithmetic."""
import pytest

from sigmondb import reach_predict as rp
from sigmondb.reach_predict import (KINDS, MODEL_BANDS, offset_db, predicted_ssn, reliability,
                                    reliability_p533)

BOTH = [reliability, reliability_p533]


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
