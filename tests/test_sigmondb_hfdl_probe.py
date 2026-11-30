"""hfdl_frame, hfdl_heard and hfdl_listen: tables and the chirp/ parser."""
import os
import sys
from datetime import datetime

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sigmondb import ddl  # noqa: E402
from sigmondb.ingest import chirp_row  # noqa: E402

RX = datetime(2026, 11, 29, 1, 0, 0)

NAMES = {
    "hfdl_frame": [
        "time", "reporter_id", "band", "freq_hz", "direction", "gs_id", "ac_icao",
        "lpdu_seq", "pdu_type", "slot", "bit_rate", "sig_level_db", "noise_level_db", "freq_skew_hz",
        "lat", "lon", "alt_ft", "pos_time", "detector_version", "schema_version"],
    "hfdl_heard": [
        "time", "reporter_id", "ac_icao", "lat", "lon", "pos_time", "gs_id", "freq_hz",
        "heard", "report_freq_hz", "detector_version", "schema_version"],
    "hfdl_listen": [
        "time", "reporter_id", "band", "span_s", "covered_s", "frames", "squitters",
        "aircraft_frames", "detector_version", "schema_version"],
}

FRAME = dict(
    time="2026-11-29T00:03:00.302603Z", reporter_id="AC0G/S", band="hfdl_8", freq_hz=8912000.0,
    direction="squitter", gs_id=7, ac_icao="", lpdu_seq=0, pdu_type="squitter", slot="a", bit_rate=300,
    sig_level_db=-40.5, noise_level_db=-60.0, freq_skew_hz=1.5, lat=None, lon=None,
    alt_ft=None, pos_time=None, detector_version="hfdl-probe-1", schema_version=1)
HEARD = dict(
    time="2026-11-29T00:03:00.302603Z", reporter_id="AC0G/S", ac_icao="A1B2C3", lat=40.0,
    lon=-75.0, pos_time=None, gs_id=7, freq_hz=8912000.0, heard=1, report_freq_hz=8912000.0,
    detector_version="hfdl-probe-1", schema_version=1)
LISTEN = dict(
    time="2026-11-29T00:00:00Z", reporter_id="AC0G/S", band="hfdl_8", span_s=600,
    covered_s=598.5, frames=12, squitters=4, aircraft_frames=8,
    detector_version="hfdl-probe-1", schema_version=1)
ROWS = {"hfdl_frame": FRAME, "hfdl_heard": HEARD, "hfdl_listen": LISTEN}


def _row(t, row):
    return chirp_row(t, row, received_at=RX, fallback_reporter="AC0G")


@pytest.mark.parametrize("t", sorted(NAMES))
def test_tables_and_columns(t):
    assert list(ddl.COLUMNS[t]) == NAMES[t] + ["engineering", "received_at"]
    assert "CREATE TABLE IF NOT EXISTS sigmondb.%s" % t in ddl.TABLES[t]


def test_frame_row_round_trip():
    out = _row("hfdl_frame", FRAME)
    cols = list(ddl.COLUMNS["hfdl_frame"])
    assert len(out) == len(cols)
    for c in ("lat", "lon", "alt_ft", "pos_time"):
        assert out[cols.index(c)] is None
    assert out[cols.index("time")] == datetime(2026, 11, 29, 0, 3, 0, 302603)
    assert out[cols.index("received_at")] == RX


def test_frame_lpdu_seq_round_trip_and_order_key():
    out = _row("hfdl_frame", dict(FRAME, lpdu_seq=2))
    cols = list(ddl.COLUMNS["hfdl_frame"])
    assert out[cols.index("lpdu_seq")] == 2
    assert cols.index("lpdu_seq") == cols.index("ac_icao") + 1
    assert "ORDER BY (reporter_id, gs_id, freq_hz, time, lpdu_seq)" in ddl.TABLES["hfdl_frame"]


def test_heard_row_round_trip():
    out = _row("hfdl_heard", HEARD)
    cols = list(ddl.COLUMNS["hfdl_heard"])
    assert len(out) == len(cols)
    assert out[cols.index("pos_time")] is None
    assert out[cols.index("heard")] == 1


def test_listen_row_round_trip():
    out = _row("hfdl_listen", LISTEN)
    assert len(out) == len(ddl.COLUMNS["hfdl_listen"])


@pytest.mark.parametrize("t", ["hfdl_frame", "hfdl_heard"])
def test_pos_time_becomes_naive_datetime(t):
    out = _row(t, dict(ROWS[t], pos_time="2026-11-29T00:02:44.000000Z"))
    v = out[list(ddl.COLUMNS[t]).index("pos_time")]
    assert v == datetime(2026, 11, 29, 0, 2, 44)
    assert v.tzinfo is None


def test_reporter_must_match_site():
    with pytest.raises(ValueError):
        _row("hfdl_frame", dict(FRAME, reporter_id="W2NAF"))


def test_unknown_key_dropped():
    out = _row("hfdl_frame", dict(FRAME, acars_message="secret"))
    assert len(out) == len(ddl.COLUMNS["hfdl_frame"])
    assert "secret" not in out
