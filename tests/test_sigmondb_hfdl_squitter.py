"""hfdl_squitter: one row per squitter window hfdl-recorder analysed, shipped from 2026-12."""
import json
import os
import sys
from datetime import datetime

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sigmondb import ddl  # noqa: E402
from sigmondb.ingest import CHIRP_TABLES, chirp_row  # noqa: E402

RX = datetime(2026, 12, 14, 3, 0, 0)

# Made by hfdl-recorder 402b8ea's squitter_for() from its own test fixture (T6ROW), so the
# columns and types here are the ones a station ships.
ROW = json.loads(r'''{"time": "2026-11-03T16:00:02.461538Z", "reporter_id": "AC0G/B4", "tx_id": "hfdl:4", "centre_hz": 11387000.0, "detector_version": "hfdl-analyzer-2", "schema_version": 1, "radiod_id": "AC0G-B4-status.local", "window_file": "4-11387-1800.npz", "found": 1, "reason": "ok", "excluded": "", "flags": "unresolved_multipath", "t0_utc": 1793721602.4315379, "nominal_utc": 1793721602.4615386, "arrival_utc": 1793721602.5453842, "a1_utc": 1793721602.7942731, "delay_s": 0.08384567480692226, "delay_counter_s": 0.08351056842431603, "label_diff_s": 0.00033510633063826845, "arrival_offset_s": 0.11384636145243007, "arrival_input_index": 85743399744313.89, "snr_db": 29.95128155316765, "peak_width_s": 0.0006770833333333334, "second_peak_ratio": 0.0950764016586867, "second_peak_delay_s": 0.031244791666666667, "doppler_hz": -0.46586550025926954, "lobe_distortion": 0.04587881142756676, "prekey_lead_s": 0.23113340786071276, "m1_shift": 0, "frame_index": 1800, "frame_offset": 1, "t_level_active": "T6", "utc_sync": 1, "offset_ns": -16180559, "anchor_source": "rtp_to_utc+authority", "anchor_age_s": 158.87282272727273, "label_origin": "", "label_sigma_ns": null, "label_tier_utc": "", "engineering": {"fs": "6000.0", "gs_name": "Riverhead, New York", "band": "HFDL11", "band_fs": "220000.0", "band_center_hz": "11287000.0", "anchor_id": "1.0", "anchor_rtp": "704000.0", "rtp0": "35656021.0", "lead_s": "0.03", "n_nonfinite": "0.0", "input_index0": "85743384989825.45", "input_samprate": "129600000.0", "input_epoch_gps_s": "1477095220.2548084", "n_gap_samples": "0.0", "counter_map": "{\"ilen\": 2592000, \"input_epoch_gps_s\": 1477095220.2548084, \"input_ref\": 85738554432000, \"input_samprate\": 129600000, \"n_agree\": 5, \"olen\": 4400, \"rtp_ref\": 27456000}", "decimation": "{\"down\": 110, \"edge_hz\": 3000.0, \"flat_hz\": 2800.0, \"id\": \"fft-band-select-v1\", \"in_fs\": 220000, \"mix_hz\": 100000, \"out_fs\": 6000, \"up\": 3}"}}''')


def _row(row):
    return chirp_row("hfdl_squitter", row, received_at=RX, fallback_reporter="AC0G")


def test_table_takes_every_column_the_station_ships():
    cols = list(ddl.COLUMNS["hfdl_squitter"])
    shipped = [k for k in ROW if k != "engineering"]
    assert cols == shipped + ["engineering", "received_at"]
    assert "CREATE TABLE IF NOT EXISTS sigmondb.hfdl_squitter" in ddl.TABLES["hfdl_squitter"]


def test_ingest_reads_chirp_hfdl_squitter_files():
    assert "hfdl_squitter" in CHIRP_TABLES


def test_row_round_trip():
    out = _row(ROW)
    cols = list(ddl.COLUMNS["hfdl_squitter"])
    assert len(out) == len(cols)
    assert out[cols.index("time")] == datetime(2026, 11, 3, 16, 0, 2, 461538)
    assert out[cols.index("found")] == 1 and out[cols.index("utc_sync")] == 1
    assert out[cols.index("label_sigma_ns")] is None
    assert out[cols.index("received_at")] == RX


def test_a_window_with_no_squitter_still_loads():
    miss = dict(ROW, found=0, reason="no_peak", arrival_utc=None, a1_utc=None, delay_s=None,
                delay_counter_s=None, snr_db=None, utc_sync=None)
    out = _row(miss)
    cols = list(ddl.COLUMNS["hfdl_squitter"])
    assert out[cols.index("found")] == 0 and out[cols.index("delay_s")] is None


def test_reporter_must_match_site():
    with pytest.raises(ValueError):
        _row(dict(ROW, reporter_id="W2NAF"))
