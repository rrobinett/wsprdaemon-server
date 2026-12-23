"""wd30's tar ingester parses chirp/ into sigmondb rows, behind a gate."""
import io
import json
import os
import sys
import tarfile
import types as _types
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
for _mod in ('clickhouse_connect', 'clickhouse_driver'):
    if _mod not in sys.modules:
        _stub = _types.ModuleType(_mod)
        _stub.Client = object
        _stub.get_client = lambda **kw: None
        sys.modules[_mod] = _stub

import wsprdaemon_server as ws  # noqa: E402
from sigmondb import ddl  # noqa: E402
from sigmondb.ingest import chirp_row, insert_sql  # noqa: E402

MTIME = 1794340800
A = "chirp/AC0G=B4_EM38ww/AC0G_B4/arrival.jsonl"
C = "chirp/AC0G=B4_EM38ww/AC0G_B4/capture.jsonl"
SW = "chirp/AC0G=B4_EM38ww/AC0G_B4/sweep.jsonl"
DW = "chirp/AC0G=B4_EM38ww/AC0G_B4/scout_dwell.jsonl"
SPOT_PATH = "wspr/spots/AC0G=ND_EN16ov/KA9Q_DXE/20/260518_1230_spots.txt"
SPOT_LINE = (
    b'260518 1230 5 -12 0.3 14.097150 K1ABC FN42 33 0 '
    b'1 50 4500 100 0 1 0 1 -125.5 -124.0 '
    b'20 EN16ov AC0G/ND 2000 270.5 41.0 -71.0 90.5 41.0 -73.0 '
    b'0.0 0.0 0 1\n')
ARR = dict(
    time="2026-11-10T17:46:58.461539Z", reporter_id="AC0G/B4", tx_id="hfdl:4", group_key="g",
    centre_hz=8.9e6, rate_hz_per_s=0.0, delay_ns=12345, delay_sigma_ns=None, level_db=-90.0,
    margin_db=None, half_band_db=None, clean_tag="", doppler_hz=None, phase_rate=None,
    carrier_phase_rad=None, s4=None, sigma_phi_rad=None, detector_version="v1",
    schema_version=1, engineering={"delay_basis": "counter"})
ARR2 = dict(ARR, time="2026-11-10T17:47:58Z", delay_ns=999)
CAP = dict(
    time="2026-11-10T17:00:00.000Z", reporter_id="AC0G/B4", centre_hz=8.9e6, rate_hz_per_s=0.0,
    duration_s=3600.0, n_sweeps=None, expected={"hfdl:4": 1}, null_max_db=None,
    null_median_db=None, n_expected=1, n_found=1, detector_version="v1", ring_ref="",
    schema_version=1, engineering={})


def idx(c, t="arrival"):
    return ddl.COLUMNS[t].index(c)


def _jsonl(items):
    return b"".join(json.dumps(i).encode() + b"\n" for i in items)


def _tar(tmp, members):
    p = tmp / "t.tbz"
    with tarfile.open(p, "w:bz2") as tf:
        for name, data in members.items():
            ti = tarfile.TarInfo(name)
            ti.size = len(data)
            tf.addfile(ti, io.BytesIO(data))
    os.utime(p, (MTIME, MTIME))
    return p


def test_hand_made_tar_yields_rows_with_tar_mtime(tmp_path):
    r = ws.extract_and_parse_tbz(_tar(tmp_path, {A: _jsonl([ARR, ARR2]), C: _jsonl([CAP])}),
                                 tmp_path / "x", None, None, "chirp")
    assert len(r) == 6 and (len(r[5]["arrival"]), len(r[5]["capture"])) == (2, 1)
    assert r[5]["arrival"][0][idx("received_at")] == datetime.utcfromtimestamp(MTIME)


def test_gate_off_reads_no_chirp(tmp_path):
    r = ws.extract_and_parse_tbz(_tar(tmp_path, {A: _jsonl([ARR])}), tmp_path / "x", None, None, None)
    assert len(r) == 6 and r[5] == {}


def test_bad_chirp_never_costs_spots(tmp_path):
    r = ws.extract_and_parse_tbz(_tar(tmp_path, {SPOT_PATH: SPOT_LINE, A: b"\x00garbage\n"}),
                                 tmp_path / "x", None, None, "chirp")
    assert len(r[1]) == 1 and r[5].get("arrival", []) == []


def test_chirp_parse_exception_never_costs_spots(tmp_path, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("boom")
    monkeypatch.setattr(ws, "process_chirp_files", boom)
    r = ws.extract_and_parse_tbz(_tar(tmp_path, {SPOT_PATH: SPOT_LINE, A: _jsonl([ARR])}),
                                 tmp_path / "x", None, None, "chirp")
    assert len(r[1]) == 1 and r[5] == {}


def test_unknown_table_and_wrong_depth_skipped(tmp_path):
    r = ws.extract_and_parse_tbz(
        _tar(tmp_path, {"chirp/S/R/path.jsonl": _jsonl([ARR]), "chirp/S/arrival.jsonl": _jsonl([ARR])}),
        tmp_path / "x", None, None, "chirp")
    assert not any(r[5].values())


def test_reporter_falls_back_to_the_tar_site(tmp_path):
    r = ws.extract_and_parse_tbz(_tar(tmp_path, {A: _jsonl([dict(ARR, reporter_id="")])}),
                                 tmp_path / "x", None, None, "chirp")
    assert r[5]["arrival"][0][idx("reporter_id")] == "AC0G/B4"


def test_station_drift_v2_from_a_hyphenated_site_dir(tmp_path):
    drift = dict(time="2026-12-08T06:10:00Z", reporter_id="AC0G-B1", host_key="k",
                 hostname="b1", release="v3.96", baseline="", n_fault=0, n_drift=0,
                 n_accepted=0, counts_json="{}", faults_json="[]", reminders_json="[]",
                 receivers_json="[]", schema_version=2, station="AC0G-B1", site_name="AC0G",
                 role="radiod-only", rx_call="AC0G-B1", rx_grid="EM38ww")
    path = "chirp/AC0G-B1_EM38ww/AC0G-B1/station_drift.jsonl"
    r = ws.extract_and_parse_tbz(_tar(tmp_path, {path: _jsonl([drift])}),
                                 tmp_path / "x", None, None, "chirp")
    rows = r[5]["station_drift"]
    i = lambda c: idx(c, "station_drift")
    assert len(rows) == 1
    assert (rows[0][i("sender")], rows[0][i("reporter_id")], rows[0][i("station")],
            rows[0][i("role")]) == ("AC0G-B1", "AC0G-B1", "AC0G-B1", "radiod-only")


def test_insert_chirp_rows_per_table_and_false_on_error():
    calls = []

    class Fake:
        def execute(self, sql, rows):
            calls.append((sql, len(rows)))

    rows = {"arrival": [(1,)] * 3, "capture": [(2,)]}
    assert ws.insert_chirp_rows(Fake(), rows, 2) is True
    assert [c[0] for c in calls].count(insert_sql("arrival")) == 2   # 3 rows, batch 2
    assert calls[-1] == (insert_sql("capture"), 1)

    class Bad:
        def execute(self, sql, rows):
            raise RuntimeError("down")
    assert ws.insert_chirp_rows(Bad(), rows, 10) is False


def test_gate_defaults_off():
    assert ws.DEFAULT_CONFIG['ingest_chirp'] is False
    assert ws.DEFAULT_CONFIG['chirp_subdir'] == 'chirp'


SWEEP = dict(
    time="2026-11-10T17:46:58Z", reporter_id="AC0G/B4", view="wide", centre_hz=8.9e6,
    span_hz=3000.0, rate_hz_per_s=-125.5, period_s=10.0, duration_s=None, snr_db=14.5,
    n_sweeps=3, fit_score=0.97, clipped=0, matched_key="", bin_hz=11.7, frame_s=0.08,
    detector_version="v1", schema_version=1, engineering={})
DWELL = dict(
    time="2026-11-10T17:46:00Z", reporter_id="", view="wide", centre_hz=8.9e6, span_hz=3000.0,
    bin_hz=11.7, frame_s=0.08, duration_s=60.0, n_frames=750, noise_db=None, n_streaks=2,
    detector_version="v1", schema_version=1, engineering={})


def test_scout_files_ingest_beside_arrivals(tmp_path):
    r = ws.extract_and_parse_tbz(
        _tar(tmp_path, {A: _jsonl([ARR]), SW: _jsonl([SWEEP]), DW: _jsonl([DWELL])}),
        tmp_path / "x", None, None, "chirp")
    rows = r[5]
    assert {"arrival", "sweep", "scout_dwell"} <= set(rows)
    want = datetime.utcfromtimestamp(MTIME)
    for t in ("arrival", "sweep", "scout_dwell"):
        assert len(rows[t]) == 1 and rows[t][0][idx("received_at", t)] == want
    assert rows["scout_dwell"][0][idx("reporter_id", "scout_dwell")] == "AC0G/B4"


def test_bad_sweep_never_costs_spots(tmp_path):
    r = ws.extract_and_parse_tbz(
        _tar(tmp_path, {SPOT_PATH: SPOT_LINE, A: _jsonl([ARR]), SW: b"\x00garbage\n"}),
        tmp_path / "x", None, None, "chirp")
    assert len(r[1]) == 1 and len(r[5]["arrival"]) == 1 and r[5].get("sweep", []) == []


# station_status (design 2026-12-23): one row per station per tick, sender rules as station_drift 2.
T0 = datetime(2026, 12, 23, 12, 0, 0)


def _status_row(**kw):
    row = dict(
        time="2026-12-23T11:59:30Z", reporter_id="AC0G/B4", station="AC0G/B4",
        host_key="0123456789ab", role="full", rx_call="AC0G/B4", rx_grid="EM38ww",
        uptime_s=86400, interval_sec=300, verdict="VALID", reason="all blocks valid",
        blocks_json="{}", services_json="{}", devices_json="{}", clients_json="{}",
        timing_json="{}", uploads_json="{}", schema_version=1)
    row.update(kw)
    return row


def _col(out, c):
    return out[ddl.COLUMNS["station_status"].index(c)]


def test_station_status_row_accepted():
    row = _status_row(reporter_id="AC0G/B4", station="AC0G/B4", rx_call="AC0G/B4")
    out = chirp_row("station_status", row, fallback_reporter="AC0G=B4", received_at=T0)
    assert out is not None and _col(out, "sender") == "AC0G=B4"
    assert _col(out, "received_at") == T0


def test_station_status_hyphen_designator_end_to_end():
    # The form stations send: the tar's RX_SITE and the row's own claims all AC0G-B4.
    row = _status_row(reporter_id="AC0G-B4", station="AC0G-B4", rx_call="AC0G-B4")
    out = chirp_row("station_status", row, fallback_reporter="AC0G-B4", received_at=T0)
    assert out is not None
    assert _col(out, "sender") == _col(out, "reporter_id") == _col(out, "station") == "AC0G-B4"
    with pytest.raises(ValueError):
        chirp_row("station_status", _status_row(reporter_id="AC0G-B4", station="AC0G-B5",
                                                rx_call="AC0G-B4"),
                  fallback_reporter="AC0G-B4", received_at=T0)


def test_station_status_rejects_other_station():
    row = _status_row(reporter_id="AC0G/B4", station="AC0G/ND")
    with pytest.raises(ValueError, match="is not the reporter_id"):
        chirp_row("station_status", row, fallback_reporter="AC0G=B4", received_at=T0)


def test_station_status_rejects_other_rx_call():
    row = _status_row(rx_call="W2NAF")
    with pytest.raises(ValueError, match="is not the reporter_id"):
        chirp_row("station_status", row, fallback_reporter="AC0G=B4", received_at=T0)


def test_station_status_rejects_foreign_site():
    row = _status_row(reporter_id="W2NAF", station="W2NAF")
    with pytest.raises(ValueError, match="does not match the upload site"):
        chirp_row("station_status", row, fallback_reporter="AC0G=B4", received_at=T0)


def test_station_status_sender_ignores_the_rows_claim():
    row = _status_row(sender="W2NAF")
    out = chirp_row("station_status", row, fallback_reporter="AC0G=B4", received_at=T0)
    assert _col(out, "sender") == "AC0G=B4"


def test_station_status_ddl():
    spec = ddl._SPEC["station_status"]
    assert spec["order"] == "reporter_id, time"
    assert spec["ttl"] == "time + INTERVAL 90 DAY"
    assert spec["part"] == "toYYYYMM(time)"
    types = dict(spec["cols"])
    assert {"verdict", "blocks_json", "services_json", "uploads_json", "sender"} <= set(types)
    assert types["uptime_s"] == "UInt32" and types["interval_sec"] == "UInt16"
    assert types["role"] == types["verdict"] == ddl.LC
    assert "sigmondb.station_status" in ddl.TABLES["station_status"]
