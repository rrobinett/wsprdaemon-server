"""sigmondb view-from-here: the hourly job (sigmondb/reach_job.py), its tables and CLI."""
import os
import sys

import pytest

pytest.importorskip("numpy")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sigmondb import cli, export, publish, reach, reach_evidence as ev, reach_job as rj  # noqa: E402

DAY = 1_796_083_200          # 2026-12-01 00:00Z
H = 3600
NOW = DAY + 5 * H + 40 * 60
STN = reach.Station("T1", "EN34aa", 44.5, -93.0, "T1", "", ())
STN2 = reach.Station("T2", "FN31aa", 41.5, -73.0, "", "T2", ())


def _cols(table):
    return [c for c, _ in publish.SCHEMAS[table]]


def test_schemas_and_partitions():
    e = publish.SCHEMAS["reach_evidence_hourly"]
    assert [c for c, _ in e] == ["hour_utc"] + list(ev.EVIDENCE_COLUMNS) + ["built_at_utc"]
    t = dict(e)
    assert t["band"] == "UInt8" and t["bearing_bin"] == "UInt8" and t["heard"] == "UInt32"
    assert t["snr_best"] == "Nullable(Int16)" and t["snr_med"] == "Nullable(Float32)"
    m = publish.SCHEMAS["reach_model_hourly"]
    from sigmondb import reach_model
    assert [c for c, _ in m][0] == "hour_utc" and [c for c, _ in m][-1] == "built_at_utc"
    assert set(c for c, _ in m) == {"hour_utc", "built_at_utc"} | set(reach_model.MODEL_COLUMNS)
    assert dict(m)["open"] == "Nullable(UInt8)" and dict(m)["luf_mhz"] == "Nullable(Float32)"
    for tb in ("reach_evidence_hourly", "reach_model_hourly"):
        assert publish.HISTORY_PARTITION_BY[tb] == "toDate(hour_utc)"
        assert tb not in publish.ALL_TABLES
    assert publish.HISTORY_ORDER["reach_evidence_hourly"] == (
        "station, hour_utc, source, band, bearing_bin, dist_bin")
    assert publish.HISTORY_ORDER["reach_model_hourly"] == (
        "station, hour_utc, model, kind, band, bearing_bin, dist_bin")
    assert [c for c, _ in rj.STATIONS_SCHEMA] == [
        "station", "name", "grid6", "lat", "lon", "sources", "built_at_utc"]


def test_export_holds_the_two_hourly_tables():
    assert {"reach_evidence_hourly", "reach_model_hourly"} <= set(export.JOB_TABLES)


def test_station_rows_name_the_sources():
    rows = rj.station_rows([STN, STN2], NOW)
    assert rows[0]["sources"] == ["wspr"] and rows[1]["sources"] == ["psk"]
    assert rows[0]["name"] == "T1"


class FakeCh:
    log = []
    model_hours = ()

    def __init__(self, base, user, password, timeout=0, urlopen=None):
        self.base = base

    def scrub(self, t):
        return t

    def run(self, sql, data=None):
        FakeCh.log.append(sql)
        if sql.startswith("EXISTS"):
            return "1\n"
        if "reach:model" in sql:
            return "".join("%d\t%s\t%s\t8.0\t300\n" % (h, la, lo) for h in FakeCh.model_hours
                           for la in (42.5, 47.5) for lo in (-92.5, -72.5, -97.5))
        return ""


@pytest.fixture
def fake(monkeypatch):
    FakeCh.log = []
    FakeCh.model_hours = ()
    monkeypatch.setattr(publish, "ChHttp", FakeCh)
    monkeypatch.setattr(publish, "replace_days", lambda ch, t, rows, days, **k: (
        FakeCh.log.append("replace_days %s %d" % (t, len(rows))) or len(rows)))
    monkeypatch.setattr(publish, "replace_table", lambda ch, t, rows, **k: (
        FakeCh.log.append("replace_table %s %d" % (t, len(rows))) or len(rows)))
    monkeypatch.setattr(ev, "read_gs_positions", lambda src: {})
    far = reach.Station("x", "EN34aa", 0, 0, "", "", ())  # noqa: F841
    P = ev.Path
    monkeypatch.setattr(ev, "wspr_paths", lambda src, h, roster, out=print: [
        P("T1", "wspr", 14.097, 52.0, -10.0, True, -12.0)])
    monkeypatch.setattr(ev, "psk_paths", lambda src, h, roster, out=print: [])
    monkeypatch.setattr(ev, "hfdl_paths", lambda src, h, roster, out=print, gs_pos=None: [])
    return FakeCh


def test_dry_run_writes_nothing_and_prints_one_line_per_station_hour(fake):
    lines = []
    fails = rj.run(object(), ["h1"], "u", "p", now=NOW, dry_run=True, out=lines.append,
                   roster=[STN, STN2])
    assert fails == []
    assert not [x for x in fake.log if x.startswith("replace")]
    per = [ln for ln in lines if "evidence rows" in ln]
    assert len(per) == 6 * 2          # the last 6 completed hours (23-04), two stations
    assert "T1: 1 evidence rows (1 heard, 0 missed)" in per[0]


def test_hour_without_iri_writes_evidence_and_says_so(fake):
    fake.model_hours = (DAY + 3 * H,)
    lines = []
    fails = rj.run(object(), ["h1"], "u", "p", now=NOW, out=lines.append, roster=[STN])
    assert fails == []
    assert "no IRI for 2026-12-01T00:00Z" in lines
    assert "no IRI for 2026-12-01T03:00Z" not in lines
    assert "replace_days reach_evidence_hourly 5" in fake.log      # today's 00-04
    assert "replace_days reach_evidence_hourly 1" in fake.log      # yesterday's 23
    mod = [x for x in fake.log if x.startswith("replace_days reach_model_hourly")]
    assert mod == ["replace_days reach_model_hourly 0",
                   "replace_days reach_model_hourly %d" % (2 * 36 * 32)]
    assert "replace_table reach_stations 1" in fake.log


def test_cli_verb_registered_and_needs_credentials(monkeypatch, capsys):
    for k in ("CH_PUB_USER", "CH_PUB_PASSWORD", "CH_PUB_HOSTS"):
        monkeypatch.delenv(k, raising=False)
    assert cli.main(["view-from-here", "--dry-run"]) == 2
    assert "CH_PUB_USER" in capsys.readouterr().err
