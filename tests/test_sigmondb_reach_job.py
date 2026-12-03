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
    fail_model = ()          # hosts whose model read raises

    def __init__(self, base, user, password, timeout=0, urlopen=None):
        self.base = base

    def scrub(self, t):
        return t

    def run(self, sql, data=None):
        FakeCh.log.append(sql)
        if sql.startswith("EXISTS"):
            return "1\n"
        if "reach:model" in sql:
            if self.base in FakeCh.fail_model:
                raise RuntimeError("boom")
            return "".join("%d\t%s\t%s\t8.0\t300\n" % (h, la, lo) for h in FakeCh.model_hours
                           for la in (42.5, 47.5) for lo in (-92.5, -72.5, -97.5))
        return ""


@pytest.fixture
def fake(monkeypatch):
    FakeCh.log = []
    FakeCh.model_hours = ()
    FakeCh.fail_model = ()
    monkeypatch.setattr(publish, "ChHttp", FakeCh)
    FakeCh.rebuilt = []

    def replace_days(ch, t, rows, days, **k):
        FakeCh.rebuilt.append((t, list(days), k.get("rebuilt")))
        FakeCh.log.append("replace_days %s %d" % (t, len(rows)))
        return len(rows)
    monkeypatch.setattr(publish, "replace_days", replace_days)
    monkeypatch.setattr(publish, "replace_table", lambda ch, t, rows, **k: (
        FakeCh.log.append("replace_table %s %d" % (t, len(rows))) or len(rows)))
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


def test_failed_iri_read_leaves_stored_model_rows_and_is_not_no_iri(fake):
    fake.fail_model = ("h1",)
    lines = []
    fails = rj.run(object(), ["h1"], "u", "p", now=NOW, out=lines.append, roster=[STN])
    assert not [x for x in fake.log if x.startswith("replace_days reach_model_hourly")]
    assert [x for x in fake.log if x.startswith("replace_days reach_evidence_hourly")]
    assert not [ln for ln in lines if ln.startswith("no IRI")]
    assert any("iono_model_hourly: read FAILED" in ln for ln in lines)
    assert not any("reach_model_hourly" in x and "SELECT" in x and "FROM" in x
                   for x in fake.log if "stored" in x)
    assert [f[:2] for f in fails] == [("source", "iono_model_hourly")]


def test_second_host_answers_when_the_first_fails_and_the_run_is_clean(fake):
    fake.fail_model = ("h1",)
    fake.model_hours = tuple(DAY + k * H for k in range(-1, 5))
    lines = []
    fails = rj.run(object(), ["h1", "h2"], "u", "p", now=NOW, out=lines.append, roster=[STN])
    assert fails == []
    assert any("h1 iono_model_hourly: read FAILED" in ln for ln in lines)
    assert not [ln for ln in lines if ln.startswith("no IRI")]
    # both hosts get the day's model rows: yesterday's 23:00, today's 00-04 (5 h)
    assert fake.log.count("replace_days reach_model_hourly 2304") == 2
    assert fake.log.count("replace_days reach_model_hourly %d" % (5 * 2304)) == 2


def test_skip_line_prints_once_per_station_and_source_per_run(fake, monkeypatch):
    monkeypatch.setattr(ev, "psk_paths", lambda src, h, roster, out=print: (
        ev._on_source(roster, "psk_rx", "psk", out) and []))
    lines = []
    rj.run(object(), ["h1"], "u", "p", now=NOW, out=lines.append, roster=[STN])
    assert len([ln for ln in lines if "T1 has no psk_rx" in ln]) == 1


def test_hfdl_positions_come_from_a_host_that_answers(fake, monkeypatch):
    orig = FakeCh.run

    def run(self, sql, data=None):
        if "reach:gs_positions" in sql and self.base == "h1":
            raise RuntimeError("down")
        return orig(self, sql, data)
    monkeypatch.setattr(FakeCh, "run", run)
    assert rj.run(object(), ["h1", "h2"], "u", "p", now=NOW, out=lambda s: None,
                  roster=[STN]) == []
    lines = []
    fake.log.clear()
    monkeypatch.setattr(FakeCh, "run", lambda self, sql, data=None: (_ for _ in ()).throw(
        RuntimeError("down")) if "reach:gs_positions" in sql else orig(self, sql, data))
    fails = rj.run(object(), ["h1"], "u", "p", now=NOW, out=lines.append, roster=[STN])
    assert [f[:2] for f in fails] == [("source", "gs_positions")]
    assert not [x for x in fake.log if x.startswith("replace")]


def test_kept_hours_stay_in_clickhouse_and_are_never_read_back(fake):
    fake.model_hours = tuple(DAY + k * H for k in range(-1, 5))
    assert rj.run(object(), ["h1"], "u", "p", now=NOW, out=lambda s: None, roster=[STN]) == []
    # each table, each day: only the rebuilt hours go over the wire; replace_days copies the rest
    assert sorted(fake.rebuilt) == sorted(
        (t, [d], hs) for t in (rj.EVIDENCE_TABLE, rj.MODEL_TABLE)
        for d, hs in ((DAY - 86400, [DAY - H]), (DAY, [DAY + k * H for k in range(5)])))
    assert not [x for x in fake.log if "stored" in x or "JSONEachRow" in x]


def test_a_failed_source_read_leaves_its_day_unwritten_and_the_other_day_writes(fake,
                                                                                monkeypatch):
    def wspr(src, h, roster, out=print):
        if h < DAY:
            raise RuntimeError("source down")
        return [ev.Path("T1", "wspr", 14.097, 52.0, -10.0, True, -12.0)]
    monkeypatch.setattr(ev, "wspr_paths", wspr)
    fake.model_hours = tuple(DAY + k * H for k in range(-1, 5))
    class Src:
        def scrub(self, t):
            return t
    lines = []
    fails = rj.run(Src(), ["h1"], "u", "p", now=NOW, out=lines.append, roster=[STN])
    assert [f[:2] for f in fails] == [("source", "2026-11-30")]
    assert any(ln.startswith("2026-11-30: source read FAILED, day not written") for ln in lines)
    assert {d[0] for _, d, _ in fake.rebuilt} == {DAY}
    assert "replace_days reach_evidence_hourly 5" in fake.log
    assert fake.log.count("replace_days reach_model_hourly %d" % (5 * 2304)) == 1


class CacheSrc:
    """A source that serves reach_prediction_monthly rows (TSV) and records its queries."""

    def __init__(self, rows=(), fail=False):
        self.rows = rows
        self.fail = fail
        self.sql = []

    def scrub(self, t):
        return t

    def run(self, sql):
        self.sql.append(sql)
        if self.fail:
            raise RuntimeError("cache down")
        return "".join("\t".join(str(x) for x in r) + "\n" for r in self.rows)


def test_cached_rows_take_the_hours_utc_hour():
    src = CacheSrc([("T1", "voacap", "wspr", 14, 3, 7, 21.5, 0.8, "\\N"),
                    ("T1", "p533", "hfdl", 108, 4, 9, "\\N", "\\N", "\\N")])
    hour = DAY + 3 * H
    rows = rj.cached_model_rows(src, [STN], hour)
    q = src.sql[0]
    assert "reach_prediction_monthly FINAL" in q and "'2026-12-01'" in q
    assert "utc_hour = 3" in q and "'T1'" in q
    from sigmondb import reach_model
    assert set(rows[0]) == set(reach_model.MODEL_COLUMNS)
    assert rows[0] == {"station": "T1", "model": "voacap", "kind": "wspr", "band": 14,
                       "bearing_bin": 3, "dist_bin": 7, "muf_mhz": 21.5, "open": 1,
                       "reliability": 0.8, "luf_mhz": None}
    assert rows[1]["kind"] == "hfdl" and rows[1]["model"] == "p533"


def test_open_follows_the_threshold():
    src = CacheSrc([("T1", "voacap", "wspr", 14, 0, 0, 10.0, 0.5, "\\N"),
                    ("T1", "voacap", "wspr", 14, 0, 1, 10.0, 0.49, "\\N"),
                    ("T1", "voacap", "wspr", 14, 0, 2, "\\N", "\\N", "\\N")])
    rows = rj.cached_model_rows(src, [STN], DAY)
    assert [r["open"] for r in rows] == [1, 0, None]
    assert rows[2]["reliability"] is None


def test_no_cache_means_no_rows(fake):
    src = CacheSrc([])
    assert rj.cached_model_rows(src, [STN], DAY) == []
    fake.model_hours = (DAY + 3 * H,)
    lines = []
    assert rj.run(src, ["h1"], "u", "p", now=NOW, out=lines.append, roster=[STN]) == []
    assert "replace_days reach_model_hourly %d" % (2 * 36 * 32) in fake.log   # IRI still writes


def test_cached_rows_join_the_hours_model_rows_and_a_failed_read_is_logged_once(fake):
    fake.model_hours = (DAY + 3 * H,)
    row = ("T1", "voacap", "wspr", 14, 3, 7, 21.5, 0.8, "\\N")
    lines = []
    rj.run(CacheSrc([row]), ["h1"], "u", "p", now=NOW, out=lines.append, roster=[STN])
    # 6 hours (23-04) each get the one cached row; hour 03 also has IRI's rows
    assert "replace_days reach_model_hourly %d" % (2 * 36 * 32 + 5) in fake.log
    fake.log.clear()
    lines = []
    rj.run(CacheSrc(fail=True), ["h1"], "u", "p", now=NOW, out=lines.append, roster=[STN])
    assert len([ln for ln in lines if "reach_prediction_monthly" in ln]) == 1
    assert "replace_days reach_model_hourly %d" % (2 * 36 * 32) in fake.log
