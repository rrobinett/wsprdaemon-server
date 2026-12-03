"""sigmondb view-from-here-predict: the monthly VOACAP / P.533 cache (sigmondb/reach_predict_job.py),
its private table and CLI.  A fake ClickHouse and a fake runner; no program, network or wd30."""
import datetime
import json
import os
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sigmondb import cli, ddl, reach, reach_predict as rp, reach_predict_job as pj  # noqa: E402

STN = reach.Station("T1", "EN34aa", 44.5, -93.0, "T1", "", ())
STN2 = reach.Station("T2", "FN31aa", 41.5, -73.0, "", "T2", ())
TWIN = reach.Station("T1B", "EN34aa", 44.5, -93.0, "", "", ())    # T1's grid square
MONTH = "2026-12"
N_BINS = reach.N_BEARINGS * (len(reach.DIST_EDGES_KM) - 1)
KIND_BANDS = sum(len(k.bands) for k in rp.KINDS.values())
PER_SET = 24 * KIND_BANDS * N_BINS
SSN_DOC = json.dumps([{"time-tag": "2026-12", "predicted_ssn": 81.4},
                      {"time-tag": "2027-01", "predicted_ssn": 79.6}])
PRED = rp.PathPred(15.0, 20.0, 8.0, 10.0, None)


def fetch(url):
    assert url == rp.SSN_URL
    return SSN_DOC


class FakeCh:
    """clickhouse-connect's query / insert / command, a ReplacingMergeTree by key in memory.
    Keys of every row are kept; whole rows only where keep(row) is true (memory)."""

    class _Res:
        def __init__(self, rows):
            self.result_rows = rows

    def __init__(self, keep=lambda r: False, table=True, fail_insert=lambda r: False,
                 clock=None):
        self.keep = keep
        self.table = table
        self.fail_insert = fail_insert
        self.clock = clock
        self.insert_times = []
        self.keys = {}          # (month, station, model) -> set of key tuples
        self.rows = {}          # full key -> row dict, where kept
        self.inserts = 0
        self.log = []

    def command(self, sql):
        self.log.append(sql)
        if sql.startswith("EXISTS TABLE"):
            assert sql == "EXISTS TABLE sigmondb.reach_prediction_monthly"
            return 1 if self.table else 0

    def insert(self, table, data, column_names=None):
        assert table == "sigmondb.reach_prediction_monthly"
        assert list(column_names) == list(ddl.COLUMNS["reach_prediction_monthly"])
        self.inserts += 1
        if self.clock is not None:
            self.insert_times.append(self.clock())
        if data and self.fail_insert(dict(zip(column_names, data[0]))):
            raise RuntimeError("Code: 241. Memory limit exceeded")
        for t in data:
            r = dict(zip(column_names, t))
            k = (r["kind"], r["utc_hour"], r["band"], r["bearing_bin"], r["dist_bin"])
            self.keys.setdefault((r["month"], r["station"], r["model"]), set()).add(k)
            if self.keep(r):
                self.rows[(r["month"], r["station"], r["model"]) + k] = r

    def query(self, sql, parameters=None, **kw):
        self.log.append(sql)
        assert "reach:predict_count" in sql and self.table
        month = parameters["month"]
        return self._Res([(st, m, len(ks)) for (mo, st, m), ks in self.keys.items()
                          if mo == month])


def fake_runner(calls=None, pred=PRED, fail=lambda task: False):
    def run(task, slot):
        if calls is not None:
            calls.append(task)
        if fail(task):
            raise pj.RunFailed("boom")
        if task.model == "voacap":
            return {(b, d, band): pred for b in range(reach.N_BEARINGS)
                    for d in range(len(reach.DIST_EDGES_KM) - 1) for band in task.bands}
        return {band: pred for band in task.bands}
    return run


def test_table_is_private_and_replacing():
    sql = ddl.TABLES["reach_prediction_monthly"]
    assert sql.startswith("CREATE TABLE IF NOT EXISTS sigmondb.reach_prediction_monthly")
    assert "ReplacingMergeTree(built_at_utc)" in sql
    assert ("ORDER BY (month, station, model, kind, utc_hour, band, bearing_bin, dist_bin)"
            in " ".join(sql.split()))
    assert list(ddl.COLUMNS["reach_prediction_monthly"]) == [
        "month", "station", "model", "kind", "utc_hour", "band", "bearing_bin", "dist_bin",
        "muf_mhz", "reliability", "luf_mhz", "ssn", "params", "built_at_utc"]
    t = ddl.COLUMN_TYPES["reach_prediction_monthly"]
    assert t["luf_mhz"] == t["muf_mhz"] == t["reliability"] == "Nullable(Float32)"
    assert t["month"] == "Date" and t["utc_hour"] == "UInt8" and t["ssn"] == "UInt16"
    assert "reach_prediction_monthly" not in ddl.TABLE_ORDER


def test_missing_lists_only_unbuilt_station_models():
    ch = FakeCh()
    month = datetime.date(2026, 12, 1)
    full = {(k, h, 1, 0, d) for k in range(PER_SET // N_BINS) for h in [0] for d in range(N_BINS)}
    assert len(full) == PER_SET
    ch.keys[(month, "T1", "voacap")] = full
    ch.keys[(month, "T1", "p533")] = set(list(full)[:-1])     # one row short: still missing
    ch.keys[(datetime.date(2026, 11, 1), "T2", "voacap")] = full     # another month
    assert pj.missing(ch, [STN, STN2], MONTH) == [
        ("T1", "p533"), ("T2", "voacap"), ("T2", "p533")]


def test_fill_writes_24_hours_by_kinds_by_bins():
    ch = FakeCh(keep=lambda r: r["bearing_bin"] == 5 and r["dist_bin"] == 9)
    calls = []
    n = pj.fill(ch, [STN], MONTH, runner=fake_runner(calls), workers=2, fetch=fetch,
                clock=lambda: 0.0, now=1_796_083_200)
    assert n == 2 * PER_SET
    m = datetime.date(2026, 12, 1)
    assert len(ch.keys[(m, "T1", "voacap")]) == len(ch.keys[(m, "T1", "p533")]) == PER_SET
    assert pj.missing(ch, [STN], MONTH) == []
    # one VOACAP run per station-hour and band group; one ITURHFProp run per path and hour
    v = [c for c in calls if c.model == "voacap"]
    p = [c for c in calls if c.model == "p533"]
    assert len(v) == 24 * 2 and {c.bands for c in v} == set(rp.VOACAP_BAND_GROUPS)
    assert len(p) == 24 * N_BINS and {c.bands for c in p} == {rp.MODEL_BANDS}
    assert {c.year for c in calls} == {2026} and {c.month for c in calls} == {12}
    assert {c.ssn for c in calls} == {81} and {c.utc_hour for c in calls} == set(range(24))
    # each kind's own bands, its reliability by its model's law, params recorded
    r = ch.rows[(m, "T1", "voacap", "wspr", 3, 14, 5, 9)]
    off = rp.offset_db(0.005, 6.0)
    assert r["reliability"] == pytest.approx(rp.reliability(20.0, 8.0, 10.0, off))
    assert r["muf_mhz"] == 15.0 and r["luf_mhz"] is None and r["ssn"] == 81
    p = json.loads(r["params"])
    assert p == {"power_kw": 0.005, "req_snr_dbhz": 6.0, "antenna": "isotropic",
                 "program": "voacapl v0.7.7 c12a98b", "ref_power_kw": rp.REF_POWER_KW,
                 "ref_req_snr_dbhz": rp.REF_REQ_SNR_DBHZ}
    r = ch.rows[(m, "T1", "p533", "hfdl", 3, 108, 5, 9)]
    assert r["reliability"] == pytest.approx(
        rp.reliability_p533(20.0, 8.0, 10.0, rp.offset_db(3.0, 44.0)))
    assert json.loads(r["params"])["program"] == "ITURHFProp v14.3 8201759"
    assert not any(k[3] == "hfdl" and k[5] < 100 for k in ch.rows)
    assert not any(k[3] != "hfdl" and k[5] > 100 for k in ch.rows)
    assert r["built_at_utc"] == datetime.datetime(2026, 12, 1, tzinfo=datetime.timezone.utc)


def test_fill_runs_a_grid_square_once_for_its_stations():
    ch = FakeCh()
    calls = []
    n = pj.fill(ch, [STN, TWIN], MONTH, models=("voacap",), runner=fake_runner(calls),
                workers=1, fetch=fetch, clock=lambda: 0.0)
    assert n == 2 * PER_SET and len(calls) == 48
    assert pj.missing(ch, [STN, TWIN], MONTH, models=("voacap",)) == []


def test_fill_twice_replaces():
    ch = FakeCh()
    for _ in range(2):
        pj.fill(ch, [STN], MONTH, models=("voacap",), runner=fake_runner(), workers=1,
                fetch=fetch, clock=lambda: 0.0)
    assert len(ch.keys[(datetime.date(2026, 12, 1), "T1", "voacap")]) == PER_SET


def test_fill_refuses_a_month_without_ssn():
    lines = []
    for f in (lambda url: json.dumps([{"time-tag": "2026-11", "predicted_ssn": 80}]),
              lambda url: (_ for _ in ()).throw(LookupError("none")),
              lambda url: (_ for _ in ()).throw(OSError("network down"))):
        ch = FakeCh()
        calls = []
        n = pj.fill(ch, [STN], MONTH, runner=fake_runner(calls), fetch=f, out=lines.append,
                    clock=lambda: 0.0)
        assert n == 0 and ch.inserts == 0 and calls == []
    assert len(lines) == 3 and all("2026-12" in ln and "nothing written" in ln for ln in lines)


def test_fill_null_bin_stays_null():
    keep = lambda r: (r["bearing_bin"], r["dist_bin"]) in ((0, 0), (7, 20))   # noqa: E731
    ch = FakeCh(keep=keep)

    def p533(task, slot):       # one path's process dies; another bin returns nothing
        if task.far[:2] == (7, 20):
            raise pj.RunFailed("died")
        return {band: PRED for band in task.bands}
    base = fake_runner()

    def voacap(task, slot):     # a circuit without a page: absent from the parse
        out = base(task, slot)
        for band in task.bands:
            out.pop((0, 0, band))
        return out

    n = pj.fill(ch, [STN], MONTH, runner=lambda t, s: (voacap if t.model == "voacap"
                                                        else p533)(t, s),
                workers=3, fetch=fetch, clock=lambda: 0.0)
    assert n == 2 * PER_SET
    m = datetime.date(2026, 12, 1)
    for k, r in ch.rows.items():
        null = (k[2] == "voacap" and k[6:] == (0, 0)) or (k[2] == "p533" and k[6:] == (7, 20))
        if null:
            assert r["muf_mhz"] is None and r["reliability"] is None and r["luf_mhz"] is None
        else:
            assert r["reliability"] is not None
    assert (m, "T1", "voacap", "psk", 0, 7, 0, 0) in ch.rows
    assert (m, "T1", "p533", "wspr", 23, 28, 7, 20) in ch.rows


def test_fill_skips_a_model_whose_program_crashes_for_an_hour():
    ch = FakeCh()
    lines = []
    n = pj.fill(ch, [STN], MONTH, runner=fake_runner(fail=lambda t: t.model == "voacap"
                                                     and t.utc_hour == 7),
                workers=2, fetch=fetch, out=lines.append, clock=lambda: 0.0)
    assert n == PER_SET
    assert pj.missing(ch, [STN], MONTH) == [("T1", "voacap")]
    assert any("voacap" in ln and "nothing written" in ln for ln in lines)


def test_p533_set_fails_when_an_hour_loses_over_10_percent():
    lines = []
    # 4 rings x 36 bearings = 144 of 1,152 paths (12.5 %), spread out: never 20 in a row
    bad = lambda t: t.utc_hour == 7 and t.far[1] in (1, 10, 20, 30)   # noqa: E731
    ch = FakeCh()
    n = pj.fill(ch, [STN], MONTH, models=("p533",), runner=fake_runner(fail=bad), workers=2,
                fetch=fetch, out=lines.append, clock=lambda: 0.0)
    assert n == 0 and ch.inserts == 0
    assert any("p533" in ln and "program failed" in ln and "nothing written" in ln
               for ln in lines)
    # 3 rings (108 paths, 9.4 %): the set stands with those bins null
    ok = lambda t: t.utc_hour == 7 and t.far[1] in (1, 10, 20)    # noqa: E731
    ch = FakeCh(keep=lambda r: r["utc_hour"] == 7 and r["bearing_bin"] == 0)
    n = pj.fill(ch, [STN], MONTH, models=("p533",), runner=fake_runner(fail=ok), workers=2,
                fetch=fetch, out=lines.append, clock=lambda: 0.0)
    assert n == PER_SET
    nulls = {k[7] for k, r in ch.rows.items() if r["reliability"] is None}
    assert nulls == {1, 10, 20}


def test_p533_set_fails_fast_after_20_failures_in_a_row():
    lines, calls = [], []
    ch = FakeCh()
    n = pj.fill(ch, [STN], MONTH, models=("p533",),
                runner=fake_runner(calls, fail=lambda t: True), workers=1, fetch=fetch,
                out=lines.append, clock=lambda: 0.0)
    assert n == 0 and ch.inserts == 0 and len(calls) == 20
    assert any("20 failures in a row" in ln for ln in lines)


def test_runs_wait_outside_20_to_45():
    t = [7 * 3600 + 19 * 60 + 50.0]       # 07:19:50

    def clock():
        return t[0]

    def sleep(s):
        t[0] += s
    starts = []

    def runner(task, slot):
        starts.append(t[0])
        t[0] += 30.0                       # each run takes 30 s
        return fake_runner()(task, slot)
    pj.fill(FakeCh(), [STN], MONTH, models=("voacap",), runner=runner, workers=1,
            fetch=fetch, clock=clock, sleep=sleep)
    assert len(starts) == 48
    assert all(not (20 <= (s % 3600) // 60 < 45) for s in starts)
    assert starts[0] == 7 * 3600 + 19 * 60 + 50.0       # started before :20
    assert starts[1] == 7 * 3600 + 45 * 60              # waited for :45
    assert pj.in_quiet_window(7 * 3600 + 20 * 60) and not pj.in_quiet_window(7 * 3600 + 45 * 60)


def test_set_is_written_outside_20_to_45():
    t = [7 * 3600 + 19 * 60 + 50.0]

    def clock():
        return t[0]

    def sleep(s):
        t[0] += s

    def runner(task, slot):
        if task.utc_hour == 23 and task.bands == rp.VOACAP_BAND_GROUPS[1]:
            t[0] += 30.0                   # the last run ends at 07:20:20
        return fake_runner()(task, slot)
    ch = FakeCh(clock=clock)
    pj.fill(ch, [STN], MONTH, models=("voacap",), runner=runner, workers=1, fetch=fetch,
            clock=clock, sleep=sleep)
    assert len(ch.insert_times) == 24
    assert min(ch.insert_times) == 7 * 3600 + 45 * 60


def test_insert_error_leaves_the_set_missing_and_goes_on():
    lines = []
    ch = FakeCh(fail_insert=lambda r: r["station"] == "T1")
    n = pj.fill(ch, [STN, STN2], MONTH, models=("voacap",), runner=fake_runner(), workers=1,
                fetch=fetch, out=lines.append, clock=lambda: 0.0)
    assert n == PER_SET
    assert pj.missing(ch, [STN, STN2], MONTH, models=("voacap",)) == [("T1", "voacap")]
    assert sum("T1 voacap: write FAILED" in ln for ln in lines) == 1


def test_months_to_fill():
    d = datetime.datetime(2026, 12, 24, 3, tzinfo=datetime.timezone.utc).timestamp()
    assert pj.months_to_fill(d) == ["2026-12"]
    d = datetime.datetime(2026, 12, 25, 3, tzinfo=datetime.timezone.utc).timestamp()
    assert pj.months_to_fill(d) == ["2026-12", "2027-01"]


def test_run_fills_only_missing_and_dry_run_writes_nothing():
    ch = FakeCh()
    lines = []
    now = datetime.datetime(2026, 12, 3, 2, 10, tzinfo=datetime.timezone.utc).timestamp()
    fails = pj.run(ch, now=now, roster=[STN, STN2], station="T2", dry_run=True,
                   out=lines.append, runner=fake_runner(), fetch=fetch, clock=lambda: 0.0)
    assert fails == [] and ch.inserts == 0
    assert any("T2 voacap" in ln for ln in lines) and not any("T1" in ln for ln in lines)
    calls = []
    fails = pj.run(ch, now=now, roster=[STN, STN2], station="T2", models=("voacap",),
                   out=lines.append, runner=fake_runner(calls), fetch=fetch,
                   clock=lambda: 0.0, workers=1)
    assert fails == [] and len(calls) == 48
    assert pj.missing(ch, [STN2], MONTH, models=("voacap",)) == []
    calls.clear()
    pj.run(ch, now=now, roster=[STN, STN2], station="T2", models=("voacap",),
           out=lines.append, runner=fake_runner(calls), fetch=fetch, clock=lambda: 0.0)
    assert calls == []                     # nothing missing, nothing run
    with pytest.raises(ValueError):
        pj.run(ch, now=now, roster=[STN], station="NOPE", out=lines.append)


def test_dry_run_without_the_table_lists_everything():
    ch = FakeCh(table=False)
    lines = []
    now = datetime.datetime(2026, 12, 26, tzinfo=datetime.timezone.utc).timestamp()
    assert pj.run(ch, now=now, roster=[STN], dry_run=True, out=lines.append) == []
    assert sorted(ln for ln in lines if "missing" in ln) == [
        "2026-12 T1 p533: missing", "2026-12 T1 voacap: missing",
        "2027-01 T1 p533: missing", "2027-01 T1 voacap: missing"]
    assert ch.inserts == 0 and not [q for q in ch.log if "CREATE" in q]


def test_run_resolves_the_ssn_once_per_month_and_skips_a_refused_month():
    urls, lines, calls = [], [], []

    def f(url):
        urls.append(url)
        return json.dumps([{"time-tag": "2026-12", "predicted_ssn": 81}])
    now = datetime.datetime(2026, 12, 26, tzinfo=datetime.timezone.utc).timestamp()
    ch = FakeCh()
    fails = pj.run(ch, now=now, roster=[STN, STN2], models=("voacap",), out=lines.append,
                   runner=fake_runner(calls), fetch=f, clock=lambda: 0.0, workers=1)
    assert len(urls) == 1
    assert sum("2027-01" in ln and "no sunspot number" in ln for ln in lines) == 1
    assert fails == [("2027-01", "T1", "voacap"), ("2027-01", "T2", "voacap")]
    assert len(calls) == 2 * 48 and {c.month for c in calls} == {12}


def test_cli_verb_is_wired():
    p = cli.build_parser()
    a = p.parse_args(["view-from-here-predict", "--month", "2027-01", "--station", "T1",
                      "--dry-run"])
    assert a.fn is cli.cmd_view_from_here_predict and a.month == "2027-01"
    assert a.station == "T1" and a.dry_run
    with pytest.raises(SystemExit):
        p.parse_args(["view-from-here-predict", "--month", "2027-1x"])


def test_units():
    svc = open(os.path.join(ROOT, "sigmondb-view-from-here-predict.service")).read()
    tmr = open(os.path.join(ROOT, "sigmondb-view-from-here-predict.timer")).read()
    assert "Nice=10" in svc and "CPUWeight=idle" in svc and "TimeoutStartSec=12h" in svc
    assert "-m sigmondb view-from-here-predict" in svc
    assert "OnCalendar=*-*-* 02:10:00 UTC" in tmr


def test_real_runner_paths_from_env():
    r = pj.ProgramRunner(env={"REACH_MODELS_DIR": "/x"})
    assert r.voacapl == "/x/voacapl/inst/bin/voacapl" and r.itshfbc == "/x/itshfbc"
    assert r.iturhfprop == "/x/ITU-R-HF/ITURHFProp/Linux/ITURHFProp"
    assert r.p533_lib == "/x/ITU-R-HF/P533/Linux:/x/ITU-R-HF/P372/Linux"
    assert r.p372_data == "/x/ITU-R-HF/P372/Data/" and r.work == "/x/work/predict"
    assert r.voacap_timeout == 120 and r.p533_timeout == 30
    r = pj.ProgramRunner(env={"REACH_P533_TIMEOUT_S": "5", "REACH_VOACAP_TIMEOUT_S": "9"})
    assert r.p533_timeout == 5 and r.voacap_timeout == 9
    r = pj.ProgramRunner(env={"REACH_VOACAPL": "/v", "REACH_PREDICT_WORK": "/w"})
    assert r.voacapl == "/v" and r.work == "/w"
    assert pj.workers_from_env({}) == 4 and pj.workers_from_env(
        {"REACH_PREDICT_WORKERS": "2"}) == 2


def test_real_runner_argv(tmp_path, monkeypatch):
    """The command lines Task 1 ran on wd30; no program runs."""
    base = tmp_path / "rm"
    (base / "itshfbc" / "run").mkdir(parents=True)
    (base / "itshfbc" / "coeffs").mkdir()
    (base / "itshfbc" / "run" / "gain01.dat").write_text("g")
    seen = []

    def fake_run(cmd, cwd=None, env=None, timeout=None, **kw):
        seen.append((cmd, cwd, env, timeout))
        raise subprocess.TimeoutExpired(cmd, timeout)
    monkeypatch.setattr(pj.subprocess, "run", fake_run)
    monkeypatch.setattr(pj.os, "nice", lambda inc: 0)
    r = pj.ProgramRunner(env={"REACH_MODELS_DIR": str(base)})
    v = pj.Task("voacap", STN, 2026, 12, 0, 81, rp.VOACAP_BAND_GROUPS[0], None)
    p = pj.Task("p533", STN, 2026, 12, 0, 81, rp.MODEL_BANDS, (5, 9, 55.36, -65.13))
    for task in (v, p):
        with pytest.raises(pj.RunFailed):
            r(task, 2)
    work = base / "work" / "predict"
    tree = str(work / "itshfbc-2")
    (vc, vcwd, _, vt), (pc, pcwd, penv, pt) = seen
    assert vc == ["nice", "-n", "10", str(base / "voacapl/inst/bin/voacapl"), "-s", tree,
                  "vfh.dat", "vfh.out"]
    assert vcwd == tree + "/run" and vt == 120
    assert os.path.islink(tree + "/coeffs") and not os.path.islink(tree + "/run")
    assert os.path.isfile(tree + "/run/gain01.dat")
    d = str(work / "p533-2")
    assert pc == ["nice", "-n", "10", str(base / "ITU-R-HF/ITURHFProp/Linux/ITURHFProp"), "-s",
                  d + "/vfh.in", d + "/vfh.out"]
    assert pcwd == d and pt == 30
    assert penv["LD_LIBRARY_PATH"].startswith(
        "%s/ITU-R-HF/P533/Linux:%s/ITU-R-HF/P372/Linux" % (base, base))
    assert os.listdir(d) == [] and os.listdir(tree + "/run") == ["gain01.dat"]
