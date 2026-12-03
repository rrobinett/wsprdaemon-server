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
                 clock=None, on_insert=None):
        self.keep = keep
        self.table = table
        self.fail_insert = fail_insert
        self.clock = clock
        self.on_insert = on_insert
        self.insert_times = []
        self.built = {}         # (month, station, model) -> the latest built_at_utc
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
        if self.on_insert is not None:
            self.on_insert()
        if data and self.fail_insert(dict(zip(column_names, data[0]))):
            raise RuntimeError("Code: 241. Memory limit exceeded")
        for t in data:
            r = dict(zip(column_names, t))
            k = (r["kind"], r["utc_hour"], r["band"], r["bearing_bin"], r["dist_bin"])
            self.keys.setdefault((r["month"], r["station"], r["model"]), set()).add(k)
            s = (r["month"], r["station"], r["model"])
            self.built[s] = max(self.built.get(s, r["built_at_utc"]), r["built_at_utc"])
            if self.keep(r):
                self.rows[(r["month"], r["station"], r["model"]) + k] = r

    def query(self, sql, parameters=None, **kw):
        self.log.append(sql)
        assert self.table
        month = parameters["month"]
        if "reach:predict_count" in sql:
            return self._Res([(st, m, len(ks)) for (mo, st, m), ks in self.keys.items()
                              if mo == month])
        if "reach:predict_sets" in sql:
            assert " FINAL " in sql
            return self._Res([(st, m, len(ks), int(self.built[(mo, st, m)].timestamp()))
                              for (mo, st, m), ks in self.keys.items() if mo == month])
        assert "reach:predict_rows" in sql and " FINAL " in sql
        cols = ("month", "station", "model", "kind", "utc_hour", "band", "bearing_bin",
                "dist_bin", "muf_mhz", "reliability", "luf_mhz", "ssn", "params",
                "built_at_utc")
        out = []
        for k, r in sorted(self.rows.items(), key=lambda kv: kv[0][3:]):
            if (k[:3] == (month, parameters["station"], parameters["model"])
                    and r["utc_hour"] == parameters["utc_hour"]):
                t = dict(r, month=r["month"].isoformat(),
                         built_at_utc=int(r["built_at_utc"].timestamp()))
                out.append(tuple(t[c] for c in cols))
        return self._Res(out)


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


# --- M10: the quiet window before each station's write ----------------------------------------

def test_each_stations_write_waits_outside_20_to_45():
    """Two stations share a grid square, so one set of runs serves both; the first station's
    write runs into :20, and the second waits for :45 rather than writing in the window."""
    t = [7 * 3600 + 19 * 60 + 50.0]

    def clock():
        return t[0]

    def sleep(s):
        t[0] += s

    def slow_insert():
        t[0] += 1.0                        # 24 inserts per station: 24 s
    ch = FakeCh(clock=clock, on_insert=slow_insert)
    pj.fill(ch, [STN, TWIN], MONTH, models=("voacap",), runner=fake_runner(), workers=1,
            fetch=fetch, clock=clock, sleep=sleep)
    assert len(ch.insert_times) == 48
    first, second = ch.insert_times[:24], ch.insert_times[24:]
    assert first[0] == 7 * 3600 + 19 * 60 + 50.0
    assert second[0] == 7 * 3600 + 45 * 60


# --- C1: the public table, published from the private cache ------------------------------------

PUB = "sigmondb_public.reach_prediction_monthly"
STAGE = PUB + "__stage"


class FakePub:
    """sigmondb_public on one public host, as far as publish_month speaks to it: the table as a
    list of row dicts (month 'YYYY-MM-DD', built_at_utc unix), its stage, and the statements."""

    def __init__(self, fail=None):
        self.live = None
        self.stage = None
        self.sql = []
        self.fail = fail             # a substring: the statement that contains it raises

    def scrub(self, t):
        return t

    @staticmethod
    def _pid(r):
        return r["month"][:4] + r["month"][5:7]

    def _sets(self, rows, month):
        have = {}
        for r in rows:
            if r["month"] == month:
                k = (r["station"], r["model"])
                n, b = have.get(k, (0, 0))
                have[k] = (n + 1, max(b, r["built_at_utc"]))
        return "".join("%s\t%s\t%d\t%d\n" % (k + v) for k, v in sorted(have.items()))

    def run(self, sql, data=None):
        import re
        self.sql.append(sql)
        if self.fail and self.fail in sql:
            raise RuntimeError("HTTP 500 boom")
        if sql == "EXISTS TABLE %s" % PUB:
            return "1\n" if self.live is not None else "0\n"
        if sql.startswith("CREATE TABLE IF NOT EXISTS %s " % PUB):
            if self.live is None:
                self.live = []
            return ""
        if sql == "DROP TABLE IF EXISTS %s" % STAGE or sql == "DROP TABLE %s" % STAGE:
            self.stage = None
            return ""
        if sql.startswith("CREATE TABLE %s " % STAGE):
            self.stage = []
            return ""
        m = re.match(r"INSERT INTO %s \(.*\) SELECT .* FROM %s WHERE month = toDate\('([\d-]+)'\)"
                     r" AND NOT \((.*)\)$" % (STAGE, PUB), sql)
        if m:
            out = set(re.findall(r"\(station = '([^']*)' AND model = '([^']*)'\)", m.group(2)))
            self.stage += [dict(r) for r in self.live if r["month"] == m.group(1)
                           and (r["station"], r["model"]) not in out]
            return ""
        if sql == "INSERT INTO %s FORMAT JSONEachRow" % STAGE:
            self.stage += [json.loads(ln) for ln in data.splitlines() if ln.strip()]
            return ""
        m = re.search(r"reach:publish_sets \*/ SELECT station, model, count\(\), "
                      r"toUInt32\(max\(built_at_utc\)\) FROM (\S+) WHERE month = "
                      r"toDate\('([\d-]+)'\) GROUP BY station, model FORMAT TSV$", sql)
        if m:
            rows = self.live if m.group(1) == PUB else self.stage
            return self._sets(rows or [], m.group(2))
        m = re.match(r"ALTER TABLE %s REPLACE PARTITION ID '(\d{6})' FROM %s$" % (PUB, STAGE),
                     sql)
        if m:
            pid = m.group(1)
            self.live = ([r for r in self.live if self._pid(r) != pid]
                         + [r for r in self.stage if self._pid(r) == pid])
            return ""
        m = re.match(r"SELECT DISTINCT _partition_id FROM %s WHERE month < toDate\('([\d-]+)'\)"
                     r" FORMAT TSV$" % PUB, sql)
        if m:
            return "".join("%s\n" % p for p in sorted({self._pid(r) for r in self.live
                                                      if r["month"] < m.group(1)}))
        m = re.match(r"ALTER TABLE %s DROP PARTITION ID '(\d{6})'$" % PUB, sql)
        if m:
            self.live = [r for r in self.live if self._pid(r) != m.group(1)]
            return ""
        raise AssertionError("unexpected statement: " + sql[:300])


SMALL = 4      # rows per set in the publish tests: 2 hours x 2 bins


@pytest.fixture
def small(monkeypatch):
    monkeypatch.setattr(pj, "N_HOURS", 2)
    monkeypatch.setattr(pj, "ROWS_PER_SET", SMALL)


def seed(ch, station, model, built, rels=(0.5, 0.49, None, 0.9), month=datetime.date(2026, 12, 1),
         drop=()):
    """One small set into the private fake: hours 0-1 x bins (0, 0), (0, 1)."""
    cols = list(ddl.COLUMNS["reach_prediction_monthly"])
    at = datetime.datetime.fromtimestamp(built, tz=datetime.timezone.utc)
    rows, i = [], 0
    for h in range(2):
        for d in range(2):
            rel = rels[i]
            i += 1
            if (h, d) in drop:
                continue
            rows.append((month, station, model, "wspr", h, 14, 0, d,
                         None if rel is None else 15.0, rel, None, 81, '{"power_kw": 0.005}',
                         at))
    ch.insert("sigmondb.reach_prediction_monthly", rows, column_names=cols)


NOW = datetime.datetime(2026, 12, 3, 2, 10, tzinfo=datetime.timezone.utc).timestamp()


def test_public_table_has_the_cache_columns_and_open():
    from sigmondb import publish
    cols = [c for c, _ in publish.SCHEMAS[pj.TABLE]]
    priv = list(ddl.COLUMNS["reach_prediction_monthly"])
    assert cols == priv[:11] + ["open"] + priv[11:]
    t = dict(publish.SCHEMAS[pj.TABLE])
    assert t["month"] == "Date" and t["open"] == "Nullable(UInt8)"
    assert t["reliability"] == t["muf_mhz"] == t["luf_mhz"] == "Nullable(Float32)"
    assert t["built_at_utc"] == "DateTime('UTC')"
    assert publish.MONTH_PARTITION_BY[pj.TABLE] == "toYYYYMM(month)"
    assert pj.TABLE not in publish.ALL_TABLES
    assert publish.MONTH_RETENTION == pj.RETENTION_MONTHS == 13


def test_private_cache_keeps_13_months():
    assert "TTL month + INTERVAL 13 MONTH" in ddl.TABLES["reach_prediction_monthly"]


def test_publish_month_takes_only_complete_sets_and_says_open(small):
    ch, pub, lines = FakeCh(keep=lambda r: True), FakePub(), []
    seed(ch, "T1", "voacap", NOW - 100)
    seed(ch, "T1", "p533", NOW - 100, drop=((1, 1),))          # 3 of 4: still being filled
    assert pj.publish_month(ch, [("h1", pub)], MONTH, out=lines.append, now=NOW) == []
    rows = sorted(pub.live, key=lambda r: (r["utc_hour"], r["dist_bin"]))
    assert {(r["station"], r["model"]) for r in rows} == {("T1", "voacap")}
    assert [r["open"] for r in rows] == [1, 0, None, 1]
    assert [r["reliability"] for r in rows] == [0.5, 0.49, None, 0.9]
    assert rows[2]["muf_mhz"] is None and rows[0]["muf_mhz"] == 15.0
    assert rows[0]["month"] == "2026-12-01" and rows[0]["built_at_utc"] == int(NOW - 100)
    assert rows[0]["ssn"] == 81 and rows[0]["params"] == '{"power_kw": 0.005}'
    assert list(rows[0]) == [c for c, _ in __import__("sigmondb.publish").publish.SCHEMAS[
        pj.TABLE]]
    assert pub.stage is None and pub.sql[-1].startswith("SELECT DISTINCT _partition_id")
    assert any("REPLACE PARTITION ID '202612'" in q for q in pub.sql)
    assert any("h1" in ln and "1 set" in ln and "T1 voacap" in ln for ln in lines)


def test_publish_month_twice_does_nothing_and_a_rebuilt_set_replaces(small):
    ch, pub, lines = FakeCh(keep=lambda r: True), FakePub(), []
    seed(ch, "T1", "voacap", NOW - 100)
    seed(ch, "T2", "voacap", NOW - 100)
    pj.publish_month(ch, [("h1", pub)], MONTH, out=lines.append, now=NOW)
    assert len(pub.live) == 2 * SMALL
    pub.sql.clear()
    assert pj.publish_month(ch, [("h1", pub)], MONTH, out=lines.append, now=NOW) == []
    assert not [q for q in pub.sql if "INSERT" in q or "ALTER" in q]
    assert "h1 2026-12: up to date, 2 sets" in lines
    seed(ch, "T1", "voacap", NOW, rels=(0.1, 0.2, 0.3, 0.4))      # a refill: newer built_at
    pj.publish_month(ch, [("h1", pub)], MONTH, out=lines.append, now=NOW)
    t1 = [r for r in pub.live if r["station"] == "T1"]
    assert len(pub.live) == 2 * SMALL and len(t1) == SMALL       # replaced, never doubled
    assert {r["built_at_utc"] for r in t1} == {int(NOW)}
    assert sorted(r["reliability"] for r in t1) == [0.1, 0.2, 0.3, 0.4]
    # the other set stayed, copied inside ClickHouse, never sent again
    assert {r["built_at_utc"] for r in pub.live if r["station"] == "T2"} == {int(NOW - 100)}
    sent = [q for q in pub.sql if " AND NOT (" in q]
    assert sent and "(station = 'T1' AND model = 'voacap')" in sent[-1]
    assert "T2" not in sent[-1]


def test_publish_month_refuses_a_stage_short_of_a_whole_set(small, monkeypatch):
    ch, pub, lines = FakeCh(keep=lambda r: True), FakePub(), []
    seed(ch, "T2", "voacap", NOW - 100)
    pj.publish_month(ch, [("h1", pub)], MONTH, out=lines.append, now=NOW)
    seed(ch, "T1", "voacap", NOW)
    real = ch.query

    def short(sql, parameters=None, **kw):     # the read of hour 1 comes back empty
        res = real(sql, parameters=parameters, **kw)
        if "reach:predict_rows" in sql and parameters["utc_hour"] == 1:
            res.result_rows = []
        return res
    monkeypatch.setattr(ch, "query", short)
    fails = pj.publish_month(ch, [("h1", pub)], MONTH, out=lines.append, now=NOW)
    assert [f[:2] for f in fails] == [("2026-12", "h1")]
    assert "T1 voacap" in fails[0][2] and "2 of 4" in fails[0][2]
    assert not [q for q in pub.sql if "REPLACE PARTITION" in q][1:]   # only the first publish
    assert {r["station"] for r in pub.live} == {"T2"} and pub.stage is None
    assert any("h1" in ln and "FAILED" in ln for ln in lines)


def test_publish_month_goes_on_to_the_next_host_after_a_failure(small):
    ch, lines = FakeCh(keep=lambda r: True), []
    seed(ch, "T1", "voacap", NOW - 100)
    bad, good = FakePub(fail="FORMAT JSONEachRow"), FakePub()
    fails = pj.publish_month(ch, [("h1", bad), ("h2", good)], MONTH, out=lines.append, now=NOW)
    assert [f[:2] for f in fails] == [("2026-12", "h1")]
    assert not bad.live and len(good.live) == SMALL


def test_publish_month_drops_months_older_than_13(small):
    ch, pub = FakeCh(keep=lambda r: True), FakePub()
    pub.live = [{"month": m, "station": "T1", "model": "voacap", "built_at_utc": 1}
                for m in ("2025-10-01", "2025-11-01")]
    seed(ch, "T1", "voacap", NOW - 100)
    pj.publish_month(ch, [("h1", pub)], MONTH, out=lambda s: None, now=NOW)
    assert sorted({r["month"] for r in pub.live}) == ["2025-11-01", "2026-12-01"]


def test_publish_month_without_a_private_table_publishes_nothing(small):
    pub, lines = FakePub(), []
    assert pj.publish_month(FakeCh(table=False), [("h1", pub)], MONTH, out=lines.append,
                            now=NOW) == []
    assert pub.sql == [] and any("nothing to publish" in ln for ln in lines)


def test_run_publishes_after_filling_and_catches_up_a_host(small):
    ch, h1, lines = FakeCh(keep=lambda r: True), FakePub(), []
    fails = pj.run(ch, now=NOW, roster=[STN], models=("voacap",), out=lines.append,
                   runner=fake_runner(), fetch=fetch, clock=lambda: 0.0, workers=1,
                   pubs=[("h1", h1)])
    per_set = 2 * KIND_BANDS * N_BINS     # two hours (the fixture), every kind-band and bin
    assert fails == [] and len(h1.live) == per_set
    h2 = FakePub()                         # a host that was down: the next run fills it
    fails = pj.run(ch, now=NOW, roster=[STN], models=("voacap",), out=lines.append,
                   runner=fake_runner(), fetch=fetch, clock=lambda: 0.0, workers=1,
                   pubs=[("h1", h1), ("h2", h2)])
    assert fails == [] and len(h2.live) == per_set
    assert "h1 2026-12: up to date, 1 set" in lines
    dead = FakePub(fail="CREATE TABLE IF NOT EXISTS")
    fails = pj.run(ch, now=NOW, roster=[STN], models=("voacap",), out=lines.append,
                   runner=fake_runner(), fetch=fetch, clock=lambda: 0.0, workers=1,
                   pubs=[("h3", dead)])
    assert [f[:2] for f in fails] == [("2026-12", "h3")]


def test_dry_run_publishes_nothing(small):
    ch, pub = FakeCh(keep=lambda r: True), FakePub()
    seed(ch, "T1", "voacap", NOW - 100)
    pj.run(ch, now=NOW, roster=[STN], models=("voacap",), dry_run=True, out=lambda s: None,
           pubs=[("h1", pub)])
    assert pub.sql == []


def test_cli_publishes_with_the_publishers_credentials(monkeypatch, capsys):
    for k in ("CH_PUB_USER", "CH_PUB_PASSWORD", "CH_PUB_HOSTS"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(cli, "_try_lock", lambda d, n: os.open(os.devnull, os.O_RDONLY))
    monkeypatch.setattr(cli, "connect", lambda conf: FakeCh())
    monkeypatch.setattr(ddl, "ensure_schema", lambda c: None)
    seen = {}

    def run(client, **kw):
        seen.update(kw)
        return []
    monkeypatch.setattr(pj, "run", run)
    assert cli.main(["view-from-here-predict"]) == 2
    assert "CH_PUB_USER" in capsys.readouterr().err
    assert cli.main(["view-from-here-predict", "--dry-run"]) == 0      # writes nothing anyway
    assert seen["pubs"] == []
    for k, v in (("CH_PUB_USER", "u"), ("CH_PUB_PASSWORD", "p"), ("CH_PUB_HOSTS", "a b")):
        monkeypatch.setenv(k, v)
    assert cli.main(["view-from-here-predict"]) == 0
    assert [h for h, _ in seen["pubs"]] == ["a", "b"]
    svc = open(os.path.join(ROOT, "sigmondb-view-from-here-predict.service")).read()
    assert "EnvironmentFile=/home/wsprdaemon/.config/sigmondb-public.env" in svc
