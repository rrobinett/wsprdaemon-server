"""sigmondb iono-model: IRI's hourly 5-degree grid into sigmondb_public.iono_model_hourly.

The run goes against a fake public host that keeps rows by UTC-day partition, with a stand-in
model (no PyIRI needed) and GFZ text written here.  The SQL runs in embedded ClickHouse (chdb)
when it is installed; without chdb those tests skip.  PyIRI itself is tested in hamsci-dsp."""
import json
import os
import re
import struct
import sys
from datetime import date, datetime, timezone

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sigmondb import cli, iono_model, publish  # noqa: E402
from sigmondb.iono_model import IonoModelError  # noqa: E402

H = 3600
D = 86400
DEC01 = 1_796_083_200            # 2026-12-01 00:00Z
NOW = DEC01 + 5 * H + 20 * 60    # 2026-12-01 05:20Z, the timer's minute
MODEL = "PyIRI 0.1.7 CCIR"
PASSWORD = "s3cret-Pa55word"
HEAD = "".join("# header line %d\n" % i for i in range(40))


def _gfz_line(d, f107):
    return ("%d %02d %02d 34664 34664.5 2636  6  2.000  0.667  0.000  0.000  0.000  0.000  "
            "0.667  2.333    7    3    0    0    0    0    3    9     3  26 %8.1f %8.1f 0\n"
            % (d.year, d.month, d.day, f107, f107 if f107 < 0 else f107 - 2))


def _gfz(**days):
    """GFZ text: _gfz(d20261129=101.9, d20261201=-1.0)."""
    out = HEAD
    for k in sorted(days):
        out += _gfz_line(datetime.strptime(k[1:], "%Y%m%d").date(), days[k])
    return out


GFZ_DEC01 = _gfz(d20261128=100.6, d20261129=101.9, d20261130=-1.0, d20261201=-1.0)


def _f32(x):
    return struct.unpack("f", struct.pack("f", x))[0]


class FakeHost:
    """A public host that keeps iono_model_hourly by UTC-day partition and answers the
    run's state query from its rows (f107 kept as Float32, as the table does)."""

    def __init__(self):
        self.tables, self.log, self.fail_on = {}, [], None

    def run(self, sql, data=None):
        s = " ".join(sql.split())
        self.log.append(s)
        if self.fail_on and self.fail_on in s:
            raise publish.PublishError("HTTP 500 boom")
        db = r"sigmondb_public\."
        if s.startswith("/* iono_model:latest_f107 */"):
            rows = self.rows()
            if not rows:
                return ""
            r = max(rows, key=lambda r: (r["f107_date"], r["hour_utc"]))
            return "%s\t%s\n" % (_f32(r["f107"]), r["f107_date"])
        if s.startswith("/* iono_model:state */"):
            since = int(re.search(r"toDateTime\((\d+)\)", s).group(1))
            days = {}
            for rows in self.tables.get("iono_model_hourly", {}).values():
                for r in rows:
                    if r["hour_utc"] >= since:
                        days.setdefault(r["hour_utc"] // D * D, []).append(r)
            out = ""
            for day in sorted(days):
                rs = days[day]
                hs = [r["hour_utc"] for r in rs]
                f = [_f32(r["f107"]) for r in rs]
                dt = [r["f107_date"] for r in rs]
                m = [r["model"] for r in rs]
                out += "\t".join(str(x) for x in (
                    day, len(rs), len(set(hs)), min(hs), max(hs), min(f), max(f), min(dt),
                    max(dt), min(m), max(m))) + "\n"
            return out
        m = re.match(r"CREATE TABLE (IF NOT EXISTS )?%s(\w+) \(.*\) ENGINE = MergeTree "
                     r"PARTITION BY .* ORDER BY \(.*\)$" % db, s)
        if m:
            if m.group(2) in self.tables:
                assert m.group(1), "TABLE_ALREADY_EXISTS"
            else:
                self.tables[m.group(2)] = {}
            return ""
        m = re.match(r"DROP TABLE (IF EXISTS )?%s(\w+)$" % db, s)
        if m:
            self.tables.pop(m.group(2), None)
            return ""
        m = re.match(r"INSERT INTO %s(\w+) FORMAT JSONEachRow$" % db, s)
        if m:
            for ln in data.splitlines():
                r = json.loads(ln)
                self.tables[m.group(1)].setdefault(publish.partition_id(r["hour_utc"]),
                                                   []).append(r)
            return ""
        m = re.match(r"SELECT DISTINCT _partition_id FROM %s(\w+) FORMAT TSV$" % db, s)
        if m:
            return "".join(p + "\n" for p, rows in self.tables.get(m.group(1), {}).items()
                           if rows)
        m = re.match(r"ALTER TABLE %s(\w+) REPLACE PARTITION ID '(\d{8})' FROM %s(\w+)$"
                     % (db, db), s)
        if m:
            self.tables[m.group(1)][m.group(2)] = list(self.tables[m.group(3)][m.group(2)])
            return ""
        m = re.match(r"ALTER TABLE %s(\w+) DROP PARTITION ID '(\d{8})'$" % db, s)
        if m:
            self.tables[m.group(1)].pop(m.group(2), None)
            return ""
        m = re.match(r"EXISTS TABLE %s(\w+)$" % db, s)
        if m:
            return "1\n" if m.group(1) in self.tables else "0\n"
        m = re.match(r"SELECT DISTINCT _partition_id FROM %s(\w+) WHERE hour_utc < (\d+) "
                     r"FORMAT TSV$" % db, s)
        if m:
            cut = int(m.group(2))
            return "".join(p + "\n" for p, rows in self.tables[m.group(1)].items()
                           if any(r["hour_utc"] < cut for r in rows))
        raise AssertionError("fake does not know: %s" % s)

    def rows(self):
        return [r for rows in self.tables.get("iono_model_hourly", {}).values() for r in rows]

    def by_day(self):
        out = {}
        for r in self.rows():
            out.setdefault(datetime.fromtimestamp(r["hour_utc"], timezone.utc).date(),
                           []).append(r)
        return out

    def writes(self):
        return [s for s in self.log if s.startswith(("INSERT", "ALTER", "CREATE", "DROP"))]


class Model:
    """A stand-in for PyIRI: foF2 = 5 + F10.7/100 + hour/100 + cell/10000, hmF2 = 300."""

    def __init__(self):
        self.calls = []
        self.nan_at = None    # (day, hour index, cell): one missing value there

    def __call__(self, day, f107, hours_ut):
        self.calls.append((day, f107, list(hours_ut)))
        fo = [[5.0 + f107 / 100 + h / 100 + i / 10000 for i in range(iono_model.N_CELLS)]
              for h in hours_ut]
        hm = [[300.0] * iono_model.N_CELLS for _ in hours_ut]
        if self.nan_at and self.nan_at[0] == day:
            fo[self.nan_at[1]][self.nan_at[2]] = float("nan")
        return fo, hm


def _run(host, now=NOW, gfz=GFZ_DEC01, model=None, **kw):
    """One run against `host` (standing in for publish.ChHttp); (fails, lines, model)."""
    model = model or Model()
    lines = []
    real = publish.ChHttp
    publish.ChHttp = lambda base, user, password, timeout=30.0, urlopen=None: _Scrubbed(
        host, password)
    try:
        fails = iono_model.run(["http://h"], "u", PASSWORD, now=now, gfz_text=gfz,
                               compute=model, model=MODEL, out=lines.append, **kw)
    finally:
        publish.ChHttp = real
    return fails, lines, model


class _Scrubbed:
    """The fake host behind ChHttp's run() and scrub()."""

    def __init__(self, host, password):
        self.host, self.password = host, password

    def run(self, sql, data=None):
        return self.host.run(sql, data)

    def scrub(self, text):
        return text.replace(self.password, "***")


# --- the grid ----------------------------------------------------------------------------------

def test_grid_is_2592_cell_centres_of_a_5_degree_grid_row_major_by_latitude():
    assert len(iono_model.LATS) == 36 and len(iono_model.LONS) == 72
    assert iono_model.N_CELLS == 2592 == len(set(iono_model.CELLS))
    assert iono_model.LATS[0] == -87.5 and iono_model.LATS[-1] == 87.5
    assert iono_model.LONS[0] == -177.5 and iono_model.LONS[-1] == 177.5
    assert all(b - a == 5.0 for a, b in zip(iono_model.LATS, iono_model.LATS[1:]))
    assert all(b - a == 5.0 for a, b in zip(iono_model.LONS, iono_model.LONS[1:]))
    assert iono_model.CELLS[0] == (-87.5, -177.5) and iono_model.CELLS[1] == (-87.5, -172.5)
    assert iono_model.CELLS[72] == (-82.5, -177.5) and iono_model.CELLS[-1] == (87.5, 177.5)


def test_schema_is_what_the_page_reads_plus_provenance():
    cols = dict(iono_model.SCHEMA)
    assert cols["hour_utc"] == "DateTime('UTC')"
    for c in ("cell_lat", "cell_lon", "fof2_mhz", "hmf2_km", "f107"):
        assert cols[c] == "Float32"
    assert cols["f107_date"] == "Date" and cols["model"] == "LowCardinality(String)"
    assert cols["built_at_utc"] == "Float64"
    assert "iono_model_hourly" not in publish.ALL_TABLES   # publish() never touches it
    assert publish.HISTORY_ORDER["iono_model_hourly"].startswith("hour_utc")


# --- the window ----------------------------------------------------------------------------

def test_window_covers_48_completed_hours_and_the_current_one_in_whole_days():
    w = iono_model.model_window(NOW)
    assert [d for d, _ in w] == [date(2026, 11, 29), date(2026, 11, 30), date(2026, 12, 1)]
    assert len(w[0][1]) == 24 and len(w[1][1]) == 24
    assert w[2][1] == [DEC01 + h * H for h in range(6)]          # 00 .. 05, the current hour
    hours = [h for _, hs in w for h in hs]
    cur = NOW // H * H
    assert set(range(cur - 48 * H, cur + H, H)) <= set(hours)
    assert max(hours) == cur and hours == sorted(set(hours))


def test_window_just_after_midnight_holds_the_new_days_first_hour():
    w = iono_model.model_window(DEC01 + 60)
    assert [d for d, _ in w] == [date(2026, 11, 29), date(2026, 11, 30), date(2026, 12, 1)]
    assert w[-1][1] == [DEC01]


# --- F10.7 ----------------------------------------------------------------------------------

def test_gfz_parse_keeps_observed_days_only():
    s = iono_model.parse_gfz(GFZ_DEC01)
    assert s == {date(2026, 11, 28): 100.6, date(2026, 11, 29): 101.9}
    with pytest.raises(IonoModelError, match="no data rows"):
        iono_model.parse_gfz(HEAD)


def test_gfz_parse_reads_the_real_file_format():
    real = ("#YYY MM DD  days  days_m  Bsr dB    Kp1    Kp2    Kp3    Kp4    Kp5    Kp6    Kp7"
            "    Kp8  ap1  ap2  ap3  ap4  ap5  ap6  ap7  ap8    Ap  SN F10.7obs F10.7adj D\n"
            "2026 11 30 34667 34667.5 2636  9  1.000  2.000  0.667  0.667  0.667  1.667  1.000"
            "  1.333    4    7    3    3    3    6    4    5     4  -1    102.2     99.4 0\n"
            "2026 12 01 34668 34668.5 2636 10  0.333  0.000  0.000  0.000 -1.000 -1.000 -1.000"
            " -1.000    2    0    0    0   -1   -1   -1   -1    -1  47     -1.0     -1.0 0\n")
    assert iono_model.parse_gfz(real) == {date(2026, 11, 30): 102.2}


def test_f107_observed_or_persisted_with_its_date():
    s = {date(2026, 11, 27): 91.0, date(2026, 11, 29): 101.9}
    assert iono_model.f107_for(date(2026, 11, 29), s) == (101.9, date(2026, 11, 29))
    assert iono_model.f107_for(date(2026, 12, 1), s) == (101.9, date(2026, 11, 29))
    assert iono_model.f107_for(date(2026, 11, 28), s) == (91.0, date(2026, 11, 27))   # a gap
    with pytest.raises(IonoModelError, match="no observed F10.7"):
        iono_model.f107_for(date(2026, 11, 26), s)


# --- the run --------------------------------------------------------------------------------

def test_first_run_writes_whole_days_with_every_cell_and_the_f107_it_used():
    host = FakeHost()
    fails, lines, model = _run(host)
    assert fails == []
    days = host.by_day()
    assert sorted(days) == [date(2026, 11, 29), date(2026, 11, 30), date(2026, 12, 1)]
    assert len(days[date(2026, 11, 29)]) == 24 * 2592 == 62_208
    assert len(days[date(2026, 12, 1)]) == 6 * 2592
    for d, rows in days.items():
        hours = {}
        for r in rows:
            hours.setdefault(r["hour_utc"], set()).add((r["cell_lat"], r["cell_lon"]))
        assert all(cells == set(iono_model.CELLS) for cells in hours.values())
        assert all(r["model"] == MODEL and r["built_at_utc"] == NOW for r in rows)
    # 11-29 observed; 11-30 and 12-01 not yet published: both persist 11-29's value
    assert {(r["f107"], r["f107_date"]) for r in days[date(2026, 11, 29)]} == {
        (101.9, "2026-11-29")}
    assert {(r["f107"], r["f107_date"]) for r in days[date(2026, 11, 30)]} == {
        (101.9, "2026-11-29")}
    assert {(r["f107"], r["f107_date"]) for r in days[date(2026, 12, 1)]} == {
        (101.9, "2026-11-29")}
    assert [c[2][0] for c in model.calls] == [0.0, 0.0, 0.0]
    assert model.calls[2][2] == [0.0, 1.0, 2.0, 3.0, 4.0, 5.0]
    assert any("persisted" in ln for ln in lines) and any("observed" in ln for ln in lines)


def test_a_second_run_in_the_same_hour_computes_and_writes_nothing():
    host = FakeHost()
    _run(host)
    n = len(host.writes())
    fails, lines, model = _run(host, now=NOW + 60)
    assert fails == [] and model.calls == [] and len(host.writes()) == n
    assert any("up to date" in ln for ln in lines)


def test_the_next_hour_rebuilds_only_today():
    host = FakeHost()
    _run(host)
    _, _, model = _run(host, now=NOW + H)
    assert [c[0] for c in model.calls] == [date(2026, 12, 1)]
    assert len(host.by_day()[date(2026, 12, 1)]) == 7 * 2592


def test_observed_f107_replacing_a_persisted_value_recomputes_that_day():
    host = FakeHost()
    _run(host)
    before = list(host.by_day()[date(2026, 11, 29)])
    # GFZ now publishes 11-30: that day becomes observed; today persists 11-30's value
    gfz = _gfz(d20261128=100.6, d20261129=101.9, d20261130=102.2, d20261201=-1.0)
    _, lines, model = _run(host, now=NOW + 60, gfz=gfz)
    assert [c[:2] for c in model.calls] == [(date(2026, 11, 30), 102.2),
                                            (date(2026, 12, 1), 102.2)]
    days = host.by_day()
    assert {(r["f107"], r["f107_date"]) for r in days[date(2026, 11, 30)]} == {
        (102.2, "2026-11-30")}
    assert {(r["f107"], r["f107_date"]) for r in days[date(2026, 12, 1)]} == {
        (102.2, "2026-11-30")}
    assert days[date(2026, 11, 29)] == before   # untouched, built_at and all
    assert any("F10.7 101.9 of 2026-11-29 -> 102.2 of 2026-11-30" in ln for ln in lines)
    # and once more: nothing left to do
    _, _, model = _run(host, now=NOW + 120, gfz=gfz)
    assert model.calls == []


def test_a_revised_value_for_an_observed_day_recomputes_it():
    host = FakeHost()
    _run(host)
    gfz = _gfz(d20261128=100.6, d20261129=103.0, d20261130=-1.0, d20261201=-1.0)
    _, _, model = _run(host, now=NOW + 60, gfz=gfz)
    assert [c[0] for c in model.calls] == [date(2026, 11, 29), date(2026, 11, 30),
                                           date(2026, 12, 1)]


def test_a_model_change_and_force_recompute():
    host = FakeHost()
    _run(host)
    real = publish.ChHttp
    publish.ChHttp = lambda *a, **k: _Scrubbed(host, PASSWORD)
    try:
        m = Model()
        iono_model.run(["h"], "u", PASSWORD, now=NOW + 60, gfz_text=GFZ_DEC01, compute=m,
                       model="PyIRI 0.1.8 CCIR", out=lambda s: None)
        assert len(m.calls) == 3
    finally:
        publish.ChHttp = real
    _, _, model = _run(host, now=NOW + 120, force=True, model=Model())
    assert len(model.calls) == 3


def test_an_hour_is_never_written_partially():
    host = FakeHost()
    _run(host)
    keep = {d: list(rows) for d, rows in host.by_day().items()}
    n = len(host.writes())
    m = Model()
    m.nan_at = (date(2026, 12, 1), 6, 100)   # the new hour 06 lacks one cell
    with pytest.raises(IonoModelError, match="06 UTC: 1 of 2592 foF2"):
        _run(host, now=NOW + H, model=m)
    assert len(host.writes()) == n and host.by_day() == keep


def test_a_bad_day_stops_the_run_before_any_day_is_written():
    host = FakeHost()
    m = Model()
    m.nan_at = (date(2026, 12, 1), 0, 0)
    with pytest.raises(IonoModelError):
        _run(host, model=m)
    assert host.writes() == [] and host.rows() == []


def test_a_short_model_result_is_refused():
    with pytest.raises(IonoModelError, match="want 2 of 2592"):
        iono_model.day_rows(date(2026, 12, 1), [DEC01, DEC01 + H], [[5.0] * 2592],
                            [[300.0] * 2592] * 2, 100.0, date(2026, 11, 30), MODEL, NOW)
    with pytest.raises(IonoModelError):
        iono_model.day_rows(date(2026, 12, 1), [DEC01], [[5.0] * 2591],
                            [[300.0] * 2592], 100.0, date(2026, 11, 30), MODEL, NOW)
    with pytest.raises(IonoModelError, match="hmF2"):
        iono_model.day_rows(date(2026, 12, 1), [DEC01], [[5.0] * 2592],
                            [[300.0] * 2591 + [5000.0]], 100.0, date(2026, 11, 30), MODEL, NOW)


def test_a_host_failure_keeps_its_rows_and_is_reported_scrubbed():
    host = FakeHost()
    _run(host)
    keep = host.by_day()
    host.fail_on = "REPLACE PARTITION"
    fails, lines, _ = _run(host, now=NOW + H)
    assert len(fails) == 1 and PASSWORD not in json.dumps(fails) + "".join(lines)
    assert host.by_day()[date(2026, 11, 29)] == keep[date(2026, 11, 29)]
    assert len(host.by_day()[date(2026, 12, 1)]) == 6 * 2592   # the day kept its last rows


def test_retention_drops_days_older_than_the_limit():
    host = FakeHost()
    gfz = _gfz(d20251020=80.0, d20261129=101.9)
    _run(host, now=NOW - 400 * D, gfz=gfz)
    old = set(host.by_day())
    assert old and max(old) < date(2026, 1, 1)
    _run(host, gfz=gfz)
    assert not (old & set(host.by_day()))


def test_dry_run_computes_and_writes_nothing():
    host = FakeHost()
    fails, lines, model = _run(host, dry_run=True)
    assert fails == [] and len(model.calls) == 3
    assert host.writes() == [] and any("dry run" in ln for ln in lines)


# --- the verb ----------------------------------------------------------------------------------

def test_cli_needs_the_publisher_environment(monkeypatch, capsys):
    for k in ("CH_PUB_USER", "CH_PUB_PASSWORD", "CH_PUB_HOSTS"):
        monkeypatch.delenv(k, raising=False)
    assert cli.main(["iono-model"]) == 2
    assert "CH_PUB_USER" in capsys.readouterr().err


def _env(monkeypatch, tmp_path):
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    for k, v in (("CH_PUB_USER", "u"), ("CH_PUB_PASSWORD", PASSWORD), ("CH_PUB_HOSTS", "h")):
        monkeypatch.setenv(k, v)


def test_cli_fetch_failure_with_an_empty_table_writes_nothing_and_exits_1(monkeypatch,
                                                                         tmp_path, capsys):
    _env(monkeypatch, tmp_path)
    host = FakeHost()
    monkeypatch.setattr(publish, "ChHttp", lambda *a, **k: _Scrubbed(host, PASSWORD))

    def refuse(req, timeout=None):
        raise OSError("Name or service not known")
    monkeypatch.setattr(iono_model.urllib.request, "urlopen", refuse)
    monkeypatch.setattr(iono_model, "default_model_label", lambda: MODEL)
    assert cli.main(["iono-model"]) == 1
    err = capsys.readouterr().err
    assert "GFZ F10.7 fetch failed" in err and "nothing written, existing rows kept" in err
    assert "no host holds a stored F10.7" in err
    assert PASSWORD not in err and host.writes() == [] and host.rows() == []


def test_cli_fetch_failure_with_a_stored_value_writes_the_new_hour(monkeypatch, tmp_path,
                                                                   capsys):
    _env(monkeypatch, tmp_path)
    host = FakeHost()
    _run(host)
    monkeypatch.setattr(publish, "ChHttp", lambda *a, **k: _Scrubbed(host, PASSWORD))
    monkeypatch.setattr(publish, "now_utc", lambda: NOW + H)

    def refuse(req, timeout=None):
        raise OSError("Name or service not known")
    monkeypatch.setattr(iono_model.urllib.request, "urlopen", refuse)
    monkeypatch.setattr(iono_model, "default_model_label", lambda: MODEL)
    monkeypatch.setattr(iono_model, "default_compute", Model())
    assert cli.main(["iono-model"]) == 0
    out = capsys.readouterr().out
    assert "WARNING: GFZ unreachable; persisting F10.7 101.9 from 2026-11-29 (stored)" in out
    assert len(host.by_day()[date(2026, 12, 1)]) == 7 * 2592


def test_cli_runs_and_a_held_lock_skips(monkeypatch, tmp_path, capsys):
    _env(monkeypatch, tmp_path)
    seen = {}

    def fake_run(hosts, user, password, **kw):
        seen.update(kw, hosts=hosts)
        assert user == "u" and password == PASSWORD
        return []
    monkeypatch.setattr(iono_model, "run", fake_run)
    assert cli.main(["iono-model", "--dry-run", "--lookback-h", "24"]) == 0
    assert seen["hosts"] == ["h"] and seen["dry_run"] and seen["lookback_h"] == 24.0
    assert seen["retention_days"] == 365 and not seen["force"]
    held = cli._try_lock(cli.chirp_state_lock_dir(), cli.IONO_MODEL_LOCK_NAME)
    try:
        assert cli.main(["iono-model"]) == 0
        assert "skipped" in capsys.readouterr().out
    finally:
        os.close(held)
    monkeypatch.setattr(iono_model, "run", lambda *a, **k: [("h", "boom")])
    assert cli.main(["iono-model"]) == 1


def test_units_run_from_their_own_venv_hourly_at_20():
    svc = open(os.path.join(ROOT, "sigmondb-iono-model.service")).read()
    tmr = open(os.path.join(ROOT, "sigmondb-iono-model.timer")).read()
    assert "ExecStart=/opt/wsprdaemon-server/iri-venv/bin/python -m sigmondb iono-model" in svc
    assert "/opt/wsprdaemon-server/venv/" not in svc
    assert "EnvironmentFile=/home/wsprdaemon/.config/sigmondb-public.env" in svc
    assert "OnCalendar=*-*-* *:20:00 UTC" in tmr


# --- public_web ------------------------------------------------------------------------------

def test_public_web_may_read_the_table():
    sql = re.sub(r"--[^\n]*", "", open(os.path.join(ROOT, "sigmondb", "sql",
                                                    "public_web_grants.sql")).read())
    granted = re.findall(r"GRANT SELECT ON (\S+) TO public_web;", sql)
    assert iono_model.DATABASE == "sigmondb_public"
    assert any(g in ("sigmondb_public.*", "sigmondb_public.iono_model_hourly")
               for g in granted)
    assert not re.search(r"REVOKE SELECT ON sigmondb_public", sql)


# --- the SQL, in embedded ClickHouse ------------------------------------------------------

class _ChdbCh:
    def __init__(self, s):
        self.s = s

    def run(self, sql, data=None):
        if data is not None:
            sql = sql + " " + data
        if sql.lstrip().startswith(("SELECT", "/*", "EXISTS")):
            return str(self.s.query(sql, "TSV"))
        self.s.query(sql)
        return ""

    def scrub(self, text):
        return text


def test_chdb_table_state_and_the_pages_queries():
    chdb_session = pytest.importorskip("chdb.session")
    s = chdb_session.Session()
    s.query("CREATE DATABASE IF NOT EXISTS sigmondb_public")
    ch = _ChdbCh(s)
    s.query("DROP TABLE IF EXISTS sigmondb_public.iono_model_hourly")
    real = publish.ChHttp
    publish.ChHttp = lambda *a, **k: ch
    try:
        m = Model()
        fails = iono_model.run(["h"], "u", "p", now=NOW, gfz_text=GFZ_DEC01, compute=m,
                               model=MODEL, out=lambda x: None)
        assert fails == []
        st = iono_model.read_state(ch, DEC01 - 2 * D)
        assert sorted(st) == [date(2026, 11, 29), date(2026, 11, 30), date(2026, 12, 1)]
        assert st[date(2026, 12, 1)]["n"] == 6 * 2592 and st[date(2026, 12, 1)]["hours"] == 6
        assert st[date(2026, 12, 1)]["date_max"] == "2026-11-29"
        assert st[date(2026, 12, 1)]["first"] == DEC01
        assert iono_model.read_latest_f107(ch) == (101.9, date(2026, 11, 29))
        # the second run finds the Float32 F10.7 equal and does nothing
        m2 = Model()
        iono_model.run(["h"], "u", "p", now=NOW + 60, gfz_text=GFZ_DEC01, compute=m2,
                       model=MODEL, out=lambda x: None)
        assert m2.calls == []
        # next hour: today grows, the partition swaps whole
        iono_model.run(["h"], "u", "p", now=NOW + H, gfz_text=GFZ_DEC01, compute=Model(),
                       model=MODEL, out=lambda x: None)
    finally:
        publish.ChHttp = real
    q = lambda sql: str(s.query(sql, "TSV")).strip()   # noqa: E731
    assert q("SELECT count() FROM sigmondb_public.iono_model_hourly") == str(55 * 2592)
    assert q("SELECT count() FROM sigmondb_public.iono_model_hourly WHERE hour_utc = %d"
             % (DEC01 + 6 * H)) == "2592"
    assert q("SELECT toString(min(hour_utc)) FROM sigmondb_public.iono_model_hourly") == \
        "2026-11-29 00:00:00"
    # the page's queries (hfdl-map live/logic.js, ionoModelQuery / ionoModelMetaQuery)
    hours = ", ".join(str(DEC01 + h * H) for h in (0, 5))
    rows = json.loads(str(s.query(
        "SELECT toUInt32(hour_utc) AS hour, cell_lat, cell_lon, round(fof2_mhz, 2) AS fof2, "
        "round(hmf2_km) AS hmf2 FROM sigmondb_public.iono_model_hourly WHERE hour_utc IN ("
        + hours + ") FORMAT JSONCompact", "JSONCompact")))["data"]
    assert len(rows) == 2 * 2592
    assert rows[0][0] in (DEC01, DEC01 + 5 * H) and rows[0][4] == 300
    meta = json.loads(str(s.query(
        "SELECT toUInt32(hour_utc) AS hour, any(model) AS model, round(any(f107), 1) AS f107, "
        "toString(any(f107_date)) AS f107_date FROM sigmondb_public.iono_model_hourly WHERE "
        "hour_utc IN (" + hours + ") GROUP BY hour_utc FORMAT JSONCompact",
        "JSONCompact")))["data"]
    assert sorted(meta) == [[DEC01, MODEL, 101.9, "2026-11-29"],
                            [DEC01 + 5 * H, MODEL, 101.9, "2026-11-29"]]
    # retention on a DateTime column: a day 400 days back goes
    publish.replace_days(ch, "iono_model_hourly", [], [], now=NOW,
                         schema=iono_model.SCHEMA)
    old = DEC01 - 400 * D
    s.query("INSERT INTO sigmondb_public.iono_model_hourly (hour_utc, cell_lat, cell_lon, "
            "fof2_mhz, hmf2_km, f107, f107_date, model, built_at_utc) VALUES "
            "(%d, 0, 0, 5, 300, 100, '2025-10-27', 'x', 0)" % old)
    publish.replace_days(ch, "iono_model_hourly", [], [], now=NOW,
                         schema=iono_model.SCHEMA)
    assert q("SELECT count() FROM sigmondb_public.iono_model_hourly WHERE hour_utc < %d"
             % DEC01) == str(48 * 2592)


# --- GFZ outage: persist the stored F10.7 ---------------------------------------------------

def _down():
    raise IonoModelError("GFZ F10.7 fetch failed (x): OSError: unreachable")


def _run_down(host, now, model=None):
    """_run with GFZ unreachable."""
    model = model or Model()
    lines = []
    real = publish.ChHttp
    publish.ChHttp = lambda *a, **k: _Scrubbed(host, PASSWORD)
    try:
        fails = iono_model.run(["http://h"], "u", PASSWORD, now=now, fetch=_down,
                               compute=model, model=MODEL, out=lines.append)
    finally:
        publish.ChHttp = real
    return fails, lines, model


def test_outage_with_a_stored_value_writes_new_hours_with_its_f107_and_date():
    host = FakeHost()
    _run(host)
    keep = {d: list(r) for d, r in host.by_day().items()}
    fails, lines, model = _run_down(host, NOW + H)
    assert fails == []
    assert any(ln.startswith("WARNING: GFZ unreachable; persisting F10.7 101.9 from "
                             "2026-11-29 (stored)") for ln in lines)
    # only today lacked an hour; the complete days keep their rows
    assert [c[:2] for c in model.calls] == [(date(2026, 12, 1), 101.9)]
    days = host.by_day()
    assert days[date(2026, 11, 29)] == keep[date(2026, 11, 29)]
    assert days[date(2026, 11, 30)] == keep[date(2026, 11, 30)]
    today = days[date(2026, 12, 1)]
    assert len(today) == 7 * 2592 and max(r["hour_utc"] for r in today) == DEC01 + 6 * H
    assert {(r["f107"], r["f107_date"], r["model"]) for r in today} == {
        (101.9, "2026-11-29", MODEL + iono_model.FALLBACK_SUFFIX)}
    # still down an hour later: the next hour lands too, nothing else is touched
    _, _, model = _run_down(host, NOW + 2 * H)
    assert [c[0] for c in model.calls] == [date(2026, 12, 1)]
    assert len(host.by_day()[date(2026, 12, 1)]) == 8 * 2592


def test_outage_takes_the_latest_stored_source_day():
    host = FakeHost()
    gfz = _gfz(d20261128=100.6, d20261129=101.9, d20261130=102.2, d20261201=-1.0)
    _run(host, gfz=gfz)
    _, lines, model = _run_down(host, NOW + H)
    assert [c[1] for c in model.calls] == [102.2]
    assert {r["f107_date"] for r in host.by_day()[date(2026, 12, 1)]} == {"2026-11-30"}


def test_outage_with_an_empty_table_writes_nothing():
    host = FakeHost()
    with pytest.raises(IonoModelError, match="no host holds a stored F10.7"):
        _run_down(host, NOW)
    assert host.writes() == [] and host.rows() == []


def test_recovery_recomputes_every_day_written_under_the_fallback():
    host = FakeHost()
    _run(host)
    _run_down(host, NOW + H)
    # GFZ back with the very same data: the fallback day still rebuilds (its label)
    _, lines, model = _run(host, now=NOW + H + 60)
    assert [c[0] for c in model.calls] == [date(2026, 12, 1)]
    assert {r["model"] for r in host.by_day()[date(2026, 12, 1)]} == {MODEL}
    # an outage across midnight, then GFZ back having published 11-30: both the day
    # written under the fallback and the new day rebuild with observed sources
    host = FakeHost()
    _run(host, now=DEC01 + 23 * H + 20 * 60 - D)       # 11-30 23:20, GFZ fine
    _run_down(host, DEC01 + 20 * 60)                   # 12-01 00:20, GFZ down
    assert {r["model"] for r in host.by_day()[date(2026, 12, 1)]} == {
        MODEL + iono_model.FALLBACK_SUFFIX}
    gfz = _gfz(d20261129=101.9, d20261130=102.2, d20261201=-1.0)
    _, _, model = _run(host, now=DEC01 + H + 20 * 60, gfz=gfz)
    assert [c[:2] for c in model.calls] == [(date(2026, 11, 30), 102.2),
                                            (date(2026, 12, 1), 102.2)]
    days = host.by_day()
    assert {(r["f107_date"], r["model"]) for r in days[date(2026, 12, 1)]} == {
        ("2026-11-30", MODEL)}
    assert {r["f107_date"] for r in days[date(2026, 11, 30)]} == {"2026-11-30"}
