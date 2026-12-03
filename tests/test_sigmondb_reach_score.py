"""sigmondb view-from-here: the daily scorecard (sigmondb/reach_score.py), its table and job."""
import os
import sys

import pytest

pytest.importorskip("numpy")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sigmondb import cli, publish, reach_job as rj, reach_score as rs  # noqa: E402
from sigmondb.reach_predict import BAND_FREQ_MHZ, OPEN_RELIABILITY  # noqa: E402

DAY = 1_796_083_200          # 2026-12-01 00:00Z
H = 3600
BANDS = {14: 14.175, 7: 7.15, 108: 11.0}
REAL_REPLACE_DAYS = publish.replace_days       # the fixtures below replace it


def ev(hour, bb, db, h, m, source="wspr", band=14, station="T1"):
    return {"hour_utc": DAY + hour * H, "station": station, "source": source, "band": band,
            "bearing_bin": bb, "dist_bin": db, "heard_scored": h, "missed_scored": m}


def voa(hour, bb, db, is_open, model="voacap", kind="wspr", band=14, station="T1"):
    return {"hour_utc": DAY + hour * H, "station": station, "model": model, "kind": kind,
            "band": band, "bearing_bin": bb, "dist_bin": db, "muf_mhz": None, "open": is_open}


def iri(hour, bb, db, muf, model="iri", station="T1"):
    return {"hour_utc": DAY + hour * H, "station": station, "model": model, "kind": "any",
            "band": 0, "bearing_bin": bb, "dist_bin": db, "muf_mhz": muf, "open": None}


def one(rows, model="voacap", source="wspr", band=14, station="T1"):
    got = [r for r in rows if (r["model"], r["source"], r["band"], r["station"])
           == (model, source, band, station)]
    assert len(got) == 1, got
    return got[0]


COUNTS = ("agreed", "too_pessimistic", "too_optimistic", "both_heard_and_missed",
          "bins_with_evidence", "no_model")


def counts(r):
    return tuple(r[k] for k in COUNTS)


def test_heard_where_closed_is_too_pessimistic():        # firm
    rows = rs.score_day([ev(1, 0, 5, 2, 0), ev(2, 0, 5, 1, 0)],
                        [voa(1, 0, 5, 0), voa(2, 0, 5, 1)], BANDS)
    assert counts(one(rows)) == (1, 1, 0, 0, 2, 0)


def test_missed_where_open_is_too_optimistic():          # weaker
    rows = rs.score_day([ev(1, 0, 5, 0, 3), ev(2, 0, 5, 0, 1), ev(3, 1, 6, 0, 1)],
                        [voa(1, 0, 5, 1), voa(2, 0, 5, 0), voa(3, 1, 6, 1)], BANDS)
    assert counts(one(rows)) == (1, 0, 2, 0, 3, 0)


def test_heard_and_missed_counts_as_heard_and_is_tallied():
    rows = rs.score_day([ev(1, 0, 5, 1, 2), ev(2, 0, 5, 1, 1)],
                        [voa(1, 0, 5, 1), voa(2, 0, 5, 0)], BANDS)
    # hour 1 heard where open: agreed; hour 2 heard where closed: too pessimistic, not agreed
    assert counts(one(rows)) == (1, 1, 0, 2, 2, 0)


def test_iri_open_means_band_centre_at_or_below_muf():   # 14.175 vs MUF 14.2 -> open
    assert rs.model_open(iri(0, 0, 0, 14.2), 14.175) is True
    assert rs.model_open(iri(0, 0, 0, 14.175), 14.175) is True
    assert rs.model_open(iri(0, 0, 0, 14.1), 14.175) is False
    assert rs.model_open(iri(0, 0, 0, None), 14.175) is None
    assert rs.model_open(voa(0, 0, 0, 1), 14.175) is True
    assert rs.model_open(voa(0, 0, 0, 0), 14.175) is False
    assert rs.model_open(voa(0, 0, 0, None), 14.175) is None
    # one IRI row (band 0) scores every band's evidence in its bin
    rows = rs.score_day([ev(1, 0, 5, 1, 0), ev(1, 0, 5, 0, 1, band=7), ev(2, 0, 5, 1, 0)],
                        [iri(1, 0, 5, 14.2), iri(2, 0, 5, 9.0)], BANDS)
    assert counts(one(rows, model="iri")) == (1, 1, 0, 0, 2, 0)
    assert counts(one(rows, model="iri", band=7)) == (0, 0, 1, 0, 1, 0)


def test_iri_corrected_is_never_scored():
    rows = rs.score_day([ev(1, 0, 5, 1, 0), ev(2, 0, 5, 0, 1)],
                        [iri(1, 0, 5, 30.0, model="iri_corrected"),
                         iri(2, 0, 5, 30.0, model="iri_corrected")], BANDS)
    assert not [r for r in rows if r["model"] == "iri_corrected"]
    assert rs.SCORED_MODELS == ("iri", "voacap", "p533")
    # IRI has no row of its own here: both bin-hours are no_model
    assert counts(one(rows, model="iri")) == (0, 0, 0, 0, 2, 2)
    assert rs.model_open(iri(1, 0, 5, 30.0, model="iri_corrected"), 14.175) is None


def test_a_source_meets_its_own_kind():                  # psk evidence vs kind 'psk', not 'wspr'
    rows = rs.score_day([ev(1, 0, 5, 1, 0, source="psk"), ev(2, 0, 5, 1, 0, source="psk"),
                         ev(1, 0, 5, 0, 1, source="msk144")],
                        [voa(1, 0, 5, 0, kind="wspr"), voa(1, 0, 5, 1, kind="psk"),
                         voa(2, 0, 5, 0, kind="wspr"), voa(2, 0, 5, 1, kind="psk")], BANDS)
    assert counts(one(rows, source="psk")) == (2, 0, 0, 0, 2, 0)
    assert not [r for r in rows if r["source"] == "msk144"]    # meteor scatter: never scored
    assert not [r for r in rows if r["source"] == "wspr"]


def test_evidence_without_a_model_value_is_no_model():
    rows = rs.score_day([ev(1, 0, 5, 1, 0), ev(2, 0, 5, 0, 1), ev(3, 0, 5, 1, 0)],
                        [voa(1, 0, 5, None), voa(3, 0, 5, 1), iri(2, 0, 5, None)], BANDS)
    # hour 1: open None; hour 2: no voacap row at all; hour 3: agreed
    assert counts(one(rows)) == (1, 0, 0, 0, 3, 2)
    assert counts(one(rows, model="iri")) == (0, 0, 0, 0, 3, 3)
    assert counts(one(rows, model="p533")) == (0, 0, 0, 0, 3, 3)


def test_unscored_paths_stay_out():                      # heard_scored = missed_scored = 0
    rows = rs.score_day([ev(1, 0, 1, 0, 0), ev(2, 0, 1, 0, 0), ev(3, 0, 5, 1, 0)],
                        [voa(1, 0, 1, 1), voa(2, 0, 1, 0), voa(3, 0, 5, 1)], BANDS)
    assert counts(one(rows)) == (1, 0, 0, 0, 1, 0)
    assert rs.score_day([ev(1, 0, 1, 0, 0)], [voa(1, 0, 1, 1)], BANDS) == []
    # a band outside the scored bands (6 m) stays out too
    assert rs.score_day([ev(1, 0, 5, 1, 0, band=50)], [iri(1, 0, 5, 60.0)], BANDS) == []


def test_pooled_row_sums_the_sources():
    rows = rs.score_day([ev(1, 0, 5, 1, 0, source="wspr"), ev(2, 0, 5, 0, 1, source="wspr"),
                         ev(1, 0, 5, 1, 1, source="psk")],
                        [voa(1, 0, 5, 1, kind="wspr"), voa(2, 0, 5, 1, kind="wspr"),
                         voa(1, 0, 5, 0, kind="psk")], BANDS)
    assert counts(one(rows, source="wspr")) == (1, 0, 1, 0, 2, 0)
    assert counts(one(rows, source="psk")) == (0, 1, 0, 1, 1, 0)
    assert counts(one(rows, source="all")) == (1, 1, 1, 1, 3, 0)
    for r in rows:
        assert r["day"] == "2026-12-01" and r["open_threshold"] == OPEN_RELIABILITY
        assert set(r) == {c for c, _ in publish.SCHEMAS["reach_score_daily"]} - {"built_at_utc"}


def test_score_table_schema():
    s = publish.SCHEMAS["reach_score_daily"]
    assert [c for c, _ in s] == ["day", "station", "band", "model", "source", "agreed",
                                 "too_pessimistic", "too_optimistic", "both_heard_and_missed",
                                 "bins_with_evidence", "no_model", "open_threshold",
                                 "built_at_utc"]
    t = dict(s)
    assert t["day"] == "Date" and t["band"] == "UInt8" and t["agreed"] == "UInt32"
    assert t["no_model"] == "UInt32" and t["open_threshold"] == "Float32"
    assert publish.HISTORY_TIME_COLUMN["reach_score_daily"] == "day"
    assert "reach_score_daily" not in publish.ALL_TABLES
    assert BAND_FREQ_MHZ[14] == 14.175


class DayCh:
    """A public host for replace_days: records SQL, says the stage holds what was inserted."""

    def __init__(self):
        self.sql = []
        self.pids = set()

    def run(self, sql, data=None):
        self.sql.append((sql, data))
        if "INSERT INTO" in sql and data:
            self.pids.add("20261201")
        if "SELECT DISTINCT _partition_id" in sql:
            return "".join(p + "\n" for p in self.pids) if "__stage" in sql else ""
        return ""


def test_rescoring_a_day_replaces_it():
    rows1 = rs.score_day([ev(1, 0, 5, 1, 0), ev(2, 0, 5, 0, 1)],
                         [voa(1, 0, 5, 1), voa(2, 0, 5, 1)], BANDS)
    rows2 = rs.score_day([ev(1, 0, 5, 1, 0)], [voa(1, 0, 5, 0)], BANDS)
    ch = DayCh()
    for rows in (rows1, rows2):
        for r in rows:
            r["built_at_utc"] = DAY + 86400 + 60
        publish.replace_days(ch, "reach_score_daily", rows, [DAY], now=DAY + 86400 + 60)
    sql = [s for s, _ in ch.sql]
    assert sql.count("ALTER TABLE sigmondb_public.reach_score_daily REPLACE PARTITION ID "
                     "'20261201' FROM sigmondb_public.reach_score_daily__stage") == 2
    inserts = [d for s, d in ch.sql if "JSONEachRow" in s]
    assert len(inserts) == 2
    assert inserts[1].count("\n") == len(rows2) == 6      # 3 models x (wspr, all)
    create = [s for s in sql if s.startswith("CREATE TABLE IF NOT EXISTS")][0]
    assert "PARTITION BY day" in create and "`day` Date" in create
    retention = [s for s in sql if "SELECT DISTINCT _partition_id FROM "
                 "sigmondb_public.reach_score_daily WHERE" in s][0]
    assert "day < toDate(" in retention


# --- the job --------------------------------------------------------------------------------

class ScoreCh:
    """A public host that serves one day's evidence and model rows (TSV) to the scorer."""
    log = []
    have = {}          # host -> days (YYYY-MM-DD) already in reach_score_daily
    evidence = ""
    iri = ""
    models = ""
    monthly = True     # sigmondb_public.reach_prediction_monthly exists

    def __init__(self, base, user, password, timeout=0, urlopen=None):
        self.base = base

    def scrub(self, t):
        return t

    def run(self, sql, data=None):
        ScoreCh.log.append((self.base, sql))
        if sql == "EXISTS TABLE sigmondb_public.reach_prediction_monthly":
            return "1\n" if ScoreCh.monthly else "0\n"
        if sql.startswith("EXISTS"):
            return "1\n"
        if "reach:score_have" in sql:
            return "".join("%s\n" % d for d in ScoreCh.have.get(self.base, ()))
        if "reach:score_evidence" in sql:     # the day's evidence: the fixture's, moved to it
            import re
            shift = int(re.search(r"hour_utc >= toDateTime\((\d+)\)", sql).group(1)) - DAY
            return "".join("%d\t%s\n" % (int(ln.split("\t", 1)[0]) + shift, ln.split("\t", 1)[1])
                           for ln in ScoreCh.evidence.splitlines() if ln)
        if "reach:score_iri" in sql:
            return ScoreCh.iri
        if "reach:score_model" in sql:
            return ScoreCh.models
        return ""


@pytest.fixture
def score_fake(monkeypatch):
    ScoreCh.log, ScoreCh.have = [], {}
    ScoreCh.evidence = "%d\tT1\twspr\t14\t0\t5\t1\t0\n%d\tT1\twspr\t14\t0\t5\t0\t1\n" % (
        DAY + H, DAY + 2 * H)
    # reach_prediction_monthly rows: station, model, kind, band, utc_hour, bins, open
    ScoreCh.models = "T1\tvoacap\twspr\t14\t1\t0\t5\t1\nT1\tvoacap\twspr\t14\t2\t0\t5\t1\n"
    ScoreCh.monthly = True
    ScoreCh.iri = "%d\tT1\t0\t5\t20.0\n" % (DAY + H)
    monkeypatch.setattr(publish, "ChHttp", ScoreCh)
    written = []

    def replace_days(ch, t, rows, days, **k):
        written.append((ch.base, t, list(days), k.get("rebuilt"), rows))
        return len(rows)
    monkeypatch.setattr(publish, "replace_days", replace_days)
    monkeypatch.setattr(publish, "replace_table", lambda ch, t, rows, **k: len(rows))
    from sigmondb import reach_evidence as ev_mod
    monkeypatch.setattr(ev_mod, "wspr_paths", lambda src, h, roster, out=print: [])
    monkeypatch.setattr(ev_mod, "psk_paths", lambda src, h, roster, out=print: [])
    monkeypatch.setattr(ev_mod, "hfdl_paths", lambda src, h, roster, out=print, gs_pos=None: [])
    return written


STN = rj.reach.Station("T1", "EN34aa", 44.5, -93.0, "T1", "", ())


def test_no_run_before_six_utc_scores_yesterday(score_fake):
    for h in range(6):                   # 00:40Z .. 05:40Z: yesterday's evidence still moves
        assert rj.run(object(), ["h1"], "u", "p", now=DAY + 86400 + h * H + 40 * 60,
                      out=lambda s: None, roster=[STN]) == []
    assert not [w for w in score_fake if w[1] == rs.SCORE_TABLE]
    assert not [s for _, s in ScoreCh.log if "reach:score" in s]


def test_first_run_at_or_after_six_utc_scores_yesterday_and_says_so(score_fake):
    lines = []
    now = DAY + 86400 + 6 * H + 40 * 60  # 2026-12-02 06:40Z
    assert rj.run(object(), ["h1", "h2"], "u", "p", now=now, out=lines.append,
                  roster=[STN]) == []
    sc = [w for w in score_fake if w[1] == rs.SCORE_TABLE]
    assert [(w[0], w[2], w[3]) for w in sc] == [("h1", [DAY], None), ("h2", [DAY], None)]
    rows = sc[0][4]
    assert counts(one(rows)) == (1, 0, 1, 0, 2, 0)
    assert counts(one(rows, model="iri")) == (1, 0, 0, 0, 2, 1)
    assert all(r["built_at_utc"] == now for r in rows)
    assert [ln for ln in lines if ln.startswith("reach_score_daily 2026-12-01: scored")]
    # the scorer's reads run after the hourly writes, so yesterday's last hours are in
    order = [s for _, s in ScoreCh.log]
    assert any("reach:score_evidence" in s for s in order)


def test_model_reads_take_only_the_rows_score_day_uses(score_fake):
    ch = ScoreCh("h1", "u", "p")
    ev_rows, models = rj.read_score_day(ch, DAY)
    sql = [s for _, s in ScoreCh.log]
    q_iri = [s for s in sql if "reach:score_iri" in s][0]
    q_mod = [s for s in sql if "reach:score_model" in s][0]
    assert "model = 'iri'" in q_iri
    assert ("(station, hour_utc, bearing_bin, dist_bin) IN (SELECT station, hour_utc, "
            "bearing_bin, dist_bin FROM sigmondb_public.reach_evidence_hourly WHERE") in q_iri
    # VOACAP and P.533 from the public monthly table, by the day's month and each hour's UTC
    # hour, narrowed to the evidence's own bin-hours, band and kind
    assert "FROM sigmondb_public.reach_prediction_monthly WHERE month = toDate('2026-12-01')" \
        in q_mod
    assert "model IN ('voacap', 'p533')" in q_mod
    assert ("(station, utc_hour, bearing_bin, dist_bin, band, kind) IN (SELECT station, "
            "toHour(hour_utc), bearing_bin, dist_bin, band, source FROM "
            "sigmondb_public.reach_evidence_hourly WHERE") in q_mod
    assert "reach_model_hourly" not in q_mod and "FINAL" not in q_mod
    for q in (q_iri, q_mod):
        assert "(heard_scored > 0 OR missed_scored > 0)" in q
        assert "source IN ('wspr', 'psk', 'hfdl')" in q
    assert "SELECT toUInt32(hour_utc), station, bearing_bin, dist_bin, muf_mhz FROM" in q_iri
    assert ("SELECT station, model, kind, band, utc_hour, bearing_bin, dist_bin, open "
            "FROM") in q_mod
    assert len(ev_rows) == 2
    assert models[0] == {"hour_utc": DAY + H, "station": "T1", "model": "iri", "kind": "any",
                         "band": 0, "bearing_bin": 0, "dist_bin": 5, "muf_mhz": 20.0,
                         "open": None}
    assert models[1] == {"hour_utc": DAY + H, "station": "T1", "model": "voacap",
                         "kind": "wspr", "band": 14, "bearing_bin": 0, "dist_bin": 5,
                         "muf_mhz": None, "open": 1}
    assert [m["hour_utc"] for m in models[1:]] == [DAY + H, DAY + 2 * H]
    assert [m["open"] for m in models[1:]] == [1, 1]


def test_no_monthly_table_yet_is_no_model_not_a_failure(score_fake):
    """M6: before view-from-here-predict first publishes, the scorer finds no monthly table:
    VOACAP and P.533 score no_model, nothing fails, and the table is never queried."""
    ScoreCh.monthly = False
    lines = []
    now = DAY + 86400 + 6 * H + 40 * 60
    assert rj.run(object(), ["h1"], "u", "p", now=now, out=lines.append, roster=[STN]) == []
    assert not [s for _, s in ScoreCh.log if "reach:score_model" in s]
    rows = [w for w in score_fake if w[1] == rs.SCORE_TABLE][0][4]
    assert counts(one(rows)) == (0, 0, 0, 0, 2, 2)
    assert not [ln for ln in lines if "FAILED" in ln]


def test_rescoring_past_days_of_a_filled_month_scores_voacap_and_p533(score_fake):
    """C1.6: the monthly rows serve every day of their month, so a rescore of past days meets
    VOACAP and P.533 as the first scoring did; the hour of each day comes from utc_hour."""
    ScoreCh.models += "T1\tp533\twspr\t14\t1\t0\t5\t0\nT1\tp533\twspr\t14\t2\t0\t5\t\\N\n"
    now = DAY + 10 * 86400 + 7 * H       # 2026-12-11: rescore 12-01 and 12-02
    assert rj.run(object(), ["h1"], "u", "p", now=now, out=lambda s: None, roster=[STN],
                  rescore_since=DAY) == []
    sc = [w for w in score_fake if w[1] == rs.SCORE_TABLE]
    assert [w[2] for w in sc][:2] == [[DAY], [DAY + 86400]]
    for w in sc[:2]:
        rows = w[4]
        assert counts(one(rows)) == (1, 0, 1, 0, 2, 0)                 # voacap: open both
        assert counts(one(rows, model="p533")) == (0, 1, 0, 0, 2, 1)   # closed; then null
    q = [s for _, s in ScoreCh.log if "reach:score_model" in s]
    assert "month = toDate('2026-12-01')" in q[0]
    assert "hour_utc >= toDateTime(%d)" % (DAY + 86400) in q[1]


def test_rescoring_a_day_without_scored_evidence_drops_its_rows(score_fake):
    ScoreCh.evidence = ""
    lines = []
    now = DAY + 86400 + 5 * H
    assert rj.run(object(), ["h1", "h2"], "u", "p", now=now, out=lines.append, roster=[STN],
                  rescore_since=DAY) == []
    sc = [w for w in score_fake if w[1] == rs.SCORE_TABLE]
    assert [(w[0], w[2], w[4]) for w in sc] == [("h1", [DAY], []), ("h2", [DAY], [])]
    assert "reach_score_daily 2026-12-01: no scored evidence, the day's rows dropped" in lines
    ch = DayCh()
    REAL_REPLACE_DAYS(ch, "reach_score_daily", [], [DAY], now=now)
    assert ("ALTER TABLE sigmondb_public.reach_score_daily DROP PARTITION ID '20261201'"
            in [q for q, _ in ch.sql])


def test_a_later_run_finds_yesterday_scored_and_leaves_it(score_fake):
    ScoreCh.have = {"h1": ["2026-12-01"], "h2": ["2026-12-01"]}
    lines = []
    now = DAY + 86400 + 7 * H + 40 * 60
    assert rj.run(object(), ["h1", "h2"], "u", "p", now=now, out=lines.append,
                  roster=[STN]) == []
    assert not [w for w in score_fake if w[1] == rs.SCORE_TABLE]
    assert not [s for _, s in ScoreCh.log if "reach:score_evidence" in s]
    assert not [ln for ln in lines if "scored" in ln]


def test_rescore_since_scores_each_day_to_yesterday_and_builds_no_hours(score_fake):
    ScoreCh.have = {"h1": ["2026-12-01"]}
    lines = []
    now = DAY + 2 * 86400 + 5 * H        # 2026-12-03 05:00Z: yesterday is 12-02
    assert rj.run(object(), ["h1"], "u", "p", now=now, out=lines.append, roster=[STN],
                  rescore_since=DAY - 86400) == []
    sc = [w for w in score_fake if w[1] == rs.SCORE_TABLE]
    assert [w[2] for w in sc] == [[DAY - 86400], [DAY], [DAY + 86400]]
    assert not [w for w in score_fake if w[1] != rs.SCORE_TABLE]
    assert len([ln for ln in lines if ": scored" in ln]) == 3


def test_cli_rescore_needs_since(monkeypatch, capsys):
    for k, v in (("CH_PUB_USER", "u"), ("CH_PUB_PASSWORD", "p"), ("CH_PUB_HOSTS", "h1")):
        monkeypatch.setenv(k, v)
    assert cli.main(["view-from-here", "--rescore"]) == 2
    assert "--since" in capsys.readouterr().err


def test_export_takes_the_scorecard_by_its_date_column():
    from sigmondb import export
    assert "reach_score_daily" in export.JOB_TABLES
    q = export.history_sql("reach_score_daily", DAY)
    assert "WHERE day = toDate('2026-12-01')" in q
    st = export.history_state_sql("reach_score_daily", DAY)
    assert "toUInt32(toDateTime(min(day), 'UTC'))" in st
    assert "uniqExact(toStartOfHour(toDateTime(day, 'UTC')))" in st
    assert export.table_lag_h("reach_score_daily") == 10     # 06:40 + 1 h + three retries
    assert export.table_settle_h("reach_score_daily") == 10
