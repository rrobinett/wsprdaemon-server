"""The hourly "view from here" job: sigmondb view-from-here.

Per completed hour and per SigMonD station (sigmondb/seed/reach_stations.toml) it writes, to
sigmondb_public on every host in CH_PUB_HOSTS:

  reach_evidence_hourly  what the station heard and provably missed, binned by bearing and
                         distance (reach_evidence.EVIDENCE_COLUMNS), from WSPR, FT8/FT4 and HFDL.
  reach_model_hourly     IRI's MUF over the same bins, plain and corrected by the cells' floors
                         and ceilings, plus the hour's VOACAP and P.533 rows copied from the
                         monthly cache reach_prediction_monthly (reach_model.MODEL_COLUMNS).
                         A cache read that fails is logged once and counts as no cache.
  reach_stations         the roster, replaced whole each run.

The spots come from wd30's own ClickHouse (iono_cells.SourceCh, admin credentials from --conf).
IRI's foF2 and hmF2 per cell come from iono_model_hourly, the evidence bracket from
iono_cell_hourly, both read on the first public host that answers.  An hour without
iono_model_hourly rows gets its evidence and no model rows; the run says so and goes on.

HOURS.  iono_cells.plan_hours: the last 6 completed hours; the 03 UTC run rebuilds yesterday
too; `since` rebuilds every hour from its UTC day on.  Each touched UTC day goes in whole
(publish.replace_days with rebuilt=): ClickHouse copies its other hours from the live table
into the stage, so the job never reads them back.  A failed source read for a day writes
nothing for that day; the other days still write.

FAILED READS.  The HFDL ground-station positions come from sigmondb_public.transmitters, tried
on each public host in turn; when none answers, the run aborts with nothing written, because
evidence written without HFDL would replace the day whole and wipe the HFDL rows already there.
IRI is read the same way, host by host; one host failing while another answers is no failure.
When none answers, reach_model_hourly is left alone (its stored rows stay) and the run records
one failure; that differs from an hour the model simply lacks, which logs "no IRI for <hour>".

THE SCORECARD (reach_score.py, reach_score_daily).  After the hours are written, each run asks
every public host whether reach_score_daily holds yesterday (UTC).  The first run at or after
SCORE_FROM_H (06:00 UTC) finds it absent on some host and scores it: the 03 UTC run rebuilds
yesterday whole and late uploads land until the 05 UTC run, so by 06:00 yesterday's evidence no
longer changes.  It reads yesterday's scored evidence and the model rows those bin-hours meet
(read_score_day) from the first host that answers, and writes the day whole to every host
(replace_days by day), with one line.  Later runs find it present and do nothing.  A run with
any failure scores nothing and says so; the next run finds the day still absent and tries
again.  A day with no scored evidence writes no rows: its partition is dropped, so a rescore
leaves no stale score; the next runs of that day find it absent and try again.
rescore_since (cli --rescore --since) builds no hours and scores every day from that one to
yesterday, present or not.
"""
import time

from sigmondb import iono_cells as ic
from sigmondb import publish
from sigmondb import ddl, reach, reach_evidence as ev, reach_model as rm
from sigmondb import reach_score as rs
from sigmondb.reach_predict import BAND_FREQ_MHZ, OPEN_RELIABILITY

EVIDENCE_TABLE = "reach_evidence_hourly"
MODEL_TABLE = "reach_model_hourly"
STATIONS_TABLE = "reach_stations"
DATABASE = publish.DATABASE
STATIONS_SCHEMA = [
    ("station", "String"), ("name", "String"), ("grid6", "String"), ("lat", "Float32"),
    ("lon", "Float32"), ("sources", "Array(String)"), ("built_at_utc", "DateTime('UTC')")]


def _day_of(t):
    return ic._day_of(t)


def _stamp(hour):
    return time.strftime("%Y-%m-%dT%H:%MZ", time.gmtime(int(hour)))


def station_rows(roster, built_at):
    """reach_stations: one row per station; `name` is the station's name (the roster holds no
    separate display name); `sources` the sources it has a receiver name for."""
    out = []
    for s in roster:
        src = [n for n, v in (("wspr", s.wspr_rx), ("psk", s.psk_rx),
                              ("hfdl", s.hfdl_reporters)) if v]
        out.append({"station": s.station, "name": s.station, "grid6": s.grid6,
                    "lat": float(s.lat), "lon": float(s.lon), "sources": src,
                    "built_at_utc": int(built_at)})
    return out


def evidence_rows(src, hour, roster, gs_pos, built_at, out=print):
    """The hour's evidence rows, in the table's column order and types."""
    paths = (ev.wspr_paths(src, hour, roster, out) + ev.psk_paths(src, hour, roster, out)
             + ev.hfdl_paths(src, hour, roster, out, gs_pos=gs_pos))
    rows = []
    for r in ev.bin_paths(paths, roster):
        r = dict(r)
        r["snr_best"] = None if r["snr_best"] is None else int(round(r["snr_best"]))
        r["snr_med"] = None if r["snr_med"] is None else float(r["snr_med"])
        r["hour_utc"] = int(hour)
        r["built_at_utc"] = int(built_at)
        rows.append(r)
    return rows


class ReadError(Exception):
    """A host could not give the model or the positions."""


def read_gs_positions(ch):
    """{gs_id: (lat, lon)} of the HFDL ground stations, from one public host."""
    text = ch.run("/* reach:gs_positions */ SELECT toUInt32OrZero(substring(tx_id, 6)), lat, lon "
                  "FROM %s.transmitters WHERE startsWith(tx_id, 'hfdl:') AND lat IS NOT NULL "
                  "AND lon IS NOT NULL FORMAT TSV" % DATABASE)
    out = {}
    for line in text.splitlines():
        f = line.split("\t")
        if len(f) == 3:
            out[int(f[0])] = (float(f[1]), float(f[2]))
    return out


def _num(x):
    return None if x == "\\N" or x == "" else float(x)


def read_iri(ch, a, b):
    """({hour: {cell: (foF2, hmF2)}}, {hour: [{cell, floor_p90_mhz, ceiling_p10_mhz}]}) of the
    hours of [a, b), from one public host.  Raises ReadError when iono_model_hourly is absent
    (the caller then leaves the stored model rows alone); an absent iono_cell_hourly gives an
    empty cell dict (the plain MUF only)."""
    grids, cells = {}, {}
    if ch.run("EXISTS TABLE %s.iono_model_hourly" % DATABASE).strip() != "1":
        raise ReadError("iono_model_hourly does not exist on this host")
    text = ch.run("/* reach:model */ SELECT toUInt32(hour_utc), cell_lat, cell_lon, fof2_mhz, "
                  "hmf2_km FROM %s.iono_model_hourly WHERE hour_utc >= %d AND hour_utc < %d "
                  "FORMAT TSV" % (DATABASE, int(a), int(b)))
    for line in text.splitlines():
        f = line.split("\t")
        if len(f) == 5:
            grids.setdefault(int(f[0]), {})[ic.cell_of(float(f[1]), float(f[2]))] = (
                _num(f[3]), _num(f[4]))
    if ch.run("EXISTS TABLE %s.iono_cell_hourly" % DATABASE).strip() == "1":
        text = ch.run("/* reach:cells */ SELECT toUInt32(hour_utc), cell_lat, cell_lon, "
                      "floor_p90_mhz, ceiling_p10_mhz FROM %s.iono_cell_hourly WHERE "
                      "hour_utc >= %d AND hour_utc < %d FORMAT TSV" % (DATABASE, int(a), int(b)))
        for line in text.splitlines():
            f = line.split("\t")
            if len(f) == 5:
                cells.setdefault(int(f[0]), []).append(
                    {"cell": ic.cell_of(float(f[1]), float(f[2])),
                     "floor_p90_mhz": _num(f[3]), "ceiling_p10_mhz": _num(f[4])})
    return grids, cells


def model_rows_for_hour(roster, grid, cell_rows, hour, built_at):
    """{station: rows} for the hour; a station's list is empty when the hour has no model."""
    bracket = rm.lead_bracket(cell_rows)

    def fof2_at(cell):
        v = grid.get(cell)
        return None if v is None else v[0]

    def hmf2_at(cell):
        v = grid.get(cell)
        return None if v is None else v[1]
    out = {}
    for s in roster:
        rows = rm.model_rows(s, fof2_at, hmf2_at, bracket) if grid else []
        for r in rows:
            r["hour_utc"] = int(hour)
            r["built_at_utc"] = int(built_at)
            for k in ("muf_mhz", "reliability", "luf_mhz"):
                if r[k] is not None:
                    r[k] = float(r[k])
        out[s.station] = rows
    return out


def cached_model_rows(ch, roster, hour):
    """The VOACAP and P.533 rows of the hour's UTC month and UTC hour, from the monthly
    prediction cache (reach_prediction_monthly, read FINAL so a refilled set never doubles),
    in reach_model.MODEL_COLUMNS order.  `kind` is the cache's source name.  `open` is 1 at
    reliability >= OPEN_RELIABILITY, else 0, and None when reliability is None: missing is
    never closed.  An hour of a month without cache gives []; a failed read raises."""
    t = time.gmtime(int(hour))
    names = ", ".join(ev._q(s.station) for s in roster)
    text = ch.run("/* reach:cache */ SELECT station, model, kind, band, bearing_bin, dist_bin, "
                  "muf_mhz, reliability, luf_mhz FROM %s.reach_prediction_monthly FINAL "
                  "WHERE month = '%04d-%02d-01' AND utc_hour = %d AND station IN (%s) "
                  "FORMAT TSV" % (ddl.DATABASE, t.tm_year, t.tm_mon, t.tm_hour, names))
    rows = []
    for line in text.splitlines():
        f = line.split("\t")
        if len(f) != 9:
            continue
        rel = _num(f[7])
        rows.append({"station": f[0], "model": f[1], "kind": f[2], "band": int(f[3]),
                     "bearing_bin": int(f[4]), "dist_bin": int(f[5]), "muf_mhz": _num(f[6]),
                     "open": None if rel is None else int(rel >= OPEN_RELIABILITY),
                     "reliability": rel, "luf_mhz": _num(f[8])})
    return rows


_SCORE_SOURCES = ", ".join("'%s'" % s for s in rs.SCORED_SOURCES)


def _score_where(day):
    return ("hour_utc >= toDateTime(%d) AND hour_utc < toDateTime(%d) AND source IN (%s) AND "
            "(heard_scored > 0 OR missed_scored > 0)" % (int(day), int(day) + 86400,
                                                          _SCORE_SOURCES))


SCORE_FROM_H = 6


def read_score_day(ch, day):
    """(evidence, models) of the UTC day starting at unix `day`, from one public host: the
    scored evidence rows (heard_scored or missed_scored above 0, sources reach_score scores),
    and only the model rows score_day uses: IRI's at the evidence's (station, hour, bearing
    bin, distance bin), and VOACAP's and P.533's at the same bin-hour on the evidence's own
    band with kind equal to its source."""
    text = ch.run("/* reach:score_evidence */ SELECT toUInt32(hour_utc), station, source, band, "
                  "bearing_bin, dist_bin, heard_scored, missed_scored FROM %s.%s WHERE %s "
                  "FORMAT TSV" % (DATABASE, EVIDENCE_TABLE, _score_where(day)))
    evidence = []
    for line in text.splitlines():
        f = line.split("\t")
        if len(f) == 8:
            evidence.append({"hour_utc": int(f[0]), "station": f[1], "source": f[2],
                             "band": int(f[3]), "bearing_bin": int(f[4]),
                             "dist_bin": int(f[5]), "heard_scored": int(f[6]),
                             "missed_scored": int(f[7])})
    models = []
    if not evidence:
        return evidence, models
    window = "hour_utc >= toDateTime(%d) AND hour_utc < toDateTime(%d)" % (
        int(day), int(day) + 86400)
    text = ch.run(
        "/* reach:score_iri */ SELECT toUInt32(hour_utc), station, bearing_bin, dist_bin, "
        "muf_mhz FROM %s.%s WHERE %s AND model = 'iri' AND (station, hour_utc, bearing_bin, "
        "dist_bin) IN (SELECT station, hour_utc, bearing_bin, dist_bin FROM %s.%s WHERE %s) "
        "FORMAT TSV" % (DATABASE, MODEL_TABLE, window, DATABASE, EVIDENCE_TABLE,
                        _score_where(day)))
    for line in text.splitlines():
        f = line.split("\t")
        if len(f) == 5:
            models.append({"hour_utc": int(f[0]), "station": f[1], "model": "iri",
                           "kind": "any", "band": 0, "bearing_bin": int(f[2]),
                           "dist_bin": int(f[3]), "muf_mhz": _num(f[4]), "open": None})
    text = ch.run(
        "/* reach:score_model */ SELECT toUInt32(hour_utc), station, model, kind, band, "
        "bearing_bin, dist_bin, open FROM %s.%s WHERE %s AND model IN ('voacap', 'p533') AND "
        "(station, hour_utc, bearing_bin, dist_bin, band, kind) IN (SELECT station, hour_utc, "
        "bearing_bin, dist_bin, band, source FROM %s.%s WHERE %s) FORMAT TSV" % (
            DATABASE, MODEL_TABLE, window, DATABASE, EVIDENCE_TABLE, _score_where(day)))
    for line in text.splitlines():
        f = line.split("\t")
        if len(f) == 8:
            models.append({"hour_utc": int(f[0]), "station": f[1], "model": f[2],
                           "kind": f[3], "band": int(f[4]), "bearing_bin": int(f[5]),
                           "dist_bin": int(f[6]), "muf_mhz": None,
                           "open": None if _num(f[7]) is None else int(f[7])})
    return evidence, models


def scored_days(ch, days):
    """The days (YYYY-MM-DD) among `days` (unix day starts) that reach_score_daily holds on
    one host; empty when the table does not exist there."""
    if ch.run("EXISTS TABLE %s.%s" % (DATABASE, rs.SCORE_TABLE)).strip() != "1":
        return set()
    text = ch.run("/* reach:score_have */ SELECT DISTINCT toString(day) FROM %s.%s WHERE day IN "
                  "(%s) FORMAT TSV" % (DATABASE, rs.SCORE_TABLE, ", ".join(
                      "'%s'" % _day_of(d).isoformat() for d in days)))
    return {x.strip() for x in text.splitlines() if x.strip()}


def _first_answer(chs, what, fn, out):
    """fn(ch) on each public host in turn; (result, True) from the first that answers.  A host
    that fails is logged, not counted: the caller fails only when none answers."""
    for host, ch in chs:
        try:
            return fn(ch), True
        except Exception as e:
            out("%s %s: read FAILED: %s" % (host, what, ch.scrub(
                str(e) if isinstance(e, (publish.PublishError, ReadError))
                else "%s: %s" % (type(e).__name__, e))))
    return None, False


def score_days(chs, days, built_at, now, fails, dry_run=False, out=print,
               retention_days=publish.HISTORY_RETENTION_DAYS):
    """Score each UTC day in `days` (unix day starts) and write it whole to every host.
    Appends failures to `fails`."""
    for day in days:
        stamp = _day_of(day).isoformat()
        got, ok = _first_answer(chs, "%s %s" % (rs.SCORE_TABLE, stamp),
                                lambda ch: read_score_day(ch, day), out)
        if not ok:
            fails.append(("source", "%s %s" % (rs.SCORE_TABLE, stamp), "no public host answered"))
            out("%s %s: read FAILED on every host, not scored" % (rs.SCORE_TABLE, stamp))
            continue
        evidence, models = got
        rows = rs.score_day(evidence, models, BAND_FREQ_MHZ)
        for r in rows:
            r["built_at_utc"] = int(built_at)
        if not rows:
            out("%s %s: no scored evidence, the day's rows dropped%s" % (
                rs.SCORE_TABLE, stamp, " (dry run, not written)" if dry_run else ""))
        else:
            out("%s %s: scored %d evidence bin-hours, %d model rows: %d rows%s" % (
                rs.SCORE_TABLE, stamp, len(evidence), len(models), len(rows),
                " (dry run, not written)" if dry_run else ""))
        if dry_run:
            continue
        for host, ch in chs:
            try:
                n = publish.replace_days(ch, rs.SCORE_TABLE, rows, [day],
                                         retention_days=retention_days, now=now,
                                         database=DATABASE)
                out("%s %s %s: %d rows" % (host, rs.SCORE_TABLE, stamp, n))
            except Exception as e:
                msg = ch.scrub(str(e) if isinstance(e, publish.PublishError)
                               else "%s: %s" % (type(e).__name__, e))
                fails.append((host, rs.SCORE_TABLE, msg))
                out("%s %s: FAILED: %s" % (host, rs.SCORE_TABLE, msg))


def _score_yesterday(chs, until, built_at, now, fails, out, retention_days):
    """At the first run at or after SCORE_FROM_H UTC (yesterday absent on some host), score
    yesterday."""
    if int(now) - until // 86400 * 86400 < SCORE_FROM_H * 3600:
        return
    y = until // 86400 * 86400 - 86400
    stamp = _day_of(y).isoformat()
    for host, ch in chs:
        try:
            if stamp not in scored_days(ch, [y]):
                break
        except Exception:
            break
    else:
        return
    if fails:
        out("%s %s: not scored, this run failed; the next run tries again" % (
            rs.SCORE_TABLE, stamp))
        return
    score_days(chs, [y], built_at, now, fails, out=out, retention_days=retention_days)


def run(src, hosts, user, password, now=None, since=None, dry_run=False, out=print,
        timeout=120.0, urlopen=None, roster=None,
        retention_days=publish.HISTORY_RETENTION_DAYS, rescore_since=None):
    """One run.  Returns the failures as (host or 'source', table or day, message).
    rescore_since (unix, a UTC day): build no hours; score each day from it to yesterday."""
    now = publish.now_utc() if now is None else now
    built_at = int(now)
    if rescore_since is not None:
        chs = [(h, publish.ChHttp(h, user, password, timeout=timeout, urlopen=urlopen))
               for h in hosts]
        fails = []
        yesterday = int(now) // 86400 * 86400 - 86400
        days = list(range(int(rescore_since) // 86400 * 86400, yesterday + 1, 86400))
        if not days:
            out("view-from-here: --since is after yesterday, nothing to rescore")
        score_days(chs, days, built_at, now, fails, dry_run=dry_run, out=out,
                   retention_days=retention_days)
        return fails
    roster = reach.load_roster() if roster is None else roster
    hours, until = ic.plan_hours(now, since)
    if not hours:
        out("view-from-here: no completed hour to build")
        return []
    chs = [(h, publish.ChHttp(h, user, password, timeout=timeout, urlopen=urlopen))
           for h in hosts]
    fails = []

    def host_failed(host, ch, what, e):
        msg = ch.scrub(str(e) if isinstance(e, publish.PublishError)
                       else "%s: %s" % (type(e).__name__, e))
        fails.append((host, what, msg))
        out("%s %s: FAILED: %s" % (host, what, msg))

    def first_answer(what, fn):
        return _first_answer(chs, what, fn, out)

    gs_pos, ok = first_answer("transmitters (HFDL ground stations)", read_gs_positions)
    if not ok:
        msg = "no public host answered"
        out("HFDL ground stations: read FAILED on every host, nothing written")
        return [("source", "gs_positions", msg)]
    iri, iri_ok = first_answer("iono_model_hourly", lambda ch: read_iri(ch, min(hours), until))
    grids, cells = iri if iri_ok else ({}, {})
    if not iri_ok:
        out("IRI read FAILED on every host: %s not written, its stored rows stay" % MODEL_TABLE)
        fails.append(("source", "iono_model_hourly", "no public host answered"))
    seen_lines = set()
    cache_failed = []

    def cache_rows(h):
        """The hour's cached VOACAP and P.533 rows; a failed read counts as no cache, said once."""
        try:
            rows = cached_model_rows(src, roster, h)
        except Exception as e:
            if not cache_failed:
                cache_failed.append(1)
                scrub = getattr(src, "scrub", str)
                out("reach_prediction_monthly: read FAILED, no VOACAP/P.533 rows where it "
                    "fails: %s" % scrub("%s: %s" % (type(e).__name__, e)))
            return []
        for r in rows:
            r["hour_utc"] = int(h)
            r["built_at_utc"] = int(built_at)
        return rows

    def ev_out(line):     # "<station> has no <field>" repeats every hour: once per run
        if line not in seen_lines:
            seen_lines.add(line)
            out(line)
    if not dry_run:
        srows = station_rows(roster, built_at)
        for host, ch in chs:
            try:
                n = publish.replace_table(ch, STATIONS_TABLE, srows, schema=STATIONS_SCHEMA,
                                          database=DATABASE)
                out("%s %s: %d rows" % (host, STATIONS_TABLE, n))
            except Exception as e:
                host_failed(host, ch, STATIONS_TABLE, e)
    rebuild = set(hours)
    for day in sorted({h // 86400 * 86400 for h in hours}):
        todo = sorted(h for h in rebuild if day <= h < day + 86400)
        keep = [h for h in range(day, min(day + 86400, until), 3600) if h not in rebuild]
        ev_rows, md_rows = [], []
        try:
            for h in todo:
                rows = evidence_rows(src, h, roster, gs_pos, built_at, ev_out)
                by_st = {}
                for r in rows:
                    by_st.setdefault(r["station"], []).append(r)
                mod = model_rows_for_hour(roster, grids.get(h, {}), cells.get(h, []), h,
                                          built_at)
                if iri_ok and not any(mod.values()):
                    out("no IRI for %s" % _stamp(h))
                cached = {}
                for r in cache_rows(h):
                    cached.setdefault(r["station"], []).append(r)
                for s in roster:
                    e, m = by_st.get(s.station, []), mod[s.station] + cached.get(s.station, [])
                    if dry_run:
                        out("%s %s: %d evidence rows (%d heard, %d missed), %d model rows" % (
                            _stamp(h), s.station, len(e), sum(r["heard"] for r in e),
                            sum(r["missed"] for r in e), len(m)))
                    md_rows += m
                ev_rows += rows
        except Exception as e:
            msg = src.scrub(str(e) if isinstance(e, publish.PublishError)
                            else "%s: %s" % (type(e).__name__, e))
            fails.append(("source", _day_of(day).isoformat(), msg))
            out("%s: source read FAILED, day not written: %s" % (_day_of(day), msg))
            continue
        if dry_run:
            continue
        tables = (EVIDENCE_TABLE, MODEL_TABLE) if iri_ok else (EVIDENCE_TABLE,)
        for host, ch in chs:
            for table, rows in ((EVIDENCE_TABLE, ev_rows), (MODEL_TABLE, md_rows)):
                if table not in tables:
                    continue
                try:      # the day's other hours stay as stored, copied inside ClickHouse
                    n = publish.replace_days(ch, table, rows, [day], rebuilt=todo,
                                             retention_days=retention_days, now=now,
                                             database=DATABASE)
                    out("%s %s %s: %d rows in %d h rebuilt, %d h kept as stored" % (
                        host, table, _day_of(day), n, len(todo), len(keep)))
                except Exception as e:
                    host_failed(host, ch, table, e)
    if not dry_run:
        _score_yesterday(chs, until, built_at, now, fails, out, retention_days)
    return fails
