"""The monthly prediction cache of "the view from here": sigmondb view-from-here-predict.

For each SigMonD station (sigmondb/seed/reach_stations.toml) and month it runs VOACAP (voacapl)
and ITU-R P.533 (ITURHFProp) for every UTC hour, and writes every bin's reliability per kind of
transmitter into the private table sigmondb.reach_prediction_monthly (ddl.py).

RUNS.  One program run per station-hour, at the reference set (reach_predict.REF_POWER_KW,
  REF_REQ_SNR_DBHZ).  Each kind's reliability comes from arithmetic on that run's SNR deciles:
  reach_predict.reliability for VOACAP, reliability_p533 for P.533, both shifted by
  offset_db(kind's power, kind's required SNR).  Rows exist only for each kind's own bands.
  VOACAP takes two decks per station-hour (amateur bands, HFDL bands: the FREQUENCY card holds
  11); P.533 takes one ITURHFProp process per far-end bin, all 13 bands.  The station sits at
  its grid-square centre, so stations sharing a grid square share one set of runs.

MISSING IS NEVER CLOSED.  A bin the program left out, or whose single ITURHFProp process died,
  gets a row with null muf_mhz and reliability.  luf_mhz is always null.

WHOLE OR NOT AT ALL.  A (station, month, model) is written only after all 24 hours ran.  The
  program fails the set when a VOACAP deck fails, or when P.533 loses more than 10 % of an
  hour's paths or 20 paths in a row: one log line, nothing written, and the next run finds it
  still missing.  A failed write leaves it missing too.  missing() counts a set's keys, so a
  set cut short in the database counts as missing; a month without the table is all missing.

SUNSPOT NUMBER.  NOAA SWPC's predicted number for the month (reach_predict.predicted_ssn).  A
  month without one, or a fetch that fails, writes nothing for that month: one log line.

LOAD.  At most `workers` (REACH_PREDICT_WORKERS, default 4) program processes at once, each at
  niceness 10 or lower priority.  No run starts, and no set is written, between :20 and :45 past
  an hour, when the hourly jobs run; a run started before :20 finishes.

MONTHS.  The current UTC month and, from the 25th, the next.

PUBLIC.  After each month's runs, publish_month copies the month's whole sets from the private
  cache to sigmondb_public.reach_prediction_monthly on every host in CH_PUB_HOSTS, a month in
  one swap (publish.replace_month): only the sets a host lacks or holds from an older build go
  up, and a host that failed catches up on the next run.  The public rows add `open`
  (reliability >= OPEN_RELIABILITY; null where reliability is null).  The private cache stays
  the job's working store: missing() reads it, and a failed publish never costs a re-run of
  the programs.  Both keep 13 months (the cache by TTL, the public table by dropping months).
  The page and the scorer read the public table by month and UTC hour.
"""
import datetime
import json
import os
import queue
import shutil
import subprocess
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import NamedTuple, Optional

from sigmondb import ddl, publish, reach, reach_predict as rp

TABLE = "reach_prediction_monthly"      # private sigmondb and public sigmondb_public alike
RETENTION_MONTHS = publish.MONTH_RETENTION
MODELS = ("voacap", "p533")
PROGRAM = {"voacap": "voacapl v0.7.7 c12a98b", "p533": "ITURHFProp v14.3 8201759"}
N_HOURS = 24
N_BINS = reach.N_BEARINGS * (len(reach.DIST_EDGES_KM) - 1)
ROWS_PER_SET = N_HOURS * sum(len(k.bands) for k in rp.KINDS.values()) * N_BINS
QUIET_FROM_MIN, QUIET_TO_MIN = 20, 45
DEFAULT_WORKERS = 4
DEFAULT_MODELS_DIR = "/home/wsprdaemon/reach-models"
SSN_FETCH_TIMEOUT_S = 60
# P.533: a set fails when an hour loses more than this share of its paths, or after this many
# failures in a row (a broken install fails fast instead of timing out path by path).
P533_MAX_FAILED_SHARE = 0.10
P533_MAX_CONSECUTIVE_FAILS = 20


class RunFailed(Exception):
    """One program process gave no usable output."""


class Task(NamedTuple):
    """One program run.  far is (bearing_bin, dist_bin, lat, lon) for P.533, None for VOACAP."""
    model: str
    station: reach.Station
    year: int
    month: int
    utc_hour: int
    ssn: int
    bands: tuple
    far: Optional[tuple]


def workers_from_env(env=None):
    env = os.environ if env is None else env
    return max(1, int(env.get("REACH_PREDICT_WORKERS") or DEFAULT_WORKERS))


def in_quiet_window(t):
    """True from :20 to before :45 past an hour, when no run may start."""
    return QUIET_FROM_MIN <= (int(t) % 3600) // 60 < QUIET_TO_MIN


def wait_outside_quiet_window(clock=time.time, sleep=time.sleep):
    while True:
        t = clock()
        if not in_quiet_window(t):
            return
        sleep(int(t) // 3600 * 3600 + QUIET_TO_MIN * 60 - t)


def _month(month):
    """'YYYY-MM' -> (year, month)."""
    d = datetime.datetime.strptime(month, "%Y-%m")
    return d.year, d.month


def months_to_fill(now):
    d = datetime.datetime.fromtimestamp(now, tz=datetime.timezone.utc)
    out = ["%04d-%02d" % (d.year, d.month)]
    if d.day >= 25:
        y, m = (d.year + 1, 1) if d.month == 12 else (d.year, d.month + 1)
        out.append("%04d-%02d" % (y, m))
    return out


def _http_fetch(url):
    with urllib.request.urlopen(url, timeout=SSN_FETCH_TIMEOUT_S) as r:
        return r.read().decode()


def _table_exists(ch):
    return str(ch.command("EXISTS TABLE %s.%s" % (ddl.DATABASE, TABLE))).strip() == "1"


def missing(ch, roster, month, models=MODELS):
    """[(station, model)] of roster x models whose month holds fewer than ROWS_PER_SET keys."""
    y, m = _month(month)
    if not _table_exists(ch):
        return [(s.station, md) for s in roster for md in models]
    res = ch.query("/* reach:predict_count */ SELECT station, model, count() FROM %s.%s FINAL "
                   "WHERE month = {month:Date} GROUP BY station, model" % (ddl.DATABASE, TABLE),
                   parameters={"month": datetime.date(y, m, 1)})
    have = {(r[0], r[1]): int(r[2]) for r in res.result_rows}
    return [(s.station, md) for s in roster for md in models
            if have.get((s.station, md), 0) < ROWS_PER_SET]


def _tasks(model, station, year, month, ssn):
    if model == "voacap":
        return [Task(model, station, year, month, h, ssn, tuple(g), None)
                for h in range(N_HOURS) for g in rp.VOACAP_BAND_GROUPS]
    lat0, lon0 = reach.grid6_centre(station.grid6)
    bins = [(b, d) + tuple(reach.bin_centre(lat0, lon0, b, d))
            for b in range(reach.N_BEARINGS) for d in range(len(reach.DIST_EDGES_KM) - 1)]
    return [Task(model, station, year, month, h, ssn, rp.MODEL_BANDS, f)
            for h in range(N_HOURS) for f in bins]


def _run_set(pool, slot_of, runner, model, station, year, month, ssn, clock, sleep):
    """({utc_hour: {(bearing_bin, dist_bin, band): PathPred}}, failed paths), or (None, why)
    when the program failed: any VOACAP deck; for P.533 an hour losing more than
    P533_MAX_FAILED_SHARE of its paths, or P533_MAX_CONSECUTIVE_FAILS failures in a row."""
    abort, lock = threading.Event(), threading.Lock()
    state = {"why": None, "run": 0, "per_hour": {h: 0 for h in range(N_HOURS)}}
    max_per_hour = int(P533_MAX_FAILED_SHARE * N_BINS)

    def failed(task, e):
        with lock:
            if model == "voacap":
                why = "hour %02d: %s: %s" % (task.utc_hour, type(e).__name__, e)
            else:
                state["run"] += 1
                state["per_hour"][task.utc_hour] += 1
                why = None
                if state["run"] >= P533_MAX_CONSECUTIVE_FAILS:
                    why = "%d failures in a row (%s: %s)" % (state["run"], type(e).__name__, e)
                elif state["per_hour"][task.utc_hour] > max_per_hour:
                    why = "hour %02d: over %d of %d paths failed (%s: %s)" % (
                        task.utc_hour, max_per_hour, N_BINS, type(e).__name__, e)
            if why:
                state["why"] = state["why"] or why
                abort.set()

    def job(task):
        if abort.is_set():
            return None
        wait_outside_quiet_window(clock, sleep)
        if abort.is_set():
            return None
        try:
            res = runner(task, slot_of())
        except Exception as e:
            failed(task, e)      # a single P.533 path: its bin stays null
            return None
        with lock:
            state["run"] = 0
        return res

    tasks = _tasks(model, station, year, month, ssn)
    futs = [(t, pool.submit(job, t)) for t in tasks]
    preds = {h: {} for h in range(N_HOURS)}
    for t, f in futs:
        res = f.result()
        if res is None:
            continue
        if model == "voacap":
            preds[t.utc_hour].update(res)
        else:
            b, d = t.far[:2]
            for band, p in res.items():
                preds[t.utc_hour][(b, d, band)] = p
    if state["why"]:
        return None, state["why"]
    return preds, sum(state["per_hour"].values())


def _params(model, kind):
    return json.dumps({"power_kw": kind.power_kw, "req_snr_dbhz": kind.req_snr_dbhz,
                       "antenna": rp.ANTENNA, "program": PROGRAM[model],
                       "ref_power_kw": rp.REF_POWER_KW,
                       "ref_req_snr_dbhz": rp.REF_REQ_SNR_DBHZ}, sort_keys=True)


def _write(ch, station, model, month_date, ssn, preds, built_at):
    """Insert the set's rows, one insert per hour; returns the row count."""
    law = rp.reliability if model == "voacap" else rp.reliability_p533
    cols = list(ddl.COLUMNS[TABLE])
    kinds = [(k, rp.offset_db(k.power_kw, k.req_snr_dbhz), _params(model, k))
             for k in rp.KINDS.values()]
    n_d = len(reach.DIST_EDGES_KM) - 1
    total = 0
    for h in range(N_HOURS):
        hp, rows = preds[h], []
        for kind, off, params in kinds:
            for band in kind.bands:
                for b in range(reach.N_BEARINGS):
                    for d in range(n_d):
                        p = hp.get((b, d, band), rp.NULL_PRED)
                        rel = (None if None in (p.snr_med_db, p.snr_lo_db, p.snr_hi_db)
                               else float(law(p.snr_med_db, p.snr_lo_db, p.snr_hi_db, off)))
                        rows.append((month_date, station.station, model, kind.name, h, band,
                                     b, d, p.muf_mhz, rel, None, ssn, params, built_at))
        ch.insert("%s.%s" % (ddl.DATABASE, TABLE), rows, column_names=cols)
        total += len(rows)
    return total


def month_ssn(month, fetch=None, out=print):
    """The month's predicted sunspot number, or None with one log line."""
    try:
        return rp.predicted_ssn(month, fetch or _http_fetch)
    except (LookupError, OSError, ValueError) as e:
        out("view-from-here-predict %s: no sunspot number (%s: %s); nothing written"
            % (month, type(e).__name__, e))
        return None


def fill(ch, roster, month, models=MODELS, runner=None, workers=None, fetch=None, out=print,
         clock=time.time, sleep=time.sleep, now=None, ssn=None):
    """Run and write every (station, model) of roster x models for 'YYYY-MM'.  Returns the rows
    written.  Stations sharing a grid square share one set of runs."""
    year, mon = _month(month)
    if ssn is None:
        ssn = month_ssn(month, fetch, out)
        if ssn is None:
            return 0
    runner = ProgramRunner() if runner is None else runner
    workers = workers_from_env() if workers is None else max(1, int(workers))
    built_at = datetime.datetime.fromtimestamp(int(time.time() if now is None else now),
                                               tz=datetime.timezone.utc)
    month_date = datetime.date(year, mon, 1)
    grids = {}
    for s in roster:
        grids.setdefault(s.grid6, []).append(s)
    slots, local = queue.Queue(), threading.local()
    for i in range(workers):
        slots.put(i)

    def init():
        local.slot = slots.get()
    total = 0
    with ThreadPoolExecutor(max_workers=workers, initializer=init) as pool:
        for stations in grids.values():
            names = ", ".join(s.station for s in stations)
            for model in models:
                t0 = clock()
                preds, info = _run_set(pool, lambda: local.slot, runner, model, stations[0],
                                       year, mon, ssn, clock, sleep)
                if preds is None:
                    out("%s %s %s: program failed (%s); nothing written" % (
                        month, names, model, info))
                    continue
                for s in stations:
                    wait_outside_quiet_window(clock, sleep)     # before each station's write
                    try:
                        n = _write(ch, s, model, month_date, ssn, preds, built_at)
                    except Exception as e:
                        out("%s %s %s: write FAILED (%s: %s); the set stays missing" % (
                            month, s.station, model, type(e).__name__, e))
                        continue
                    total += n
                    out("%s %s %s: %d rows, SSN %d, %d failed paths, %.0f s" % (
                        month, s.station, model, n, ssn, info, clock() - t0))
    return total


_PRIVATE_COLS = ("month", "station", "model", "kind", "utc_hour", "band", "bearing_bin",
                 "dist_bin", "muf_mhz", "reliability", "luf_mhz", "ssn", "params",
                 "built_at_utc")


def private_sets(ch, month):
    """{(station, model): (rows, newest built_at_utc as unix)} of the private cache's month
    ('YYYY-MM'), read FINAL; {} without the table."""
    if not _table_exists(ch):
        return {}
    y, m = _month(month)
    res = ch.query("/* reach:predict_sets */ SELECT station, model, count(), "
                   "toUInt32(max(built_at_utc)) FROM %s.%s FINAL WHERE month = {month:Date} "
                   "GROUP BY station, model" % (ddl.DATABASE, TABLE),
                   parameters={"month": datetime.date(y, m, 1)})
    return {(r[0], r[1]): (int(r[2]), int(r[3])) for r in res.result_rows}


def _public_rows(ch, month_date, station, model):
    """The set's rows, one UTC hour at a time, in the public table's columns: `open` added
    (None where reliability is None), month as text, built_at_utc as unix."""
    names = [c for c, _ in publish.SCHEMAS[TABLE]]
    for h in range(N_HOURS):
        res = ch.query("/* reach:predict_rows */ SELECT toString(month), station, model, kind, "
                       "utc_hour, band, bearing_bin, dist_bin, muf_mhz, reliability, luf_mhz, "
                       "ssn, params, toUInt32(built_at_utc) FROM %s.%s FINAL WHERE month = "
                       "{month:Date} AND station = {station:String} AND model = {model:String} "
                       "AND utc_hour = {utc_hour:UInt8}" % (ddl.DATABASE, TABLE),
                       parameters={"month": month_date, "station": station, "model": model,
                                   "utc_hour": h})
        rows = []
        for t in res.result_rows:
            r = dict(zip(_PRIVATE_COLS, t))
            rel = r["reliability"]
            r["open"] = None if rel is None else int(rel >= rp.OPEN_RELIABILITY)
            r["built_at_utc"] = int(r["built_at_utc"])
            rows.append({c: r[c] for c in names})
        yield rows


def publish_month(ch, pubs, month, out=print, now=None, retention_months=RETENTION_MONTHS):
    """Publish the private cache's month ('YYYY-MM') to every public host in pubs
    [(host, ChHttp)]: each whole (station, model) set whose rows or build time differ from the
    host's goes up in one publish.replace_month, the host's other sets staying as stored.  A
    set still short of ROWS_PER_SET in the cache stays out.  Returns the failures as
    (month, host, message); a failure never stops the next host."""
    y, m = _month(month)
    month_date = datetime.date(y, m, 1)
    have = {k: v for k, v in private_sets(ch, month).items() if v[0] >= ROWS_PER_SET}
    if not have:
        out("%s: no whole set in the cache, nothing to publish" % month)
        return []
    fails = []
    for host, pub in pubs:
        try:
            there = publish.month_sets(pub, TABLE, month_date.isoformat())
            todo = {k: v[0] for k, v in have.items() if there.get(k) != v}
            if not todo:
                out("%s %s: up to date, %d set%s" % (host, month, len(have),
                                                     "" if len(have) == 1 else "s"))
                continue

            def chunks():
                for st, md in sorted(todo):
                    yield from _public_rows(ch, month_date, st, md)
            n = publish.replace_month(pub, TABLE, month_date.isoformat(), todo, chunks(),
                                      retention_months=retention_months, now=now)
            out("%s %s: %d set%s published (%s), %d rows" % (
                host, month, len(todo), "" if len(todo) == 1 else "s",
                ", ".join("%s %s" % k for k in sorted(todo)), n))
        except Exception as e:
            msg = pub.scrub(str(e) if isinstance(e, publish.PublishError)
                            else "%s: %s" % (type(e).__name__, e))
            fails.append((month, host, msg))
            out("%s %s: publish FAILED: %s" % (host, month, msg))
    return fails


def run(ch, now=None, month=None, station=None, models=MODELS, roster=None, dry_run=False,
        out=print, runner=None, workers=None, fetch=None, clock=time.time, sleep=time.sleep,
        pubs=None):
    """Fill what is missing of the month (default: months_to_fill), then publish the month to
    every public host in pubs [(host, ChHttp)] (publish_month).  Returns the (month, station,
    model) still missing afterwards and the (month, host, message) of each failed publish; a
    dry run lists what is missing and runs and publishes nothing."""
    now = time.time() if now is None else now
    roster = reach.load_roster() if roster is None else roster
    if station is not None:
        roster = [s for s in roster if s.station == station]
        if not roster:
            raise ValueError("no station %r in the roster" % station)
    cache = {}

    def fetch_once(url):
        if url not in cache:
            cache[url] = (fetch or _http_fetch)(url)
        return cache[url]
    fails = []
    for mo in [month] if month else months_to_fill(now):
        todo = missing(ch, roster, mo, models)
        if dry_run:
            for st, md in todo:
                out("%s %s %s: missing" % (mo, st, md))
            if not todo:
                out("%s: every station and model built" % mo)
            continue
        if not todo:
            out("%s: every station and model built" % mo)
        else:
            ssn = month_ssn(mo, fetch_once, out)
            if ssn is None:
                fails += [(mo, st, md) for st, md in todo]
            else:
                for md in models:
                    sts = [s for s in roster if (s.station, md) in todo]
                    if sts:
                        fill(ch, sts, mo, models=(md,), runner=runner, workers=workers,
                             out=out, clock=clock, sleep=sleep, now=now, ssn=ssn)
                left = missing(ch, roster, mo, models)
                for st, md in left:
                    out("%s %s %s: still missing" % (mo, st, md))
                fails += [(mo, st, md) for st, md in left]
        if pubs:     # every whole set, so a host that missed one catches up on the next run
            wait_outside_quiet_window(clock, sleep)
            fails += publish_month(ch, pubs, mo, out=out, now=now)
    return fails


# --- the real programs --------------------------------------------------------------------------

class ProgramRunner:
    """Runs voacapl and ITURHFProp for a Task, in a working directory of its worker slot.

    voacapl reads its deck from, and writes its output and gain files into, <itshfbc>/run/; two
    runs in one run/ would collide.  Each slot gets its own tree, work/itshfbc-<slot>: symlinks
    to every entry of the installed itshfbc except run/, and its own run/ copied from the
    installed one.  ITURHFProp gets work/p533-<slot>/ for its input and report.

    Paths (environment, defaults under REACH_MODELS_DIR, default ~wsprdaemon/reach-models):
      REACH_VOACAPL     voacapl/inst/bin/voacapl
      REACH_ITSHFBC     itshfbc
      REACH_ITURHFPROP  ITU-R-HF/ITURHFProp/Linux/ITURHFProp
      REACH_P533_LIB    ITU-R-HF/P533/Linux:ITU-R-HF/P372/Linux (LD_LIBRARY_PATH, prepended)
      REACH_P372_DATA   ITU-R-HF/P372/Data/
      REACH_PREDICT_WORK  work/predict (created, with the slots' directories, as needed)
      REACH_VOACAP_TIMEOUT_S  seconds per voacapl deck (default 120; a full deck takes ~0.6 s)
      REACH_P533_TIMEOUT_S    seconds per ITURHFProp path (default 30; one takes ~0.17 s)
    The command lines are Task 1's on wd30: `voacapl -s <itshfbc> X.dat X.out` (files in
    <itshfbc>/run/) and `ITURHFProp -s <in> <out>`.
    Each process runs at niceness 10 at least (nice -n to reach 10 when this process runs
    below it; under the unit's Nice=10 it inherits 10).
    """

    def __init__(self, env=None):
        env = os.environ if env is None else env
        base = env.get("REACH_MODELS_DIR") or DEFAULT_MODELS_DIR
        self.voacapl = env.get("REACH_VOACAPL") or os.path.join(base, "voacapl/inst/bin/voacapl")
        self.itshfbc = env.get("REACH_ITSHFBC") or os.path.join(base, "itshfbc")
        self.iturhfprop = env.get("REACH_ITURHFPROP") or os.path.join(
            base, "ITU-R-HF/ITURHFProp/Linux/ITURHFProp")
        self.p533_lib = env.get("REACH_P533_LIB") or ":".join(
            os.path.join(base, "ITU-R-HF", lib, "Linux") for lib in ("P533", "P372"))
        self.p372_data = env.get("REACH_P372_DATA") or os.path.join(base, "ITU-R-HF/P372/Data/")
        self.work = env.get("REACH_PREDICT_WORK") or os.path.join(base, "work/predict")
        self.voacap_timeout = float(env.get("REACH_VOACAP_TIMEOUT_S") or 120)
        self.p533_timeout = float(env.get("REACH_P533_TIMEOUT_S") or 30)

    def __call__(self, task, slot):
        if task.model == "voacap":
            return self._voacap(task, slot)
        if task.model == "p533":
            return self._p533(task, slot)
        raise ValueError("unknown model %r" % task.model)

    @staticmethod
    def _nice():
        inc = 10 - os.nice(0)
        return ["nice", "-n", str(inc)] if inc > 0 else []

    def _exec(self, cmd, cwd, timeout, env=None):
        try:
            p = subprocess.run(self._nice() + cmd, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                               stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                               timeout=timeout)
        except subprocess.TimeoutExpired:
            raise RunFailed("%s: no result in %.0f s" % (os.path.basename(cmd[0]), timeout))
        except OSError as e:
            raise RunFailed("%s: %s" % (cmd[0], e))
        if p.returncode != 0:
            raise RunFailed("%s exited %d: %s" % (os.path.basename(cmd[0]), p.returncode,
                                                  p.stderr.decode(errors="replace")[-300:]))

    def _tree(self, slot):
        tree = os.path.join(self.work, "itshfbc-%d" % slot)
        run = os.path.join(tree, "run")
        if not os.path.isdir(run):
            os.makedirs(tree, exist_ok=True)
            for name in os.listdir(self.itshfbc):
                dst = os.path.join(tree, name)
                if name != "run" and not os.path.lexists(dst):
                    os.symlink(os.path.join(self.itshfbc, name), dst)
            tmp = run + ".tmp"
            shutil.rmtree(tmp, ignore_errors=True)
            os.makedirs(tmp)
            src = os.path.join(self.itshfbc, "run")
            for name in os.listdir(src):
                if os.path.isfile(os.path.join(src, name)):
                    shutil.copy2(os.path.join(src, name), tmp)
            os.rename(tmp, run)
        return tree

    @staticmethod
    def _read_and_clear(paths, out_path):
        try:
            with open(out_path, errors="replace") as fh:
                return fh.read()
        except OSError:
            return ""
        finally:
            for p in paths:
                try:
                    os.remove(p)
                except OSError:
                    pass

    def _voacap(self, task, slot):
        tree = self._tree(slot)
        run = os.path.join(tree, "run")
        deck_path, out_path = os.path.join(run, "vfh.dat"), os.path.join(run, "vfh.out")
        for p in (deck_path, out_path):
            if os.path.exists(p):
                os.remove(p)
        with open(deck_path, "w") as fh:
            fh.write(rp.voacap_deck(task.station, task.month, task.utc_hour, task.ssn,
                                    task.bands, rp.REF_POWER_KW, rp.REF_REQ_SNR_DBHZ,
                                    year=task.year))
        try:
            self._exec([self.voacapl, "-s", tree, "vfh.dat", "vfh.out"], cwd=run,
                       timeout=self.voacap_timeout)
        finally:
            text = self._read_and_clear((deck_path, out_path), out_path)
        preds = rp.parse_voacap(text)
        if not preds:
            raise RunFailed("voacapl gave no output")
        return preds

    def _p533(self, task, slot):
        d = os.path.join(self.work, "p533-%d" % slot)
        os.makedirs(d, exist_ok=True)
        in_path, out_path = os.path.join(d, "vfh.in"), os.path.join(d, "vfh.out")
        if os.path.exists(out_path):
            os.remove(out_path)
        with open(in_path, "w") as fh:
            fh.write(rp.iturhfprop_input(task.station, task.month, task.utc_hour, task.ssn,
                                         task.far[2], task.far[3], task.bands, rp.REF_POWER_KW,
                                         rp.REF_REQ_SNR_DBHZ, year=task.year,
                                         data_dir=self.p372_data))
        env = dict(os.environ)
        env["LD_LIBRARY_PATH"] = self.p533_lib + (
            ":" + env["LD_LIBRARY_PATH"] if env.get("LD_LIBRARY_PATH") else "")
        try:
            self._exec([self.iturhfprop, "-s", in_path, out_path], cwd=d,
                       timeout=self.p533_timeout, env=env)
        finally:
            text = self._read_and_clear((in_path, out_path), out_path)
        if "Calculated Parameters" not in text:
            raise RunFailed("ITURHFProp gave no report")
        return rp.parse_iturhfprop(text, bands=task.bands)
