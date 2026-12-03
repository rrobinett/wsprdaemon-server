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

WHOLE OR NOT AT ALL.  A (station, month, model) is written only after all 24 hours ran.  A
  program that fails for a whole hour (a VOACAP deck, or every path of a P.533 hour) fails the
  set: one log line, nothing written for it, and the next run finds it still missing.  missing()
  counts a set's keys, so a set cut short in the database also counts as missing.

SUNSPOT NUMBER.  NOAA SWPC's predicted number for the month (reach_predict.predicted_ssn).  A
  month without one, or a fetch that fails, writes nothing for that month: one log line.

LOAD.  At most `workers` (REACH_PREDICT_WORKERS, default 4) program processes at once, each at
  niceness 10 or lower priority.  No run starts between :20 and :45 past an hour, when the hourly
  jobs run; a run started before :20 finishes.

MONTHS.  The current UTC month and, from the 25th, the next.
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

from sigmondb import ddl, reach, reach_predict as rp

TABLE = "reach_prediction_monthly"
MODELS = ("voacap", "p533")
PROGRAM = {"voacap": "voacapl v0.7.7 c12a98b", "p533": "ITURHFProp v14.3 8201759"}
N_HOURS = 24
N_BINS = reach.N_BEARINGS * (len(reach.DIST_EDGES_KM) - 1)
ROWS_PER_SET = N_HOURS * sum(len(k.bands) for k in rp.KINDS.values()) * N_BINS
QUIET_FROM_MIN, QUIET_TO_MIN = 20, 45
DEFAULT_WORKERS = 4
DEFAULT_MODELS_DIR = "/home/wsprdaemon/reach-models"
SSN_FETCH_TIMEOUT_S = 60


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


def missing(ch, roster, month, models=MODELS):
    """[(station, model)] of roster x models whose month holds fewer than ROWS_PER_SET keys."""
    y, m = _month(month)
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
    """{utc_hour: {(bearing_bin, dist_bin, band): PathPred}}, and the count of failed paths;
    (None, why) when a program failed for a whole hour."""
    abort = threading.Event()

    def job(task):
        if abort.is_set():
            return None
        wait_outside_quiet_window(clock, sleep)
        if abort.is_set():
            return None
        return runner(task, slot_of())

    tasks = _tasks(model, station, year, month, ssn)
    futs = [(t, pool.submit(job, t)) for t in tasks]
    preds = {h: {} for h in range(N_HOURS)}
    failed_per_hour = {h: 0 for h in range(N_HOURS)}
    why = None
    for t, f in futs:       # submission order: hour by hour
        try:
            res = f.result()
        except Exception as e:
            if model == "voacap":
                why = why or "hour %02d: %s: %s" % (t.utc_hour, type(e).__name__, e)
                abort.set()
                continue
            failed_per_hour[t.utc_hour] += 1        # one path: its bin stays null
            if failed_per_hour[t.utc_hour] == N_BINS:
                why = why or "hour %02d: every path failed (%s: %s)" % (
                    t.utc_hour, type(e).__name__, e)
                abort.set()
            continue
        if res is None:
            continue
        if model == "voacap":
            preds[t.utc_hour].update(res)
        else:
            b, d = t.far[:2]
            for band, p in res.items():
                preds[t.utc_hour][(b, d, band)] = p
    if why:
        return None, why
    return preds, sum(failed_per_hour.values())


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


def fill(ch, roster, month, models=MODELS, runner=None, workers=None, fetch=None, out=print,
         clock=time.time, sleep=time.sleep, now=None):
    """Run and write every (station, model) of roster x models for 'YYYY-MM'.  Returns the rows
    written.  Stations sharing a grid square share one set of runs."""
    year, mon = _month(month)
    try:
        ssn = rp.predicted_ssn(month, fetch or _http_fetch)
    except (LookupError, OSError, ValueError) as e:
        out("view-from-here-predict %s: no sunspot number (%s: %s); nothing written"
            % (month, type(e).__name__, e))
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
                    n = _write(ch, s, model, month_date, ssn, preds, built_at)
                    total += n
                    out("%s %s %s: %d rows, SSN %d, %d failed paths, %.0f s" % (
                        month, s.station, model, n, ssn, info, clock() - t0))
    return total


def run(ch, now=None, month=None, station=None, models=MODELS, roster=None, dry_run=False,
        out=print, runner=None, workers=None, fetch=None, clock=time.time, sleep=time.sleep):
    """Fill what is missing of the month (default: months_to_fill).  Returns the
    (month, station, model) still missing afterwards; a dry run lists them and runs nothing."""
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
        if not todo:
            out("%s: every station and model built" % mo)
            continue
        if dry_run:
            for st, md in todo:
                out("%s %s %s: missing" % (mo, st, md))
            continue
        for md in models:
            sts = [s for s in roster if (s.station, md) in todo]
            if sts:
                fill(ch, sts, mo, models=(md,), runner=runner, workers=workers,
                     fetch=fetch_once, out=out, clock=clock, sleep=sleep, now=now)
        left = missing(ch, roster, mo, models)
        for st, md in left:
            out("%s %s %s: still missing" % (mo, st, md))
        fails += [(mo, st, md) for st, md in left]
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
      REACH_ITURHFPROP  ITU-R-HF/ITURHFProp/Bin/ITURHFProp
      REACH_P533_LIB    the directory of REACH_ITURHFPROP (LD_LIBRARY_PATH for libp533/libp372)
      REACH_P372_DATA   ITU-R-HF/P372/Data/
      REACH_PREDICT_WORK  work/predict
      REACH_PREDICT_TIMEOUT_S  seconds per process (default 600)
    Each process runs at niceness 10 at least (nice -n to reach 10 when this process runs
    below it; under the unit's Nice=10 it inherits 10).
    """

    def __init__(self, env=None):
        env = os.environ if env is None else env
        base = env.get("REACH_MODELS_DIR") or DEFAULT_MODELS_DIR
        self.voacapl = env.get("REACH_VOACAPL") or os.path.join(base, "voacapl/inst/bin/voacapl")
        self.itshfbc = env.get("REACH_ITSHFBC") or os.path.join(base, "itshfbc")
        self.iturhfprop = env.get("REACH_ITURHFPROP") or os.path.join(
            base, "ITU-R-HF/ITURHFProp/Bin/ITURHFProp")
        self.p533_lib = env.get("REACH_P533_LIB") or os.path.dirname(self.iturhfprop)
        self.p372_data = env.get("REACH_P372_DATA") or os.path.join(base, "ITU-R-HF/P372/Data/")
        self.work = env.get("REACH_PREDICT_WORK") or os.path.join(base, "work/predict")
        self.timeout = float(env.get("REACH_PREDICT_TIMEOUT_S") or 600)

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

    def _exec(self, cmd, cwd, env=None):
        try:
            p = subprocess.run(self._nice() + cmd, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                               stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                               timeout=self.timeout)
        except subprocess.TimeoutExpired:
            raise RunFailed("%s: no result in %.0f s" % (os.path.basename(cmd[0]), self.timeout))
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
            self._exec([self.voacapl, tree, "vfh.dat", "vfh.out"], cwd=run)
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
            self._exec([self.iturhfprop, in_path, out_path], cwd=d, env=env)
        finally:
            text = self._read_and_clear((in_path, out_path), out_path)
        if "Calculated Parameters" not in text:
            raise RunFailed("ITURHFProp gave no report")
        return rp.parse_iturhfprop(text, bands=task.bands)
