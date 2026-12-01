"""sigmondb_public.iono_model_hourly: IRI's foF2 and hmF2 on a 5-degree global grid, every
UTC hour, for the public HFDL map's Ionosphere tab (its observed foF2 floors sit over IRI's
foF2, it shows floor minus IRI, and it reflects each path at IRI's hmF2).

wd30 runs this hourly at :20 (sigmondb-iono-model.timer), from its own venv: the model is
PyIRI, through hamsci-dsp's PyIRI tier (hamsci_dsp.ionosphere.pyiri_grid, extra `iri`), and
PyIRI's scipy, pandas and matplotlib stay out of the publisher's venv.

GRID.  Cell centres of a 5-degree grid: lat -87.5 .. 87.5 (36 rows), lon -177.5 .. 177.5
  (72 columns); 2592 cells, row-major by latitude then longitude (CELLS).  Every hour that is
  written carries all 2592 cells: 62,208 rows per whole UTC day.

WINDOW.  Each run covers every completed UTC hour of the last LOOKBACK_H (48) hours and the
  current hour.  The table partitions by UTC day like the publisher's history tables, and a
  day goes in whole (publish.replace_days: stage table, then ALTER TABLE ... REPLACE
  PARTITION), so the run writes whole days: every day of the window before today in full,
  today from 00 UTC through the current hour.  Days older than the retention (365 days by
  default) are dropped.

F10.7.  PyIRI runs on one F10.7 per day: GFZ Potsdam's observed F10.7 (F10.7obs, DRAO's local
  noon flux) for that day, from Kp_ap_Ap_SN_F107_nowcast.txt (the last ~30 days of
  Kp_ap_Ap_SN_F107_since_1932.txt, same format).  GFZ publishes a day's flux after the day
  ends, so today, and any day GFZ has not published, PERSISTS the latest observed value
  before it; f107_date records the day that value came from, so a reader can tell an
  observed day (f107_date = the hour's day) from a persisted one.
  RECOMPUTE.  A day is rebuilt when the table lacks any of its hours, or when the value it
  would run on now (f107, f107_date or model) differs from the stored one: chiefly when
  GFZ's observed flux for the day replaces a persisted value.  A day whose rows already
  match is left alone.
  GFZ OUTAGE.  When the fetch fails or GFZ's file holds no usable row, the run keeps
  producing hours: it persists the most recent F10.7 already stored in the table (highest
  f107_date, read from the hosts; read_latest_f107), with that value's true f107_date, logs
  "WARNING: GFZ unreachable; persisting F10.7 <v> from <date> (stored)", and labels the rows'
  model with FALLBACK_SUFFIX, so the page shows the fallback too.  Under the fallback only
  days that lack hours are written (today's new hour, chiefly); a complete day keeps its
  rows, since the run knows nothing better.  Once GFZ answers again, every day written under
  the fallback differs from the normal run in its model label, so RECOMPUTE rebuilds it, and
  any whose source day changed would differ in f107_date as well.
  FAILURE.  When GFZ fails and no host holds a stored value, the run writes nothing, keeps
  every existing row, and exits non-zero with one line saying why.

NEVER A PARTIAL HOUR.  Every needed day is computed and checked (each hour: 2592 finite
  values in range) before anything is sent; a day that fails the check stops the run with
  nothing written.  Each day then swaps in whole, so a reader sees an hour's old rows or its
  new ones, never a mix and never part of an hour.

Credentials as the publisher's (CH_PUB_USER, CH_PUB_PASSWORD, CH_PUB_HOSTS; its unit's
EnvironmentFile); the password goes only into the Basic auth header and is scrubbed from
every message (publish.ChHttp).  public_web reads the table through its grant on
sigmondb_public.* (sigmondb/sql/public_web_grants.sql).
"""
import urllib.request
from datetime import date, datetime, timedelta, timezone

from sigmondb import publish

TABLE = "iono_model_hourly"
DATABASE = publish.DATABASE
CELL_DEG = 5.0
LATS = tuple(-87.5 + CELL_DEG * i for i in range(36))
LONS = tuple(-177.5 + CELL_DEG * j for j in range(72))
CELLS = tuple((la, lo) for la in LATS for lo in LONS)
N_CELLS = len(CELLS)
LOOKBACK_H = 48
COEFFICIENTS = "CCIR"
# Appended to the model label of rows written while GFZ was unreachable (GFZ OUTAGE).
FALLBACK_SUFFIX = " [F10.7 stored; GFZ unreachable]"
GFZ_URL = "https://kp.gfz.de/app/files/Kp_ap_Ap_SN_F107_nowcast.txt"
SCHEMA = publish.SCHEMAS[TABLE]
# What a published value must lie in; outside it the day is refused, never written.
FOF2_RANGE_MHZ = (0.1, 30.0)
HMF2_RANGE_KM = (80.0, 1000.0)

# The table's state per UTC day, read from each host before a run decides what to rebuild.
STATE_SQL = (
    "/* iono_model:state */ SELECT toUInt32(toStartOfDay(hour_utc)) AS day, count() AS n, "
    "uniqExact(hour_utc) AS hours, min(toUInt32(hour_utc)) AS first, "
    "max(toUInt32(hour_utc)) AS last, min(f107) AS f107_min, max(f107) AS f107_max, "
    "toString(min(f107_date)) AS date_min, toString(max(f107_date)) AS date_max, "
    "min(model) AS model_min, max(model) AS model_max "
    "FROM %s.%s WHERE hour_utc >= toDateTime(%d) GROUP BY day ORDER BY day FORMAT TSV")


# The most recent F10.7 the table holds, for the GFZ OUTAGE fallback.
LATEST_F107_SQL = (
    "/* iono_model:latest_f107 */ SELECT f107, toString(f107_date) FROM %s.%s "
    "ORDER BY f107_date DESC, hour_utc DESC LIMIT 1 FORMAT TSV")


class IonoModelError(Exception):
    """The run cannot produce a whole, trustworthy grid; nothing was written."""


# --- F10.7 ------------------------------------------------------------------------------------

def parse_gfz_days(text):
    """GFZ's Kp_ap_Ap_SN_F107 file (since_1932 or nowcast) -> one dict per data row, in file
    order: date, kp (8 floats, one per 3-hour interval), ap (8 ints), f107 (F10.7obs) and
    definitive (the D column: 0 = Kp and SN still preliminary).  GFZ writes -1 for a missing
    value; it stays -1 here.  Shared with sigmondb/iono_driver.py."""
    out = []
    for line in text.splitlines():
        if not line.strip() or line.startswith("#"):
            continue
        f = line.split()
        if len(f) < 28:
            continue
        try:
            row = {"date": date(int(f[0]), int(f[1]), int(f[2])),
                   "kp": [float(x) for x in f[7:15]],
                   "ap": [int(x) for x in f[15:23]],
                   "f107": float(f[25]),
                   "definitive": int(f[27])}
        except ValueError:
            continue
        out.append(row)
    if not out:
        raise IonoModelError("the GFZ file holds no data rows")
    return out


def parse_gfz(text):
    """GFZ's Kp_ap_Ap_SN_F107 file (since_1932 or nowcast) -> {date: F10.7obs} for the days
    with an observed value (GFZ writes -1.0 for a missing one)."""
    return {r["date"]: r["f107"] for r in parse_gfz_days(text) if r["f107"] > 0.0}


def fetch_gfz(url=GFZ_URL, timeout=60.0, urlopen=None, agent="sigmondb-iono-model"):
    """The GFZ file's text.  Raises IonoModelError on any failure."""
    urlopen = urlopen or urllib.request.urlopen
    try:
        req = urllib.request.Request(url, headers={"User-Agent": agent})
        with urlopen(req, timeout=timeout) as resp:
            return resp.read().decode("ascii", errors="replace")
    except Exception as e:
        raise IonoModelError("GFZ F10.7 fetch failed (%s): %s: %s"
                             % (url, type(e).__name__, str(e)[:200])) from None


def f107_for(day, series):
    """(f107, f107_date) PyIRI runs on for `day`: the day's own observed value, else the
    latest observed value before it (persisted).  Raises IonoModelError when none is."""
    have = [d for d in series if d <= day]
    if not have:
        raise IonoModelError("GFZ gives no observed F10.7 on or before %s" % day)
    d = max(have)
    return series[d], d


# --- window and plan --------------------------------------------------------------------------

def _day(t):
    return datetime.fromtimestamp(int(t), timezone.utc).date()


def _day_start(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


def model_window(now, lookback_h=LOOKBACK_H):
    """[(UTC day, [hour starts, unix])] the run covers: whole days from the one holding
    (current hour - lookback_h) to yesterday, and today through the current hour."""
    cur = int(now) // 3600 * 3600
    first = _day(cur - int(lookback_h * 3600))
    out, d = [], first
    while d <= _day(cur):
        s = _day_start(d)
        out.append((d, list(range(s, min(s + 86400, cur + 3600), 3600))))
        d += timedelta(days=1)
    return out


def read_state(ch, since, database=DATABASE):
    """{UTC day: {n, hours, first, last, f107_min, f107_max, date_min, date_max, model_min,
    model_max}} for the days from `since` (unix) on; {} when the table does not exist yet."""
    if ch.run("EXISTS TABLE %s.%s" % (database, TABLE)).strip() != "1":
        return {}
    out = {}
    for line in ch.run(STATE_SQL % (database, TABLE, int(since))).splitlines():
        if not line.strip():
            continue
        f = line.split("\t")
        if len(f) != 11:
            raise IonoModelError("unexpected state row from the host: %r" % line[:120])
        out[_day(int(f[0]))] = dict(
            n=int(f[1]), hours=int(f[2]), first=int(f[3]), last=int(f[4]),
            f107_min=float(f[5]), f107_max=float(f[6]), date_min=f[7], date_max=f[8],
            model_min=f[9], model_max=f[10])
    return out


def read_latest_f107(ch, database=DATABASE):
    """(f107, f107_date) of the table's most recent F10.7 source day, or None when the table
    is absent or empty."""
    if ch.run("EXISTS TABLE %s.%s" % (database, TABLE)).strip() != "1":
        return None
    text = ch.run(LATEST_F107_SQL % (database, TABLE)).strip()
    if not text:
        return None
    f = text.splitlines()[0].split("\t")
    if len(f) != 2:
        raise IonoModelError("unexpected stored-F10.7 row from the host: %r" % text[:120])
    return round(float(f[0]), 1), date.fromisoformat(f[1])


def _f107_same(a, b):
    """F10.7 to GFZ's 0.1 sfu: the table stores Float32."""
    return round(float(a), 1) == round(float(b), 1)


def rebuild_reason(hours, have, f107, f107_date, model, hours_only=False):
    """Why a day must be rebuilt, or None when its stored rows already match.  hours_only
    (the GFZ OUTAGE fallback): only a day lacking hours counts."""
    if not have:
        return "absent"
    if (have["hours"] != len(hours) or have["n"] != len(hours) * N_CELLS
            or have["first"] != hours[0] or have["last"] != hours[-1]):
        return "hours %d of %d" % (have["hours"], len(hours))
    if hours_only:
        return None
    want = f107_date.isoformat()
    if have["date_min"] != want or have["date_max"] != want or not (
            _f107_same(have["f107_min"], f107) and _f107_same(have["f107_max"], f107)):
        return "F10.7 %.1f of %s -> %.1f of %s" % (
            have["f107_max"], have["date_max"], f107, want)
    if have["model_min"] != model or have["model_max"] != model:
        return "model %s -> %s" % (have["model_max"], model)
    return None


def plan(window, f107s, state, model, force=False, hours_only=False):
    """[(day, hours, f107, f107_date, reason)] for the days of `window` to rebuild;
    f107s maps each day to its (f107, f107_date) (f107_for)."""
    out = []
    for d, hours in window:
        f107, f_date = f107s[d]
        why = "forced" if force else rebuild_reason(hours, state.get(d), f107, f_date, model,
                                                    hours_only)
        if why:
            out.append((d, hours, f107, f_date, why))
    return out


# --- the grid ---------------------------------------------------------------------------------

def default_compute(day, f107, hours_ut):
    """PyIRI through hamsci-dsp: (fof2[h, cell], hmf2[h, cell]) over CELLS."""
    from hamsci_dsp.ionosphere import pyiri_grid
    return pyiri_grid(day, f107, [c[0] for c in CELLS], [c[1] for c in CELLS], hours_ut,
                      coefficients=COEFFICIENTS)


def default_model_label():
    from hamsci_dsp.ionosphere import pyiri_model_label
    return pyiri_model_label(COEFFICIENTS)


def _as_rows(x, n_hours, what, day):
    """x as a list of n_hours lists of N_CELLS floats; IonoModelError on any other shape."""
    rows = x.tolist() if hasattr(x, "tolist") else [list(r) for r in x]
    if len(rows) != n_hours or any(len(r) != N_CELLS for r in rows):
        raise IonoModelError("%s %s: the model returned %d hour(s), want %d of %d cells"
                             % (day, what, len(rows), n_hours, N_CELLS))
    return rows


def _check(rows, lo_hi, what, day, hours):
    lo, hi = lo_hi
    for h, r in zip(hours, rows):
        bad = [v for v in r if not (v == v and lo < v < hi)]   # v == v: not NaN
        if bad:
            raise IonoModelError(
                "%s %02d UTC: %d of %d %s values are missing or outside (%g, %g), e.g. %r; "
                "nothing written" % (day, (h % 86400) // 3600, len(bad), N_CELLS, what, lo, hi,
                                     bad[0]))


def day_rows(day, hours, fof2, hmf2, f107, f107_date, model, built_at):
    """The rows of one day: every hour in `hours` x every cell, after checking that every
    value is present and in range.  Raises IonoModelError (and returns nothing) otherwise."""
    fo = _as_rows(fof2, len(hours), "foF2", day)
    hm = _as_rows(hmf2, len(hours), "hmF2", day)
    _check(fo, FOF2_RANGE_MHZ, "foF2", day, hours)
    _check(hm, HMF2_RANGE_KM, "hmF2", day, hours)
    fd = f107_date.isoformat()
    out = []
    for h, fo_h, hm_h in zip(hours, fo, hm):
        for (la, lo), a, b in zip(CELLS, fo_h, hm_h):
            out.append({"hour_utc": h, "cell_lat": la, "cell_lon": lo,
                        "fof2_mhz": round(a, 3), "hmf2_km": round(b, 2), "f107": f107,
                        "f107_date": fd, "model": model, "built_at_utc": built_at})
    return out


# --- the run ----------------------------------------------------------------------------------

def run(hosts, user, password, now=None, gfz_text=None, fetch=None, compute=None,
        model=None, lookback_h=LOOKBACK_H, retention_days=publish.HISTORY_RETENTION_DAYS,
        force=False, dry_run=False, timeout=120.0, urlopen=None, out=print, clock=None):
    """One run over every host.  Returns the failures as (host, message); raises
    IonoModelError (nothing written anywhere) when the model fails, or when GFZ fails and
    no host holds a stored F10.7 (the module docstring, GFZ OUTAGE)."""
    import time
    clock = clock or time.monotonic
    now = publish.now_utc() if now is None else now
    built_at = now
    model = model if model is not None else default_model_label()
    compute = compute or default_compute
    window = model_window(now, lookback_h)
    since = _day_start(window[0][0])
    chs = {h: publish.ChHttp(h, user, password, timeout=timeout, urlopen=urlopen)
           for h in hosts}
    fails = []

    def host_failed(host, ch, what, e):
        msg = ch.scrub(str(e) if isinstance(e, publish.PublishError)
                       else "%s: %s" % (type(e).__name__, e))
        fails.append((host, msg))
        out("%s %s: %s FAILED: %s" % (host, TABLE, what, msg))

    try:
        text = gfz_text if gfz_text is not None else (fetch or fetch_gfz)()
        series = parse_gfz(text)
        gfz_error = None
    except IonoModelError as e:
        gfz_error = e
    if gfz_error is None:
        latest = max(series)
        out("F10.7: GFZ's latest observed day %s, %.1f sfu" % (latest, series[latest]))
        f107s = {d: f107_for(d, series) for d, _hours in window}
    else:
        stored = []
        for host, ch in chs.items():
            try:
                v = read_latest_f107(ch)
            except Exception as e:
                host_failed(host, ch, "stored F10.7 read", e)
                continue
            if v is not None:
                stored.append(v)
        if not stored:
            raise IonoModelError("%s; and no host holds a stored F10.7 to persist"
                                 % gfz_error)
        v, v_date = max(stored, key=lambda x: x[1])
        out("WARNING: GFZ unreachable; persisting F10.7 %.1f from %s (stored): %s"
            % (v, v_date, gfz_error))
        model = model + FALLBACK_SUFFIX
        f107s = {d: (v, v_date) for d, _hours in window}

    hosts_plan = {}
    for host, ch in chs.items():
        if any(f[0] == host for f in fails):
            continue
        try:
            hosts_plan[host] = (ch, plan(window, f107s, read_state(ch, since), model, force,
                                         hours_only=gfz_error is not None))
        except Exception as e:
            host_failed(host, ch, "state read", e)
    need = {}
    for _ch, p in hosts_plan.values():
        for d, hours, f107, f_date, why in p:
            need.setdefault(d, (hours, f107, f_date, why))
    rows = {}
    for d in sorted(need):     # every needed day computed and checked before any write
        hours, f107, f_date, why = need[d]
        t0 = clock()
        fo, hm = compute(d, f107, [(h % 86400) / 3600.0 for h in hours])
        rows[d] = day_rows(d, hours, fo, hm, f107, f_date, model, built_at)
        out("%s: %d h, F10.7 %.1f of %s (%s), %.1f s: %s" % (
            d, len(hours), f107, f_date, "observed" if f_date == d else (
                "persisted" if gfz_error is None else "stored"),
            clock() - t0, why))
    for host, (ch, p) in hosts_plan.items():
        days = [d for d, *_ in p]
        if not days:
            out("%s %s: up to date" % (host, TABLE))
            continue
        if dry_run:
            out("%s %s: dry run, would replace %s" % (
                host, TABLE, " ".join(d.isoformat() for d in days)))
            continue
        try:
            n = publish.replace_days(ch, TABLE, [r for d in days for r in rows[d]],
                                     [_day_start(d) for d in days],
                                     retention_days=retention_days, now=now, schema=SCHEMA,
                                     database=DATABASE)
            out("%s %s: %d rows over %s" % (host, TABLE, n,
                                            " ".join(d.isoformat() for d in days)))
        except Exception as e:
            msg = ch.scrub(str(e) if isinstance(e, publish.PublishError)
                           else "%s: %s" % (type(e).__name__, e))
            fails.append((host, msg))
            out("%s %s: FAILED: %s" % (host, TABLE, msg))
    return fails
