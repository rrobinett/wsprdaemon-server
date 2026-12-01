"""sigmondb_public.iono_driver: the ionosphere's drivers (space weather), for the public
Ionosphere page.  One row per (measure, time):

  f107        GFZ Potsdam's observed F10.7 (F10.7obs, sfu), daily, at 00 UTC of its day
  kp, ap      GFZ Potsdam's Kp (0-9 in thirds) and ap, 3-hourly, at each interval's start
  xray_long   NOAA SWPC GOES primary X-ray flux, 0.1-0.8 nm, W/m^2, 1-minute
  xray_short  the same, 0.05-0.4 nm
  dst         NOAA SWPC's copy of Kyoto's real-time Dst, nT, hourly
  flare       NOAA SWPC GOES flares: the peak long-band flux (W/m^2) at the peak time, with
              the flare's class (e.g. 'M1.2') in `label`

`time` is the start of the interval a value covers (a flare: its peak).  `label` is '' for
every measure but flare.  `provisional` is 1 when a later fetch from the same source may
still change the value:
  GFZ       1 on a day GFZ has not made definitive (its D column 0, "Kp and SN
            preliminary"; the F10.7 of such a day too, since the file flags no F10.7 apart)
  Dst       always 1: Kyoto's real-time (quicklook) Dst later becomes provisional, then
            final, and SWPC's copy shifts as it does (2026-12-01: SWPC's 2026-11-30 23:00
            read -9 nT, Kyoto's page by then -4)
  GOES      0 for xray_long, xray_short and flare: SWPC's real-time values are the record
            this table keeps; nothing later in this pipeline revises them
`source` names the provider (SOURCE_LABEL).

DST HOURS.  SWPC's kyoto-dst.json tags each value with the START of the hour it averages,
the table's rule, so `time` takes the tag unchanged.  Checked 2026-12-01 against Kyoto's own
real-time page (wdc.kugi.kyoto-u.ac.jp/dst_realtime), whose column N holds the hour ending
at N:00 UT: SWPC's 2026-12-01 00:00, 01:00 and 13:00 (-4, -7, 3 nT) equal Kyoto's columns
1, 2 and 14 (hours 00-01, 01-02 and 13-14 UT), and SWPC's 2026-11-30 00:00..22:00 equal
Kyoto's columns 1..23 of that day.

wd30 runs this every 10 minutes (sigmondb-iono-driver.timer) from the publisher's venv: the
job needs only the stdlib.

SOURCES.  Each run fetches four files: GFZ's Kp_ap_Ap_SN_F107_nowcast.txt (the last ~30
  days; the same file and parser as sigmondb/iono_model.py), SWPC's xrays-7-day.json,
  xray-flares-7-day.json and kyoto-dst.json (the last 7 days each).  A source that fails to
  fetch or parse (or holds a value outside its physical range, which means its format
  changed) is logged and left out of the run; the others still write.  Values a source
  marks missing (GFZ's -1, SWPC's null, a non-positive X-ray flux) give no row.

COVERAGE.  Each source covers, per measure, the span of time its file holds (GFZ: whole days
  from its first to its last row; SWPC: its first sample to its last).  Inside that span the
  fetched rows are the truth: a stored row there that the file no longer holds goes, a
  revised value replaces the stored one.  Outside it, and for every measure of a source that
  failed this run, the stored rows stay as they are.

WHOLE DAYS.  The table partitions by UTC day, and a day goes in whole (publish.replace_days:
  stage table, then ALTER TABLE ... REPLACE PARTITION).  So a day the run rewrites holds the
  fetched rows inside each covering span plus every stored row outside them (read back from
  the host first, with their own built_at_utc).  A reader sees a day's old rows or its new
  ones, never a mix, and a source that failed never empties its measures on a day another
  source rewrites.
  SKIP.  A day is rewritten only when, for some covering measure, the fetched rows inside the
  span differ from the stored ones (time, value, label, provisional or source), or with
  --force.  A day already written and unchanged is left alone.

FAILURE.  The run exits non-zero only when nothing could be written: every source failed, or
  every host failed.  A host failure (its stored rows cannot be read, or the swap fails)
  leaves that host's rows as they were and is logged with the host and the reason.

Credentials as the publisher's (CH_PUB_USER, CH_PUB_PASSWORD, CH_PUB_HOSTS; the unit's
EnvironmentFile); the password goes only into the Basic auth header and is scrubbed from every
message (publish.ChHttp).  public_web reads the table through its grant on sigmondb_public.*
(sigmondb/sql/public_web_grants.sql).  Days older than the retention (365 days by default)
are dropped.
"""
import json
import math
import re
import urllib.request
from datetime import datetime, timezone

from sigmondb import iono_model, publish

TABLE = "iono_driver"
DATABASE = publish.DATABASE
SCHEMA = publish.SCHEMAS[TABLE]
D = 86400

GFZ_URL = iono_model.GFZ_URL
XRAYS_URL = "https://services.swpc.noaa.gov/json/goes/primary/xrays-7-day.json"
FLARES_URL = "https://services.swpc.noaa.gov/json/goes/primary/xray-flares-7-day.json"
DST_URL = "https://services.swpc.noaa.gov/products/kyoto-dst.json"
URLS = {"gfz": GFZ_URL, "xrays": XRAYS_URL, "flares": FLARES_URL, "dst": DST_URL}
SOURCES = ("gfz", "xrays", "flares", "dst")
SOURCE_LABEL = {"gfz": "GFZ", "xrays": "SWPC GOES", "flares": "SWPC GOES",
                "dst": "SWPC Kyoto Dst"}
MEASURES = ("f107", "kp", "ap", "xray_long", "xray_short", "dst", "flare")
SOURCE_MEASURES = {"gfz": ("f107", "kp", "ap"), "xrays": ("xray_long", "xray_short"),
                   "flares": ("flare",), "dst": ("dst",)}
XRAY_BANDS = {"0.1-0.8nm": "xray_long", "0.05-0.4nm": "xray_short"}
# A value outside its range means the source's format changed: the source is refused whole.
RANGES = {"f107": (0.0, 2000.0), "kp": (0.0, 9.0), "ap": (0.0, 400.0),
          "xray_long": (0.0, 0.1), "xray_short": (0.0, 0.1), "dst": (-2000.0, 1000.0),
          "flare": (0.0, 0.1)}
FLARE_CLASS = re.compile(r"^[ABCMX][0-9]+(\.[0-9]+)?$")

STORED_SQL = (
    "/* iono_driver:stored */ SELECT toUInt32(time) AS time, measure, value, label, "
    "provisional, source, toUInt32(built_at_utc) AS built_at_utc FROM %s.%s WHERE %s "
    "FORMAT JSONEachRow")


class DriverError(Exception):
    """A source (or the whole run) could not be used; what it names was not written."""


# --- parsing --------------------------------------------------------------------------------

def _row(t, measure, value, source, provisional, label=""):
    lo, hi = RANGES[measure]
    v = float(value)
    if not (math.isfinite(v) and lo <= v <= hi):
        raise DriverError("%s %s at %s: %r is outside [%g, %g]"
                          % (source, measure, _iso(t), value, lo, hi))
    return {"time": int(t), "measure": measure, "value": v, "label": label,
            "provisional": 1 if provisional else 0, "source": SOURCE_LABEL[source]}


def _iso(t):
    return datetime.fromtimestamp(int(t), timezone.utc).strftime("%Y-%m-%dT%H:%MZ")


def _utc(s):
    """An SWPC time tag ('2026-11-24T14:49:00Z', with or without the Z) as unix seconds."""
    s = str(s).strip().rstrip("Z").replace(" ", "T")
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M"):
        try:
            return int(datetime.strptime(s, fmt).replace(tzinfo=timezone.utc).timestamp())
        except ValueError:
            pass
    raise DriverError("unreadable time tag %r" % s[:40])


def _json_list(text, what):
    try:
        data = json.loads(text)
    except ValueError as e:
        raise DriverError("%s: not JSON: %s" % (what, e)) from None
    if not isinstance(data, list):
        raise DriverError("%s: want a JSON list, got %s" % (what, type(data).__name__))
    return data


class Feed:
    """One source's rows and, per measure, the span [start, end) its file covers."""

    def __init__(self, source, rows, coverage, skipped=0):
        self.source, self.rows, self.coverage, self.skipped = source, rows, coverage, skipped


def parse_gfz(text, now=None):
    """GFZ's nowcast file -> Feed of f107, kp and ap (iono_model.parse_gfz_days)."""
    try:
        days = iono_model.parse_gfz_days(text)
    except iono_model.IonoModelError as e:
        raise DriverError(str(e)) from None
    rows, skipped = [], 0
    for r in days:
        d0 = int(datetime(r["date"].year, r["date"].month, r["date"].day,
                          tzinfo=timezone.utc).timestamp())
        prov = r["definitive"] == 0
        if r["f107"] > 0.0:
            rows.append(_row(d0, "f107", r["f107"], "gfz", prov))
        else:
            skipped += 1
        for i, (kp, ap) in enumerate(zip(r["kp"], r["ap"])):
            t = d0 + i * 3 * 3600
            if kp >= 0.0:
                rows.append(_row(t, "kp", kp, "gfz", prov))
            else:
                skipped += 1
            if ap >= 0:
                rows.append(_row(t, "ap", ap, "gfz", prov))
            else:
                skipped += 1
    first = min(r["date"] for r in days)
    last = max(r["date"] for r in days)
    span = (int(datetime(first.year, first.month, first.day, tzinfo=timezone.utc).timestamp()),
            int(datetime(last.year, last.month, last.day, tzinfo=timezone.utc).timestamp()) + D)
    return Feed("gfz", _unique(rows), {m: span for m in SOURCE_MEASURES["gfz"]}, skipped)


def parse_xrays(text, now=None):
    """SWPC's xrays-7-day.json -> Feed of xray_long and xray_short (`flux`, the electron-
    corrected value SWPC plots)."""
    rows, skipped, times = [], 0, {}
    for e in _json_list(text, "xrays"):
        try:
            band, t, flux = e["energy"], _utc(e["time_tag"]), e["flux"]
        except (KeyError, TypeError):
            raise DriverError("xrays: an entry lacks energy, time_tag or flux: %r"
                              % (str(e)[:120],)) from None
        m = XRAY_BANDS.get(band)
        if m is None:
            skipped += 1
            continue
        times.setdefault(m, []).append(t)
        if flux is None or float(flux) <= 0.0:
            skipped += 1
            continue
        rows.append(_row(t, m, flux, "xrays", False))
    if not times:
        raise DriverError("xrays: the file holds no sample of either band")
    cov = {m: (min(ts), max(ts) + 60) for m, ts in times.items()}
    return Feed("xrays", _unique(rows), cov, skipped)


def parse_flares(text, now=None):
    """SWPC's xray-flares-7-day.json -> Feed of flare: max_xrlong at max_time, class
    max_class.  Covers from the earliest flare's begin to `now`; an empty file covers
    nothing (a stored flare is never dropped on an empty answer)."""
    peaks, skipped, begins = {}, 0, []
    for e in _json_list(text, "flares"):
        if not isinstance(e, dict):
            raise DriverError("flares: an entry is not an object: %r" % (str(e)[:120],))
        if e.get("begin_time") or e.get("max_time"):
            begins.append(_utc(e.get("begin_time") or e.get("max_time")))
        cls, tmax, peak = e.get("max_class"), e.get("max_time"), e.get("max_xrlong")
        if not tmax or peak is None or not cls or float(peak) <= 0.0:
            skipped += 1
            continue
        if not FLARE_CLASS.match(str(cls)):
            raise DriverError("flares: unreadable class %r" % (str(cls)[:20],))
        r = _row(_utc(tmax), "flare", peak, "flares", False, label=str(cls))
        old = peaks.get(r["time"])
        if old is None or r["value"] > old["value"]:
            peaks[r["time"]] = r
    rows = sorted(peaks.values(), key=lambda r: r["time"])
    cov = {}
    if begins:
        end = max([int(now) if now is not None else 0] + [r["time"] for r in rows]) + 1
        cov["flare"] = (min(begins + [r["time"] for r in rows]), end)
    return Feed("flares", rows, cov, skipped)


def parse_dst(text, now=None):
    """SWPC's kyoto-dst.json -> Feed of dst, each value at its tag, the start of the hour it
    averages (the module docstring, DST HOURS), provisional.  Takes the list of {time_tag, dst} objects the
    file holds, or SWPC's other product shape, a header row then value rows."""
    data = _json_list(text, "dst")
    if data and isinstance(data[0], list):
        head = [str(h) for h in data[0]]
        try:
            it, iv = head.index("time_tag"), head.index("dst")
        except ValueError:
            raise DriverError("dst: header %r lacks time_tag or dst" % (head,)) from None
        data = [{"time_tag": r[it], "dst": r[iv]} for r in data[1:]]
    rows, skipped, times = [], 0, []
    for e in data:
        try:
            t, v = _utc(e["time_tag"]), e["dst"]
        except (KeyError, TypeError):
            raise DriverError("dst: an entry lacks time_tag or dst: %r"
                              % (str(e)[:120],)) from None
        times.append(t)
        if v is None or v == "":
            skipped += 1
            continue
        rows.append(_row(t, "dst", v, "dst", True))
    if not times:
        raise DriverError("dst: the file holds no hour")
    return Feed("dst", _unique(rows), {"dst": (min(times), max(times) + 3600)}, skipped)


PARSERS = {"gfz": parse_gfz, "xrays": parse_xrays, "flares": parse_flares, "dst": parse_dst}


def _unique(rows):
    """One row per (measure, time): the file's last one wins."""
    out = {}
    for r in rows:
        out[(r["measure"], r["time"])] = r
    return sorted(out.values(), key=lambda r: (r["measure"], r["time"]))


def fetch(source, url=None, timeout=60.0, urlopen=None):
    """A source's text.  Raises DriverError on any failure."""
    url = url or URLS[source]
    if source == "gfz":
        try:
            return iono_model.fetch_gfz(url, timeout=timeout, urlopen=urlopen,
                                        agent="sigmondb-iono-driver")
        except iono_model.IonoModelError as e:
            raise DriverError(str(e).replace("GFZ F10.7 fetch", "GFZ fetch")) from None
    urlopen = urlopen or urllib.request.urlopen
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "sigmondb-iono-driver"})
        with urlopen(req, timeout=timeout) as resp:
            return resp.read().decode("utf-8", errors="replace")
    except Exception as e:
        raise DriverError("%s fetch failed (%s): %s: %s"
                          % (source, url, type(e).__name__, str(e)[:200])) from None


# --- the host's stored rows -----------------------------------------------------------------

def _day0(t):
    return int(t) // D * D


def _span_days(a, b):
    """The UTC day starts that [a, b) touches."""
    return list(range(_day0(a), _day0(b - 1) + D, D)) if b > a else []


def read_stored(ch, where, database=DATABASE):
    """The stored rows matching `where`; [] when the table does not exist yet."""
    if ch.run("EXISTS TABLE %s.%s" % (database, TABLE)).strip() != "1":
        return []
    out = []
    for line in ch.run(STORED_SQL % (database, TABLE, where)).splitlines():
        if line.strip():
            r = json.loads(line)
            out.append({"time": int(r["time"]), "measure": r["measure"],
                        "value": float(r["value"]), "label": r["label"],
                        "provisional": int(r["provisional"]), "source": r["source"],
                        "built_at_utc": int(r["built_at_utc"])})
    return out


def _covered_where(coverage):
    """The stored rows a comparison needs: each covering measure over the whole days its
    span touches."""
    parts = []
    for m in sorted(coverage):
        a, b = coverage[m]
        days = _span_days(a, b)
        parts.append("(measure = '%s' AND time >= toDateTime(%d) AND time < toDateTime(%d))"
                     % (m, days[0], days[-1] + D))
    return " OR ".join(parts) if parts else "0"


def _days_where(days):
    return " OR ".join("(time >= toDateTime(%d) AND time < toDateTime(%d))" % (d, d + D)
                       for d in sorted(days))


def _key(r):
    return (r["measure"], r["time"], r["value"], r["label"], r["provisional"], r["source"])


def _inside(r, coverage):
    span = coverage.get(r["measure"])
    return span is not None and span[0] <= r["time"] < span[1]


def changed_days(fresh, coverage, stored):
    """{day start: reason} for the days on which some covering measure's fetched rows inside
    its span differ from the stored ones."""
    want, have = {}, {}
    for r in fresh:
        if _inside(r, coverage):
            want.setdefault(_day0(r["time"]), set()).add(_key(r))
    for r in stored:
        if _inside(r, coverage):
            have.setdefault(_day0(r["time"]), set()).add(_key(r))
    days = {d for a, b in coverage.values() for d in _span_days(a, b)}
    out = {}
    for d in sorted(days):
        w, h = want.get(d, set()), have.get(d, set())
        if w != h:
            ms = sorted({k[0] for k in w ^ h})
            out[d] = "absent" if not h else "changed: %s" % " ".join(ms)
    return out


def assemble(days, fresh, coverage, kept, built_at):
    """Every row of each day in `days`: the fetched rows inside their spans, and the stored
    rows (`kept`, all measures of those days) outside them, with their own built_at_utc."""
    days = set(days)
    out = {}
    for r in kept:
        if _day0(r["time"]) in days and not _inside(r, coverage):
            out[(r["measure"], r["time"])] = dict(r)
    for r in fresh:
        if _day0(r["time"]) in days and _inside(r, coverage):
            k = (r["measure"], r["time"])
            if k in out:
                raise DriverError("%s at %s: a kept row and a fetched row collide"
                                  % (r["measure"], _iso(r["time"])))
            out[k] = dict(r, built_at_utc=int(built_at))
    return sorted(out.values(), key=lambda r: (r["time"], r["measure"]))


# --- the run --------------------------------------------------------------------------------

def gather(now, texts=None, fetchers=None, out=print):
    """({source: Feed}, [(source, message)]) for every source; a failed one is logged and
    left out.  texts maps a source to its file's text (tests); fetchers to a callable."""
    feeds, fails = {}, []
    for src in SOURCES:
        try:
            if texts is not None and src in texts:
                text = texts[src]
                if isinstance(text, Exception):
                    raise text
            else:
                text = (fetchers or {}).get(src, lambda s=src: fetch(s))()
            feeds[src] = PARSERS[src](text, now)
        except Exception as e:
            msg = str(e) if isinstance(e, DriverError) else "%s: %s" % (type(e).__name__, e)
            fails.append((src, msg[:300]))
            out("%s: FAILED: %s; its stored rows are kept" % (src, msg[:300]))
            continue
        f = feeds[src]
        counts = {}
        for r in f.rows:
            counts[r["measure"]] = counts.get(r["measure"], 0) + 1
        out("%s: %s%s" % (src, ", ".join(
            "%s %d (%s .. %s)" % (m, counts.get(m, 0), _iso(f.coverage[m][0]),
                                 _iso(f.coverage[m][1] - 1))
            for m in SOURCE_MEASURES[src] if m in f.coverage) or "no rows",
            "; %d missing value(s) skipped" % f.skipped if f.skipped else ""))
    return feeds, fails


def run(hosts, user, password, now=None, texts=None, fetchers=None,
        retention_days=publish.HISTORY_RETENTION_DAYS, force=False, dry_run=False,
        timeout=60.0, urlopen=None, out=print):
    """One run over every host.  Returns (source failures, host failures), each a list of
    (name, message).  Raises DriverError (nothing written anywhere) when every source
    failed."""
    now = publish.now_utc() if now is None else now
    built_at = int(now)
    feeds, src_fails = gather(now, texts, fetchers, out)
    if not feeds:
        raise DriverError("every source failed: %s"
                          % "; ".join("%s: %s" % f for f in src_fails))
    fresh = [r for f in feeds.values() for r in f.rows]
    coverage = {m: span for f in feeds.values() for m, span in f.coverage.items()}
    host_fails = []
    for host in hosts:
        ch = publish.ChHttp(host, user, password, timeout=timeout, urlopen=urlopen)
        try:
            stored = read_stored(ch, _covered_where(coverage))
            if force:
                days = {d: "forced" for a, b in coverage.values() for d in _span_days(a, b)}
            else:
                days = changed_days(fresh, coverage, stored)
            if not days:
                out("%s %s: up to date" % (host, TABLE))
                continue
            kept = read_stored(ch, _days_where(days))
            rows = assemble(days, fresh, coverage, kept, built_at)
            what = " ".join("%s(%s)" % (datetime.fromtimestamp(d, timezone.utc).date(),
                                        days[d]) for d in sorted(days))
            if dry_run:
                out("%s %s: dry run, would replace %d day(s), %d rows: %s"
                    % (host, TABLE, len(days), len(rows), what))
                continue
            n = publish.replace_days(ch, TABLE, rows, sorted(days),
                                     retention_days=retention_days, now=now, schema=SCHEMA,
                                     database=DATABASE)
            out("%s %s: %d rows over %s" % (host, TABLE, n, what))
        except Exception as e:
            msg = ch.scrub(str(e) if isinstance(e, (publish.PublishError, DriverError))
                           else "%s: %s" % (type(e).__name__, e))
            host_fails.append((host, msg))
            out("%s %s: FAILED: %s; its rows are as they were" % (host, TABLE, msg))
    return src_fails, host_fails
