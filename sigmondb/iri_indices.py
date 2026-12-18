"""The fleet copy of IRI-2020's two index files, apf107.dat and ig_rz.dat.

Every station refreshes these files daily with hf-timestd's scripts/update-iri-indices.sh.
CHAIN's eCHAIM server is the only source updated daily, and it goes down for hours at a time;
irimodel.org serves only an old copy (2025-08-19 on 2026-12-18).  A station that missed CHAIN's last good copy then
runs IRI on stale indices.  So wd30 fetches both files from CHAIN, trying hourly until each copy is under FRESH_S old
(sigmondb-iri-fetch.timer, `python -m sigmondb iri-fetch`), keeps the last good copy of each in
STATE_DIR, and publish copies them into sigmondb_public.iri_indices on the public hosts.  The
station script reads that table when CHAIN fails.

THE CHECKS.  check() ports acceptable() from hf-timestd's scripts/update-iri-indices.sh, rule
for rule: at least 1024 bytes, a digit on the last line, apf107.dat's last day between 10 days
old and a day ahead, ig_rz.dat's creation date at most 60 days old and not in the future, and
its month range reaching this month.  It adds one rule the station lacks: the body must be
ASCII, since it travels as a ClickHouse String in JSON.  The station runs its own checks again
on what it reads, so a drift between the two copies can refuse a file but never admit a bad
one.  Change both together.

STATE.  One JSON file per index file, <STATE_DIR>/<name>.json, holding the body and where and
when it came from.  A copy is replaced only by one that passes check() and is no older (by
apf107.dat's last day, by ig_rz.dat's creation date); every write is a rename, so a reader
never sees half a record.

wd30 fetches with hf-timestd's User-Agent, so CHAIN sees the fleet under one name.
"""
import hashlib
import json
import os
import re
import tempfile
import time
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path
from typing import NamedTuple

NAMES = ("apf107.dat", "ig_rz.dat")
CHAIN = "https://chain-new.chain-project.net/echaim_downloads"
USER_AGENT = "hf-timestd/update-iri-indices (https://github.com/HamSCI/hf-timestd)"
STATE_DIR = "/var/lib/sigmondb-iri"
MAX_BYTES = 20_000_000       # either file is under 2 MB; the cap keeps a runaway answer out
APF_MAX_AGE_DAYS = 10        # update-iri-indices.sh: IRI_MAX_AGE_DAYS
IG_MAX_AGE_DAYS = 60         # update-iri-indices.sh: IG_MAX_AGE_DAYS
TIMEOUT_S = 60.0
# The timer runs hourly so a short CHAIN window is caught (2026-12-18: wd30's daily fetch
# began during an outage and never held a copy).  A file whose kept copy came from this
# same source less than FRESH_S ago is not fetched again; a seeded copy, or one from
# another source, never counts as fresh.
FRESH_S = 20 * 3600

# ig_rz.dat's month-range line, as the station script's grep -E finds it (first match).
_RANGE_LINE = re.compile(rb"^ *[0-9]+, *[0-9]+, *[0-9]+, *[0-9]+, *$")


class Verdict(NamedTuple):
    ok: bool
    reason: str      # why it failed, or "" when ok
    covers_to: str   # apf107.dat: its last day YYYY-MM-DD; ig_rz.dat: its last month YYYY-MM
    created: str     # ig_rz.dat: its creation date YYYY-MM-DD; "" for apf107.dat


def _fail(reason):
    return Verdict(False, reason, "", "")


def _midnight(y, m, d):
    """Unix seconds of y-m-d 00:00 UTC, or None when that is no date (bash's `date -d` fails,
    and the script's age comes out enormous: rejected either way)."""
    try:
        return datetime(y, m, d, tzinfo=timezone.utc).timestamp()
    except ValueError:
        return None


def _age_days(now, then):
    """Whole days from then to now, truncated toward zero as bash's $(( )) truncates."""
    return int((now - then) / 86400)


def _last_line(body):
    """What `tail -1` prints: the last line, a trailing newline not counting as a line."""
    lines = body.split(b"\n")
    if lines and lines[-1] == b"":
        lines.pop()
    return lines[-1] if lines else b""


def check(name, body, now, apf_max_age_days=None, ig_max_age_days=None):
    """Verdict on `body` (bytes) as IRI's `name` at unix time `now`."""
    apf_max = APF_MAX_AGE_DAYS if apf_max_age_days is None else apf_max_age_days
    ig_max = IG_MAX_AGE_DAYS if ig_max_age_days is None else ig_max_age_days
    if name not in NAMES:
        return _fail("%s is not an IRI index file" % name)
    if len(body) < 1024:
        return _fail("only %d bytes" % len(body))
    try:
        body.decode("ascii")
    except UnicodeDecodeError:
        return _fail("not ASCII")
    last = _last_line(body)
    if not re.search(rb"[0-9]", last):
        return _fail("last line has no digits")
    if name == "apf107.dat":
        # Lines start "YY MM DD"; awk's printf "20%02d" makes the year 20YY.
        f = last.split()
        try:
            y, m, d = 2000 + int(f[0]), int(f[1]), int(f[2])
        except (IndexError, ValueError):
            return _fail("last line holds no date")
        then = _midnight(y, m, d)
        if then is None:
            return _fail("last line holds no date")
        age = _age_days(now, then)
        ymd = "%04d-%02d-%02d" % (y, m, d)
        if age > apf_max:
            return _fail("ends %s (%d days old)" % (ymd, age))
        if age < -1:
            return _fail("ends %s, %d days in the future" % (ymd, -age))
        return Verdict(True, "", ymd, "")
    # ig_rz.dat: "M,D,YYYY," first, then "firstM,firstYYYY,lastM,lastYYYY," a few lines on.
    first = body.split(b"\n", 1)[0].replace(b" ", b"").replace(b"\r", b"")
    mc = re.fullmatch(rb"([0-9]{1,2}),([0-9]{1,2}),([0-9]{4}),?", first)
    if not mc:
        return _fail("no creation date on its first line")
    rng = next((ln for ln in body.split(b"\n") if _RANGE_LINE.match(ln)), b"")
    mr = re.fullmatch(rb"([0-9]+),([0-9]+),([0-9]+),([0-9]+),",
                      rng.replace(b" ", b"").replace(b"\r", b""))
    if not mr:
        return _fail("no month-range line")
    lm, ly = int(mr.group(3)), int(mr.group(4))
    t = datetime.fromtimestamp(now, timezone.utc)
    if ly * 12 + lm < t.year * 12 + t.month:
        return _fail("ends %d-%d, before this month" % (ly, lm))
    cm, cd, cy = (int(g) for g in mc.groups())
    created = "%d-%d-%d" % (cy, cm, cd)
    then = _midnight(cy, cm, cd)
    age = _age_days(now, then) if then is not None else 10 ** 6
    if age > ig_max:
        return _fail("was created %s (%d days old)" % (created, age))
    if age < -1:
        return _fail("claims creation %s, in the future" % created)
    return Verdict(True, "", "%04d-%02d" % (ly, lm), date(cy, cm, cd).isoformat())


# --- the fetcher -----------------------------------------------------------------------------

def _default_urlopen(req, timeout=None):
    return urllib.request.urlopen(req, timeout=timeout)


def _now():
    return time.time()


def fetch(url, urlopen=None, timeout=TIMEOUT_S):
    """GET url with hf-timestd's User-Agent; ValueError past MAX_BYTES."""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with (urlopen or _default_urlopen)(req, timeout=timeout) as resp:
        body = resp.read(MAX_BYTES + 1)
    if len(body) > MAX_BYTES:
        raise ValueError("more than %d bytes" % MAX_BYTES)
    return body


def _record_path(state_dir, name):
    return Path(state_dir) / (name + ".json")


def _load(path):
    rec = json.loads(Path(path).read_text())
    if not isinstance(rec, dict) or not isinstance(rec.get("body"), str):
        raise ValueError("no body")
    return rec


def read_state(state_dir=STATE_DIR, out=print):
    """The kept copies, in NAMES order: dicts with name, body, sha256, fetched_utc, source.
    A missing record is skipped quietly, an unreadable one with a line to `out`."""
    recs = []
    for name in NAMES:
        path = _record_path(state_dir, name)
        if not path.exists():
            continue
        try:
            rec = _load(path)
        except (OSError, ValueError) as e:
            out("iri %s: %s unreadable, left out: %s: %s" % (name, path, type(e).__name__, e))
            continue
        rec["name"] = name
        recs.append(rec)
    return recs


def _write(state_dir, rec):
    d = Path(state_dir)
    d.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".%s." % rec["name"], dir=d)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(rec, f)
        os.chmod(tmp, 0o644)
        os.replace(tmp, _record_path(d, rec["name"]))
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _rank(name, verdict):
    """What "newer" means: apf107.dat's last day, ig_rz.dat's creation date."""
    return verdict.covers_to if name == "apf107.dat" else verdict.created


def update(state_dir=STATE_DIR, base=CHAIN, urlopen=None, now=_now, out=print):
    """Fetch both files from `base` and keep each that passes check().  Returns how many of
    the two failed (download or check); a failed file leaves its kept copy as it was."""
    failed = 0
    for name in NAMES:
        url = "%s/%s" % (base.rstrip("/"), name)
        t = now()
        path = _record_path(state_dir, name)
        if path.exists():
            try:
                rec = _load(path)
                age = t - float(rec.get("fetched_utc", 0))
                if rec.get("source") == url and 0 <= age < FRESH_S:
                    out("iri %s: kept copy from %s is %.1f h old; not fetched" % (
                        name, url, age / 3600))
                    continue
            except (OSError, ValueError, TypeError):
                pass
        try:
            body = fetch(url, urlopen=urlopen)
        except Exception as e:
            out("iri %s: %s failed: %s: %s" % (name, url, type(e).__name__, e))
            failed += 1
            continue
        v = check(name, body, t)
        if not v.ok:
            out("iri %s: rejected %s: %s; the kept copy stays" % (name, url, v.reason))
            failed += 1
            continue
        path = _record_path(state_dir, name)
        if path.exists():
            try:
                kept = check(name, _load(path)["body"].encode(), t, 10 ** 6, 10 ** 6)
            except (OSError, ValueError):
                kept = None
            if kept is not None and kept.ok and _rank(name, v) < _rank(name, kept):
                out("iri %s: %s is older than the copy kept (%s < %s); kept" % (
                    name, url, _rank(name, v), _rank(name, kept)))
                continue
        _write(state_dir, {"name": name, "body": body.decode("ascii"),
                           "sha256": hashlib.sha256(body).hexdigest(),
                           "fetched_utc": t, "source": url})
        out("iri %s: kept %d bytes from %s, covering to %s" % (name, len(body), url, v.covers_to))
    return failed
