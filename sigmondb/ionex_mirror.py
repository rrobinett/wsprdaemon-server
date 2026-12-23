"""ionex-fetch: one copy of the global ionosphere maps (GIM, IONEX) -- IGS Final and Rapid, CODE
Rapid, and CODE's one- and two-day forecasts (P0D, P1D) -- and the CAS satellite code biases
(DCB) for the whole fleet.

Each file covers the globe, or the constellation, for one UTC day, so wd30 fetches them once
from NASA CDDIS with a single Earthdata login and nginx serves the directory flat at
/gnss-products/.  hf-timestd stations set IONEX_MIRROR_URL, and hamsci-physics stations
GNSS_BIAS_MIRROR_URL, to that URL and need no Earthdata account of their own.

CDDIS sends every download through urs.earthdata.nasa.gov.  requests drops Authorization on that
cross-host redirect, so the session here keeps it when either end of a hop is the Earthdata host
(NASA's recommended pattern).  A reply that is not gzip -- the Earthdata login page comes back as
HTTP 200 -- is never kept, and stops the run: every later file would fail the same way.

Final maps appear ~2 weeks after the day, Rapid ones ~1 day after, CAS rapid biases ~2 days
after; all are kept.  CODE re-issues the forecasts each morning (today's P0D at ~07:23 UTC), so
they are refetched on every run; a P0D still missing after 10:00 UTC logs a warning.  Files older
than keep_days are pruned.  Exit codes: 0 ok, 1 a network error (kept copies stay), 2 refused
login or no credentials."""
import netrc
import os
import re
import tempfile
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlparse

OUT_DIR = "/srv/wd_data/gnss-products"
CDDIS = "https://cddis.nasa.gov/archive/gnss/products/ionex/"
CDDIS_BIAS = "https://cddis.nasa.gov/archive/gnss/products/bias/"
EARTHDATA_HOST = "urs.earthdata.nasa.gov"
DEFAULT_NETRC = "/etc/wsprdaemon/earthdata-netrc"
FORECAST_LATE_UTC_HOUR = 10    # today's P0D is normally issued ~07:23 UTC
PRODUCTS = ("FIN", "RAP", "CODRAP")
GZIP_MAGIC = b"\x1f\x8b"
_NAME = re.compile(r"^(?:IGS0OPS(?:FIN|RAP)_(\d{4})(\d{3})0000_01D_02H_GIM\.INX"
                   r"|COD0OPS(?:RAP|P0D|P1D)_(\d{4})(\d{3})0000_01D_01H_GIM\.INX"
                   r"|CAS0OPSRAP_(\d{4})(\d{3})0000_01D_01D_DCB\.BIA)\.gz$")


def gim_filename(d, product):
    """Long product name.  FIN and RAP come from IGS (2-hour maps, the same rule as hf-timestd's
    get_ionex_filename after 2022-11-27); CODRAP, P0D and P1D come from CODE (hourly maps)."""
    doy = d.strftime("%j")
    if product in ("FIN", "RAP"):
        return f"IGS0OPS{product}_{d.year}{doy}0000_01D_02H_GIM.INX.gz"
    code = {"CODRAP": "RAP", "P0D": "P0D", "P1D": "P1D"}[product]
    return f"COD0OPS{code}_{d.year}{doy}0000_01D_01H_GIM.INX.gz"


def filename(d, product):
    return gim_filename(d, product)


def cddis_url(d, product):
    return f"{CDDIS}{d.year}/{d.strftime('%j')}/{gim_filename(d, product)}"


def bias_filename(d):
    """CAS multi-GNSS rapid bias file, as hamsci-physics' CDDISDownloader names it."""
    return f"CAS0OPSRAP_{d.year}{d.strftime('%j')}0000_01D_01D_DCB.BIA.gz"


def bias_url(d):
    return f"{CDDIS_BIAS}{d.year}/{bias_filename(d)}"


def _targets(d):
    return [(gim_filename(d, p), cddis_url(d, p)) for p in PRODUCTS] + [(bias_filename(d), bias_url(d))]


def _forecast_targets(today):
    """Today's P0D and tomorrow's P1D: CODE re-issues both each morning, so they are refetched."""
    tomorrow = today + timedelta(days=1)
    return [(gim_filename(today, "P0D"), cddis_url(today, "P0D")),
            (gim_filename(tomorrow, "P1D"), cddis_url(tomorrow, "P1D"))]


def _is_gzip(path):
    try:
        with open(path, "rb") as f:
            return f.read(2) == GZIP_MAGIC
    except OSError:
        return False


def earthdata_get(netrc_path=None, timeout=60):
    """A get(url) -> (status, body) that logs in to Earthdata from a netrc file."""
    import requests

    class _Session(requests.Session):
        def rebuild_auth(self, prepared_request, response):
            h = prepared_request.headers
            if "Authorization" in h:
                src = urlparse(response.request.url).hostname
                dst = urlparse(prepared_request.url).hostname
                if src != dst and EARTHDATA_HOST not in (src, dst):
                    del h["Authorization"]

    path = netrc_path or os.environ.get("NETRC") or DEFAULT_NETRC
    auth = netrc.netrc(path).authenticators(EARTHDATA_HOST)
    if not auth or not auth[0] or not auth[2]:
        raise ValueError(f"no {EARTHDATA_HOST} login in {path}")
    s = _Session()
    s.auth = (auth[0], auth[2])

    def get(url):
        r = s.get(url, allow_redirects=True, timeout=timeout)
        return r.status_code, r.content
    return get


def _write_atomic(out_dir, name, body):
    fd, tmp = tempfile.mkstemp(dir=out_dir, prefix=".incoming-")
    with os.fdopen(fd, "wb") as f:
        f.write(body)
    os.chmod(tmp, 0o644)
    os.replace(tmp, os.path.join(out_dir, name))


def _prune(out_dir, today, keep_days, out):
    cutoff = today - timedelta(days=keep_days)
    for n in sorted(os.listdir(out_dir)):
        m = _NAME.match(n)
        if not m:
            continue
        g = next(i for i in (1, 3, 5) if m.group(i))
        year, doy = m.group(g), m.group(g + 1)
        d = date(int(year), 1, 1) + timedelta(days=int(doy) - 1)
        if d < cutoff:
            os.unlink(os.path.join(out_dir, n))
            out(f"ionex: pruned {n}")


def update(out_dir=OUT_DIR, get=None, today=None, days=14, keep_days=60, out=print, now=None):
    """Fetch every Final and Rapid map and bias file of the last `days` days not here yet, and
    refresh today's and tomorrow's CODE forecasts.  `today` is the UTC date; `now` the UTC
    time (for the late-forecast warning)."""
    now = now or datetime.now(timezone.utc)
    today = today or now.date()
    if get is None:
        try:
            get = earthdata_get()
        except (OSError, ValueError, netrc.NetrcParseError) as e:
            out(f"ionex: no usable Earthdata login: {e}")
            return 2
    failed = 0
    jobs = []
    for back in range(1, days + 1):
        jobs += [(n, u, False) for n, u in _targets(today - timedelta(days=back))]
    jobs += [(n, u, True) for n, u in _forecast_targets(today)]
    p0d_today = gim_filename(today, "P0D")
    for name, url, refresh in jobs:
        path = os.path.join(out_dir, name)
        if not refresh and os.path.exists(path):
            if _is_gzip(path):
                continue
            os.unlink(path)
            out(f"ionex: removed {name}: not gzip")
        try:
            status, body = get(url)
        except OSError as e:
            out(f"ionex: {name}: {e}")
            failed += 1
            continue
        if status == 404:
            if (name == p0d_today and now.date() == today
                    and now.hour >= FORECAST_LATE_UTC_HOUR):
                out(f"ionex: warning: {name} still 404 at {now:%H:%M} UTC "
                    f"(normally issued ~07:23 UTC)")
            continue    # not issued yet (forecasts) or not published yet
        if status == 401 or (status == 200 and body[:2] != GZIP_MAGIC):
            out(f"ionex: CDDIS refused the Earthdata login (HTTP {status}, "
                f"{'login page' if status == 200 else 'unauthorized'}); nothing kept")
            return 2
        if status != 200:
            out(f"ionex: {name}: HTTP {status}")
            failed += 1
            continue
        _write_atomic(out_dir, name, body)
        out(f"ionex: fetched {name} ({len(body)} bytes)")
    _prune(out_dir, today, keep_days, out)
    return 1 if failed else 0
