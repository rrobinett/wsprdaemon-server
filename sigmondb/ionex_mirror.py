"""ionex-fetch: one copy of the IGS global ionosphere maps (GIM, IONEX) and the CAS satellite
code biases (DCB) for the whole fleet.

Each file covers the globe, or the constellation, for one UTC day, so wd30 fetches them once
from NASA CDDIS with a single Earthdata login and nginx serves the directory flat at
/gnss-products/.  hf-timestd stations set IONEX_MIRROR_URL, and hamsci-physics stations
GNSS_BIAS_MIRROR_URL, to that URL and need no Earthdata account of their own.

CDDIS sends every download through urs.earthdata.nasa.gov.  requests drops Authorization on that
cross-host redirect, so the session here keeps it when either end of a hop is the Earthdata host
(NASA's recommended pattern).  A reply that is not gzip -- the Earthdata login page comes back as
HTTP 200 -- is never kept, and stops the run: every later file would fail the same way.

Final maps appear ~2 weeks after the day, Rapid ones ~1 day after, CAS rapid biases ~2 days
after; all are kept.  Files older
than keep_days are pruned.  Exit codes: 0 ok, 1 a network error (kept copies stay), 2 refused
login or no credentials."""
import netrc
import os
import re
import tempfile
from datetime import date, timedelta
from urllib.parse import urlparse

OUT_DIR = "/srv/wd_data/gnss-products"
CDDIS = "https://cddis.nasa.gov/archive/gnss/products/ionex/"
CDDIS_BIAS = "https://cddis.nasa.gov/archive/gnss/products/bias/"
EARTHDATA_HOST = "urs.earthdata.nasa.gov"
DEFAULT_NETRC = "/etc/wsprdaemon/earthdata-netrc"
PRODUCTS = ("FIN", "RAP")
GZIP_MAGIC = b"\x1f\x8b"
_NAME = re.compile(r"^(?:IGS0OPS(?:FIN|RAP)_(\d{4})(\d{3})0000_01D_02H_GIM\.INX"
                   r"|CAS0OPSRAP_(\d{4})(\d{3})0000_01D_01D_DCB\.BIA)\.gz$")


def filename(d, product):
    """IGS long product name, the same rule as hf-timestd's get_ionex_filename (after 2022-11-27)."""
    return f"IGS0OPS{product}_{d.year}{d.strftime('%j')}0000_01D_02H_GIM.INX.gz"


def cddis_url(d, product):
    return f"{CDDIS}{d.year}/{d.strftime('%j')}/{filename(d, product)}"


def bias_filename(d):
    """CAS multi-GNSS rapid bias file, as hamsci-physics' CDDISDownloader names it."""
    return f"CAS0OPSRAP_{d.year}{d.strftime('%j')}0000_01D_01D_DCB.BIA.gz"


def bias_url(d):
    return f"{CDDIS_BIAS}{d.year}/{bias_filename(d)}"


def _targets(d):
    return [(filename(d, p), cddis_url(d, p)) for p in PRODUCTS] + [(bias_filename(d), bias_url(d))]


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
        year, doy = (m.group(1), m.group(2)) if m.group(1) else (m.group(3), m.group(4))
        d = date(int(year), 1, 1) + timedelta(days=int(doy) - 1)
        if d < cutoff:
            os.unlink(os.path.join(out_dir, n))
            out(f"ionex: pruned {n}")


def update(out_dir=OUT_DIR, get=None, today=None, days=14, keep_days=60, out=print):
    """Fetch every Final and Rapid map and bias file of the last `days` days not here yet."""
    today = today or date.today()
    if get is None:
        try:
            get = earthdata_get()
        except (OSError, ValueError, netrc.NetrcParseError) as e:
            out(f"ionex: no usable Earthdata login: {e}")
            return 2
    failed = 0
    for back in range(1, days + 1):
        d = today - timedelta(days=back)
        for name, url in _targets(d):
            path = os.path.join(out_dir, name)
            if os.path.exists(path):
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
                continue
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
