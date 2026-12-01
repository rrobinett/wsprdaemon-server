"""public_web: the pages in this repo read only sigmondb_public, and the grants file narrows
the anonymous user to what they (and WD's public data) need.  sigmondb/sql/public_web_grants.sql
is applied by hand on wd30, after the page changes are live."""
import glob
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sigmondb import publish  # noqa: E402

PAGES = sorted(glob.glob(os.path.join(ROOT, "sigmondb", "www", "*.js"))
               + glob.glob(os.path.join(ROOT, "sigmondb", "www", "*.html"))
               + glob.glob(os.path.join(ROOT, "fleetboard", "www", "*.js"))
               + glob.glob(os.path.join(ROOT, "fleetboard", "www", "*.html")))
GRANTS = os.path.join(ROOT, "sigmondb", "sql", "public_web_grants.sql")
# What public_web held on wd30 on 2026-12-01 beyond sigmondb_public and WD's databases.
RAW = ("sigmondb.arrival", "sigmondb.attribution", "sigmondb.capture", "sigmondb.set_aside",
       "sigmondb.solution", "sigmondb.transmitter", "sigmondb.waveform", "fleet.station_map")


def _sql():
    return re.sub(r"--[^\n]*", "", open(GRANTS).read())


def test_no_page_source_reads_raw_sigmondb_or_fleet():
    assert len(PAGES) >= 6
    for p in PAGES:
        text = open(p, encoding="utf-8").read()
        assert not re.search(r"\bsigmondb\.[A-Za-z]", text), p
        assert not re.search(r"\bfleet\.[A-Za-z]", text), p


def test_every_table_the_map_reads_is_published():
    logic = open(os.path.join(ROOT, "sigmondb", "www", "logic.js"), encoding="utf-8").read()
    read = re.search(r"const TABLES_READ = \[([^\]]*)\]", logic).group(1)
    for t in re.findall(r'"(\w+)"', read):
        assert t in publish.ALL_TABLES, t


def test_the_grants_revoke_every_raw_table_and_grant_only_the_public_databases():
    sql = _sql()
    revoked = re.findall(r"REVOKE SELECT ON (\S+) FROM public_web;", sql)
    granted = re.findall(r"GRANT SELECT ON (\S+) TO public_web;", sql)
    assert sorted(revoked) == sorted(RAW)
    assert sorted(granted) == ["sigmondb_public.*", "web.*", "wspr.*", "wsprdaemon.*"]
    statements = [s.strip() for s in sql.split(";") if s.strip()]
    assert len(statements) == len(revoked) + len(granted)
    assert not any(g.startswith(("sigmondb.", "fleet.")) for g in granted)


def test_the_grants_file_says_when_it_may_be_applied():
    head = open(GRANTS).read().split("\n\n")[0]
    assert "APPLY ONLY AFTER THE PAGE CHANGES ARE LIVE" in head
    assert "hfdl_heard" in head and "station_names" in head and "codar-map" in head
