"""sigmondb iri-fetch and the iri_indices public table.

wd30 fetches IRI-2020's two index files (apf107.dat, ig_rz.dat) from CHAIN once a day, checks
them by the rules hf-timestd's scripts/update-iri-indices.sh applies, and keeps the last good
copy of each.  publish builds sigmondb_public.iri_indices from those copies, so a station that
missed CHAIN can read them from the public hosts.  No network and no ClickHouse here: a fake
urlopen stands for CHAIN and for each public host."""
import hashlib
import io
import json
import os
import sys
import urllib.error
from datetime import datetime, timedelta, timezone

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sigmondb import cli, iri_indices, publish  # noqa: E402

from test_sigmondb_publish import (H1, PASSWORD, FakeServer, FakeSource, Router,  # noqa: E402
                                   _AggFails, _core_tables, _rx)

NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
T = NOW.timestamp()


def apf(last, pad=2000):
    """An apf107.dat whose last line is the day `last` (a date)."""
    return ("x" * pad + "\n" + "%3d%3d%3d  1  1  1  1  1  1  1  1  1 99.0\n" % (
        last.year % 100, last.month, last.day)).encode()


def igrz(created=None, last=(12, 2028)):
    """An ig_rz.dat in CHAIN's layout: creation date, month range, monthly values."""
    created = created or NOW.date()
    return ("%d,%d,%d,\n\n1,1958,%d,%d,\n\n" % (created.month, created.day, created.year, *last)
            + "100.0,\n" * 300 + "end 1\n").encode()


TODAY = NOW.date()


# --- the checks: the station script's acceptable(), ported --------------------------------------

def test_a_fresh_apf107_passes_and_names_its_last_day():
    v = iri_indices.check("apf107.dat", apf(TODAY - timedelta(days=1)), T)
    assert v.ok, v.reason
    assert v.covers_to == "2026-12-13"


@pytest.mark.parametrize("body, reason", [
    (b"404\n", "only 4 bytes"),
    (b"x" * 2000 + b"\nno digits here\n", "last line has no digits"),
    (b"x" * 2000 + b"\n26 12 13 1\n\n", "last line has no digits"),   # tail -1 is the blank line
])
def test_short_or_digitless_files_fail(body, reason):
    for name in iri_indices.NAMES:
        v = iri_indices.check(name, body, T)
        assert not v.ok and reason in v.reason


def test_an_apf107_older_than_ten_days_fails_and_ten_passes():
    assert iri_indices.check("apf107.dat", apf(TODAY - timedelta(days=10)), T).ok
    v = iri_indices.check("apf107.dat", apf(TODAY - timedelta(days=11)), T)
    assert not v.ok and "days old" in v.reason


def test_an_apf107_more_than_a_day_ahead_fails():
    assert iri_indices.check("apf107.dat", apf(TODAY + timedelta(days=1)), T).ok
    v = iri_indices.check("apf107.dat", apf(TODAY + timedelta(days=3)), T)
    assert not v.ok and "in the future" in v.reason


def test_an_apf107_whose_last_line_holds_no_date_fails():
    v = iri_indices.check("apf107.dat", b"x" * 2000 + b"\nab cd 9\n", T)
    assert not v.ok


def test_a_fresh_ig_rz_passes_and_names_its_range_and_creation():
    v = iri_indices.check("ig_rz.dat", igrz(), T)
    assert v.ok, v.reason
    assert (v.covers_to, v.created) == ("2028-12", "2026-12-14")


def test_an_ig_rz_ending_before_this_month_fails():
    v = iri_indices.check("ig_rz.dat", igrz(last=(11, 2026)), T)
    assert not v.ok and "before this month" in v.reason
    assert iri_indices.check("ig_rz.dat", igrz(last=(12, 2026)), T).ok


def test_an_ig_rz_created_over_sixty_days_ago_fails():
    assert iri_indices.check("ig_rz.dat", igrz(created=TODAY - timedelta(days=60)), T).ok
    v = iri_indices.check("ig_rz.dat", igrz(created=TODAY - timedelta(days=61)), T)
    assert not v.ok and "days old" in v.reason


def test_an_ig_rz_created_in_the_future_fails():
    v = iri_indices.check("ig_rz.dat", igrz(created=TODAY + timedelta(days=3)), T)
    assert not v.ok and "in the future" in v.reason


def test_an_ig_rz_without_its_header_fails():
    body = igrz().replace(b"12,14,2026,\n", b"hello\n", 1)
    assert "no creation date" in iri_indices.check("ig_rz.dat", body, T).reason
    body = igrz().replace(b"1,1958,12,2028,\n", b"1,1958,12\n", 1)
    assert "no month-range line" in iri_indices.check("ig_rz.dat", body, T).reason


def test_a_body_that_is_not_ascii_fails():
    v = iri_indices.check("ig_rz.dat", igrz().replace(b"end 1", "end é 1".encode()), T)
    assert not v.ok and "ASCII" in v.reason


def test_an_unknown_name_fails():
    assert not iri_indices.check("ccir11.asc", igrz(), T).ok


# --- the fetcher: CHAIN -> the state dir, never a bad copy over a good one ----------------------

class Chain:
    """CHAIN's download directory: name -> bytes, or an exception to raise."""

    def __init__(self, **files):
        self.files = {k.replace("_dat", ".dat"): v for k, v in files.items()}
        self.requests = []

    def __call__(self, req, timeout=None):
        self.requests.append(req)
        name = req.full_url.rsplit("/", 1)[-1]
        got = self.files.get(name)
        if got is None:
            raise urllib.error.HTTPError(req.full_url, 500, "Internal Server Error", {}, None)
        if isinstance(got, Exception):
            raise got
        return io.BytesIO(got)


def _update(tmp_path, chain, now=T):
    lines = []
    rc = iri_indices.update(tmp_path, urlopen=chain, now=lambda: now, out=lines.append)
    return rc, lines


def test_both_files_land_in_the_state_dir_with_their_provenance(tmp_path):
    chain = Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz())
    rc, lines = _update(tmp_path, chain)
    assert rc == 0, lines
    recs = {r["name"]: r for r in iri_indices.read_state(tmp_path)}
    assert set(recs) == set(iri_indices.NAMES)
    assert recs["apf107.dat"]["body"] == apf(TODAY).decode()
    assert recs["ig_rz.dat"]["sha256"] == hashlib.sha256(igrz()).hexdigest()
    assert recs["ig_rz.dat"]["fetched_utc"] == T
    assert recs["ig_rz.dat"]["source"] == iri_indices.CHAIN + "/ig_rz.dat"
    assert oct(os.stat(tmp_path / "ig_rz.dat.json").st_mode & 0o777) == "0o644"
    assert not [p for p in os.listdir(tmp_path) if p.startswith(".")]


def test_the_fetch_identifies_itself_as_hf_timestd_does(tmp_path):
    chain = Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz())
    _update(tmp_path, chain)
    assert iri_indices.USER_AGENT == \
        "hf-timestd/update-iri-indices (https://github.com/HamSCI/hf-timestd)"
    assert [r.full_url for r in chain.requests] == [
        "https://chain-new.chain-project.net/echaim_downloads/apf107.dat",
        "https://chain-new.chain-project.net/echaim_downloads/ig_rz.dat"]
    assert all(r.get_header("User-agent") == iri_indices.USER_AGENT for r in chain.requests)


def test_chain_down_keeps_the_last_good_copy_and_exits_nonzero(tmp_path):
    _update(tmp_path, Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz()))
    before = {r["name"]: r for r in iri_indices.read_state(tmp_path)}
    rc, lines = _update(tmp_path, Chain(), now=T + 86400)
    assert rc == 2
    assert {r["name"]: r for r in iri_indices.read_state(tmp_path)} == before
    assert any("apf107.dat" in ln and "500" in ln for ln in lines)


def test_a_bad_file_never_replaces_a_good_one(tmp_path):
    _update(tmp_path, Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz()))
    rc, lines = _update(tmp_path, Chain(apf107_dat=b"404\n",
                                        ig_rz_dat=igrz(last=(1, 2026))),
                        now=T + iri_indices.FRESH_S)
    assert rc == 2
    recs = {r["name"]: r for r in iri_indices.read_state(tmp_path)}
    assert recs["apf107.dat"]["body"] == apf(TODAY).decode()
    assert recs["ig_rz.dat"]["body"] == igrz().decode()
    assert any("rejected" in ln and "only 4 bytes" in ln for ln in lines)


def test_one_file_failing_still_updates_the_other(tmp_path):
    rc, _ = _update(tmp_path, Chain(ig_rz_dat=igrz()))
    assert rc == 1
    assert [r["name"] for r in iri_indices.read_state(tmp_path)] == ["ig_rz.dat"]


# Hourly retry (2026-12-18): wd30's daily fetch began during a CHAIN outage and never
# held a copy, though CHAIN answered briefly around 12-10.  The timer now runs hourly;
# a file whose kept copy came from this source within FRESH_S is not fetched again.
def test_a_fresh_copy_from_the_source_is_not_fetched_again(tmp_path):
    _update(tmp_path, Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz()))
    chain = Chain()
    rc, lines = _update(tmp_path, chain, now=T + 3600)
    assert rc == 0 and chain.requests == []
    assert any("not fetched" in ln for ln in lines)


def test_a_copy_older_than_fresh_s_is_fetched_again(tmp_path):
    _update(tmp_path, Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz()))
    chain = Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz())
    _update(tmp_path, chain, now=T + iri_indices.FRESH_S + 1)
    assert len(chain.requests) == 2


def test_a_seeded_copy_does_not_stop_the_hourly_retry(tmp_path):
    iri_indices._write(tmp_path, {"name": "ig_rz.dat", "body": igrz().decode(),
                                  "sha256": "x", "fetched_utc": T,
                                  "source": "seed: AC0G/B4 copy"})
    chain = Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz())
    _update(tmp_path, chain, now=T + 3600)
    assert [r.full_url.rsplit("/", 1)[-1] for r in chain.requests] == [
        "apf107.dat", "ig_rz.dat"]


def test_only_the_file_that_failed_is_retried_next_hour(tmp_path):
    _update(tmp_path, Chain(ig_rz_dat=igrz()))
    chain = Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz())
    rc, _ = _update(tmp_path, chain, now=T + 3600)
    assert rc == 0
    assert [r.full_url.rsplit("/", 1)[-1] for r in chain.requests] == ["apf107.dat"]


def test_an_older_copy_from_chain_does_not_replace_a_newer_one(tmp_path):
    _update(tmp_path, Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz()))
    rc, lines = _update(tmp_path, Chain(apf107_dat=apf(TODAY - timedelta(days=2)),
                                        ig_rz_dat=igrz(created=TODAY - timedelta(days=5))),
                        now=T + iri_indices.FRESH_S)
    assert rc == 0
    recs = {r["name"]: r for r in iri_indices.read_state(tmp_path)}
    assert recs["apf107.dat"]["body"] == apf(TODAY).decode()
    assert recs["ig_rz.dat"]["body"] == igrz().decode()
    assert sum("older than the copy kept" in ln for ln in lines) == 2


def test_an_oversized_answer_is_refused(tmp_path, monkeypatch):
    monkeypatch.setattr(iri_indices, "MAX_BYTES", 5000)
    rc, lines = _update(tmp_path, Chain(apf107_dat=apf(TODAY, pad=6000), ig_rz_dat=igrz()))
    assert rc == 1
    assert any("more than 5000 bytes" in ln for ln in lines)
    assert [r["name"] for r in iri_indices.read_state(tmp_path)] == ["ig_rz.dat"]


def test_read_state_skips_a_corrupt_record(tmp_path):
    _update(tmp_path, Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz()))
    (tmp_path / "apf107.dat.json").write_text("{not json")
    lines = []
    assert [r["name"] for r in iri_indices.read_state(tmp_path, out=lines.append)] == \
        ["ig_rz.dat"]
    assert lines and "apf107.dat" in lines[0]


def test_read_state_of_a_missing_dir_is_empty(tmp_path):
    assert iri_indices.read_state(tmp_path / "nope") == []


def test_cli_iri_fetch_writes_the_state_dir(tmp_path, monkeypatch):
    chain = Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz())
    monkeypatch.setattr(iri_indices, "_default_urlopen", chain)
    monkeypatch.setattr(iri_indices, "_now", lambda: T)
    assert cli.main(["iri-fetch", "--state-dir", str(tmp_path)]) == 0
    assert len(iri_indices.read_state(tmp_path)) == 2
    monkeypatch.setattr(iri_indices, "_default_urlopen", Chain())
    monkeypatch.setattr(iri_indices, "_now", lambda: T + iri_indices.FRESH_S)
    assert cli.main(["iri-fetch", "--state-dir", str(tmp_path)]) == 1
    assert len(iri_indices.read_state(tmp_path)) == 2


# --- the iri_indices public table ------------------------------------------------------------------

def _state(tmp_path, **files):
    _update(tmp_path, Chain(**files))
    return iri_indices.read_state(tmp_path)


def test_build_iri_indices_rows(tmp_path):
    rows = publish.build_iri_indices(_state(tmp_path, apf107_dat=apf(TODAY), ig_rz_dat=igrz()),
                                     T + 3600)
    assert [r["name"] for r in rows] == ["apf107.dat", "ig_rz.dat"]
    ig = rows[1]
    assert ig["body"] == igrz().decode()
    assert ig["sha256"] == hashlib.sha256(igrz()).hexdigest()
    assert (ig["fetched_utc"], ig["built_at_utc"]) == (T, T + 3600)
    assert (ig["covers_to"], ig["created"]) == ("2028-12", "2026-12-14")
    assert rows[0]["covers_to"] == "2026-12-14" and rows[0]["created"] == ""
    assert [c for c, _ in publish.SCHEMAS["iri_indices"]] == list(ig)


def test_a_copy_gone_stale_since_its_fetch_is_left_out(tmp_path):
    recs = _state(tmp_path, apf107_dat=apf(TODAY), ig_rz_dat=igrz())
    lines = []
    rows = publish.build_iri_indices(recs, T + 12 * 86400, out=lines.append)
    assert [r["name"] for r in rows] == ["ig_rz.dat"]
    assert any("apf107.dat" in ln and "days old" in ln for ln in lines)


def test_build_all_carries_iri_indices_only_when_a_good_copy_exists(tmp_path):
    src = FakeSource(solution=[], transmitter=[], receiver=[_rx("W1AW")])
    source = publish.read_source(src)
    assert "iri_indices" not in publish.build_all(source, T)
    source["iri_indices"] = _state(tmp_path, apf107_dat=apf(TODAY), ig_rz_dat=igrz())
    assert len(publish.build_all(source, T)["iri_indices"]) == 2
    source["iri_indices"] = iri_indices.read_state(tmp_path / "empty")
    assert "iri_indices" not in publish.build_all(source, T)


def test_publish_replaces_iri_indices_whole_and_bodies_survive_the_trip(tmp_path):
    srv = FakeServer(tables={"iri_indices": [{"name": "old"}]})
    rows = publish.build_iri_indices(_state(tmp_path, apf107_dat=apf(TODAY), ig_rz_dat=igrz()), T)
    fails = publish.publish(dict(_core_tables(), iri_indices=rows), [H1], "sigmondb_publisher",
                            PASSWORD, urlopen=Router({H1: srv}), out=lambda s: None)
    assert fails == []
    got = {r["name"]: r for r in srv.tables["iri_indices"]}
    assert got["ig_rz.dat"]["body"].encode() == igrz()
    assert hashlib.sha256(got["apf107.dat"]["body"].encode()).hexdigest() == \
        got["apf107.dat"]["sha256"]


def test_an_empty_state_dir_leaves_the_public_copy_alone(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "xdg"))
    # FakeServer holds only replace-whole tables: the history reads fail, as upstream's test.
    src = _AggFails(("ionosphere",), solution=[], transmitter=[], receiver=[_rx("W1AW")])
    monkeypatch.setattr(cli, "connect", lambda conf: src)
    srv = FakeServer(tables={"iri_indices": [{"name": "kept"}]})
    monkeypatch.setattr(publish, "_default_urlopen", Router({H1: srv}))
    monkeypatch.setenv("CH_PUB_USER", "sigmondb_publisher")
    monkeypatch.setenv("CH_PUB_PASSWORD", PASSWORD)
    monkeypatch.setenv("CH_PUB_HOSTS", H1)
    assert cli.main(["publish", "--iri-dir", str(tmp_path / "none")]) == 0
    assert srv.tables["iri_indices"] == [{"name": "kept"}]
    _update(tmp_path, Chain(apf107_dat=apf(TODAY), ig_rz_dat=igrz()))
    monkeypatch.setattr(publish, "now_utc", lambda: T)
    assert cli.main(["publish", "--iri-dir", str(tmp_path)]) == 0
    assert [r["name"] for r in srv.tables["iri_indices"]] == ["apf107.dat", "ig_rz.dat"]


# --- the units ------------------------------------------------------------------------------------

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _read(name):
    with open(os.path.join(ROOT, name)) as f:
        return f.read()


def test_the_fetch_unit_runs_hourly_as_wsprdaemon_with_its_own_state_dir():
    svc, tmr = _read("sigmondb-iri-fetch.service"), _read("sigmondb-iri-fetch.timer")
    assert "User=wsprdaemon" in svc and "Type=oneshot" in svc
    assert "ExecStart=/opt/wsprdaemon-server/venv/bin/python -m sigmondb iri-fetch" in svc
    assert "StateDirectory=sigmondb-iri" in svc
    assert iri_indices.STATE_DIR == "/var/lib/sigmondb-iri"
    assert "OnCalendar=hourly" in tmr and "Persistent=true" in tmr
    assert "Unit=sigmondb-iri-fetch.service" in tmr
