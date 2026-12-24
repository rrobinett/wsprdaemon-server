"""A SigMonD station's spots reach wsprnet and PSKReporter naming SigMonD.

Ledger item spot-software-name-sigmond (Michael, 2026-12-18).  A SigMonD
station's hs-uploader adds two keys to uploads_config.txt:

    CLIENT_SOFTWARE=SigMonD
    CLIENT_SOFTWARE_VERSION=3.99

and leaves CLIENT_VERSION as it was.  The server then stores the spot's
`version` as `SigMonD_3.99`, wsprnet_forwarder posts that as it stands, and
pskreporter_forwarder reports "SigMonD 3.99" for that receiver.

⛔ Everything else is unchanged: a tar without the keys (every wsprdaemon
classic station) stores its bare CLIENT_VERSION, wsprnet still gets
`WD_<version>`, and PSKReporter still gets PSKREPORTER_FORWARD_SOFTWARE.
"""
import io
import json
import os
import sys
import tarfile
import types as _types
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
for _mod in ('clickhouse_connect', 'clickhouse_driver'):
    if _mod not in sys.modules:
        _stub = _types.ModuleType(_mod)
        _stub.Client = object
        _stub.get_client = lambda **kw: None
        sys.modules[_mod] = _stub

import wsprdaemon_server as ws  # noqa: E402
import wsprnet_forwarder as wf  # noqa: E402
import pskreporter_forwarder as pf  # noqa: E402

UTC = timezone.utc
SPOT_PATH = "wspr/spots/AC0G=ND_EN16ov/KA9Q_DXE/20/260518_1230_spots.txt"
SPOT_LINE = (
    b'260518 1230 5 -12 0.3 14.097150 K1ABC FN42 33 0 '
    b'1 50 4500 100 0 1 0 1 -125.5 -124.0 '
    b'20 EN16ov AC0G/ND 2000 270.5 41.0 -71.0 90.5 41.0 -73.0 '
    b'0.0 0.0 0 1\n')
FT8_PATH = "ft8/AC0G=ND_EN16ov/KA9Q_DXE/20/260518_1230_ft8.jsonl"
FT8_ROW = json.dumps({"time": "2026-05-18 12:30:00", "mode": "ft8",
                      "rx_sign": "AC0G/ND", "rx_loc": "EN16ov",
                      "tx_call": "K1ABC", "grid": "FN42",
                      "frequency": 14075000, "snr_db": -12}).encode() + b"\n"

CLASSIC_CFG = b"CLIENT_VERSION=3.3.1\nUPLOADS_WSPRNET_LINE_FORMAT_VERSION=1\n"
SIGMOND_CFG = (b"CLIENT_VERSION=4.0\nUPLOADS_WSPRNET_LINE_FORMAT_VERSION=1\n"
               b"CLIENT_SOFTWARE=SigMonD\nCLIENT_SOFTWARE_VERSION=3.99\n")


def _tar(tmp, members):
    p = tmp / "t.tbz"
    with tarfile.open(p, "w:bz2") as tf:
        for name, data in members.items():
            ti = tarfile.TarInfo(name)
            ti.size = len(data)
            tf.addfile(ti, io.BytesIO(data))
    return p


def _cfg_dir(tmp_path, text: bytes) -> Path:
    d = tmp_path / "x"
    d.mkdir()
    (d / "uploads_config.txt").write_bytes(text)
    return d


# ---- reading the declaration ----


def test_declared_software_is_read(tmp_path):
    assert ws.get_client_software(_cfg_dir(tmp_path, SIGMOND_CFG)) == ("SigMonD", "3.99")


def test_classic_config_declares_nothing(tmp_path):
    assert ws.get_client_software(_cfg_dir(tmp_path, CLASSIC_CFG)) is None


def test_no_config_declares_nothing(tmp_path):
    assert ws.get_client_software(tmp_path) is None


@pytest.mark.parametrize("cfg", [
    b"CLIENT_SOFTWARE=SigMonD\n",                                  # no version
    b"CLIENT_SOFTWARE_VERSION=3.99\n",                             # no name
    b"CLIENT_SOFTWARE=Sig MonD\nCLIENT_SOFTWARE_VERSION=3.99\n",   # space
    b"CLIENT_SOFTWARE=SigMonD\nCLIENT_SOFTWARE_VERSION=3.99;x\n",  # junk
    b"CLIENT_SOFTWARE=WD\nCLIENT_SOFTWARE_VERSION=3.99\n",         # not ours to claim
    b"CLIENT_SOFTWARE=SigMonD\nCLIENT_SOFTWARE_VERSION=" + b"9" * 40 + b"\n",
])
def test_malformed_declaration_is_ignored(tmp_path, cfg):
    assert ws.get_client_software(_cfg_dir(tmp_path, cfg)) is None


def test_declared_spot_version():
    assert ws.declared_spot_version("4.0", ("SigMonD", "3.99")) == "SigMonD_3.99"
    assert ws.declared_spot_version("3.3.1", None) == "3.3.1"
    assert ws.declared_spot_version(None, None) is None


# ---- ingest, end to end through the tar ----


def test_sigmond_tar_stores_sigmond_version_on_each_spot(tmp_path):
    r = ws.extract_and_parse_tbz(
        _tar(tmp_path, {"uploads_config.txt": SIGMOND_CFG, SPOT_PATH: SPOT_LINE}),
        tmp_path / "w", None, None, None)
    assert [s["client_version"] for s in r[1]] == ["SigMonD_3.99"]
    assert ws.convert_spot_to_clickhouse(r[1][0])["version"] == "SigMonD_3.99"


def test_classic_tar_stores_its_bare_version(tmp_path):
    r = ws.extract_and_parse_tbz(
        _tar(tmp_path, {"uploads_config.txt": CLASSIC_CFG, SPOT_PATH: SPOT_LINE}),
        tmp_path / "w", None, None, None)
    assert [s["client_version"] for s in r[1]] == ["3.3.1"]


def test_sigmond_tar_marks_its_psk_rows(tmp_path):
    r = ws.extract_and_parse_tbz(
        _tar(tmp_path, {"uploads_config.txt": SIGMOND_CFG, FT8_PATH: FT8_ROW}),
        tmp_path / "w", ["ft8"], None, None)
    psk = r[3]
    assert [row["_software"] for row in psk] == ["SigMonD 3.99"]
    # ...which never reaches a psk.spots column.
    assert "_software" not in ws.convert_psk_spot_to_clickhouse(psk[0])
    [decl] = ws.psk_software_rows(psk)
    assert (decl["key"], decl["software"]) == ("AC0G/ND", "SigMonD 3.99")


def test_classic_tar_marks_no_psk_rows(tmp_path):
    r = ws.extract_and_parse_tbz(
        _tar(tmp_path, {"uploads_config.txt": CLASSIC_CFG, FT8_PATH: FT8_ROW}),
        tmp_path / "w", ["ft8"], None, None)
    assert all("_software" not in row for row in r[3])
    assert ws.psk_software_rows(r[3]) == []


def test_psk_software_rows_are_one_per_receiver():
    rows = ([{"rx_sign": "AC0G/B1", "_software": "SigMonD 3.99"}] * 300
            + [{"rx_sign": "AC0G/B2", "_software": "SigMonD 3.99"}] * 300
            + [{"rx_sign": "K9XYZ"}])
    assert sorted(r["key"] for r in ws.psk_software_rows(rows)) == ["AC0G/B1", "AC0G/B2"]


class _Admin:
    def __init__(self):
        self.commands = []

    def query(self, sql):
        return _types.SimpleNamespace(result_rows=[])

    def command(self, sql):
        self.commands.append(sql)


def test_psk_software_table_orders_by_key_and_software():
    """A changed release must be a new row so ch-sync-peers replicates it
    (the same reason as the reporter tables' sorting key)."""
    a = _Admin()
    ws.setup_psk_software_table(a, {"clickhouse_psk_database": "psk"})
    sql = " ".join(a.commands[-1].split())
    assert "CREATE TABLE IF NOT EXISTS psk.software" in sql
    assert "ORDER BY (`key`, software)" in sql


def test_ch_sync_peers_replicates_psk_software():
    text = (ROOT / "ch-sync-peers.sh").read_text()
    tables_line = next(l for l in text.splitlines() if l.startswith("TABLES="))
    assert "psk.software" in tables_line.split()[-1] or " psk.software" in tables_line
    assert 'TABLE_TIME_COL[psk.software]="updated_at"' in text


def test_insert_psk_software_never_fails_the_flush():
    class _Boom:
        def execute(self, *a, **k):
            raise RuntimeError("down")
    assert ws.insert_psk_software(_Boom(), [{"key": "A", "software": "S",
                                             "updated_at": datetime.utcnow()}], "psk") is False
    assert ws.insert_psk_software(_Boom(), [], "psk") is True


# ---- wsprnet_forwarder ----


def _spotrow(version):
    return wf.SpotRow(**{**{f: None for f in wf.SpotRow.__dataclass_fields__},
                         "version": version})


@pytest.mark.parametrize("stored, sent", [
    ("SigMonD_3.99", "SigMonD_3.99"),
    ("SigMonD_3.95.1", "SigMonD_3.95.1"),
    ("SigMonD_3.99-rc", "SigMonD_3.99-rc"),
    # The classic path, exactly as before:
    ("3.3.1", "WD_3.3.1"),
    ("4.0", "WD_4.0"),
    ("", "WD_unknown"),
    (None, "WD_unknown"),
    ("WD_3.1", "WD_WD_3.1"),
])
def test_wsprnet_version(stored, sent):
    assert wf.wsprnet_version(_spotrow(stored)) == sent


# ---- pskreporter_forwarder ----


class _FakePsk:
    instances: list = []
    interval = 180

    def __init__(self, *, callsign, grid, antenna, software=None, dummy=False, tcp=False):
        self.callsign, self.grid, self.software = callsign, grid, software
        self.spots = []
        _FakePsk.instances.append(self)

    def spot(self, **kw):
        self.spots.append(kw)


@pytest.fixture
def fake_ftlib(monkeypatch):
    mod = _types.ModuleType("pskreporter")
    mod.PskReporter = _FakePsk
    _FakePsk.instances = []
    monkeypatch.setitem(sys.modules, "pskreporter", mod)
    monkeypatch.delenv("PSKREPORTER_FORWARD_SOFTWARE", raising=False)
    return _FakePsk


def _psk(rx, loc):
    return pf.PskRow(time=datetime(2026, 12, 18, 12, 0, tzinfo=UTC),
                     ingested_at=datetime(2026, 12, 18, 12, 0, 5, tzinfo=UTC),
                     mode="ft8", rx_sign=rx, rx_loc=loc, tx_call="K1ABC",
                     grid="FN42", frequency=14_075_000, snr_db=-12, dt=0.1)


def test_pskreporter_names_the_declared_software(fake_ftlib):
    cache = {}
    pf.forward_rows([_psk("AC0G/B4", "EM38ww"), _psk("K9XYZ", "EN52")],
                    psk_cache=cache, software={"AC0G/B4": "SigMonD 3.99"})
    by_call = {i.callsign: i.software for i in fake_ftlib.instances}
    assert by_call == {"AC0G/B4": "SigMonD 3.99", "K9XYZ": "WD_4.0"}
    # The classic receiver keeps its old cache key.
    assert ("K9XYZ", "EN52") in cache


def test_pskreporter_without_declarations_is_unchanged(fake_ftlib):
    cache = {}
    pf.forward_rows([_psk("AC0G/B4", "EM38ww")], psk_cache=cache)
    assert [i.software for i in fake_ftlib.instances] == ["WD_4.0"]
    assert list(cache) == [("AC0G/B4", "EM38ww")]


def test_a_new_release_gets_a_new_reporter_instance(fake_ftlib):
    cache = {}
    pf.forward_rows([_psk("AC0G/B4", "EM38ww")], psk_cache=cache,
                    software={"AC0G/B4": "SigMonD 3.98"})
    pf.forward_rows([_psk("AC0G/B4", "EM38ww")], psk_cache=cache,
                    software={"AC0G/B4": "SigMonD 3.99"})
    assert [i.software for i in fake_ftlib.instances] == ["SigMonD 3.98", "SigMonD 3.99"]


def test_load_declared_software():
    class _Ch:
        def execute(self, sql, params=None):
            assert "psk.software" in sql
            return [("AC0G/B4", "SigMonD 3.99"), ("", "x"), ("K1", "")]
    assert pf.load_declared_software(_Ch()) == {"AC0G/B4": "SigMonD 3.99"}


def test_load_declared_software_failure_is_empty():
    class _Ch:
        def execute(self, sql, params=None):
            raise RuntimeError("no table")
    assert pf.load_declared_software(_Ch()) == {}


# ---- 2026-12-24: one merged identity, receivers on different software ----

KFS_DECL = {"KFS/OMNI": {"call": "KFS", "grid": "CM87tj"},
            "KFS/NW": {"call": "KFS", "grid": "CM87tj"}}
KFS_SW = {"KFS/NW": "SigMonD 3.99"}          # OMNI declares nothing (WD 4.0)


def test_merged_receivers_on_different_software_share_ONE_instance(fake_ftlib):
    """ftlib dedups only inside an instance.  Two instances for one call
    sent PSKReporter every spot both receivers heard, twice."""
    cache = {}
    pf.forward_rows([_psk("KFS/OMNI", "CM87tj"), _psk("KFS/NW", "CM87tj")],
                    psk_cache=cache, overrides=KFS_DECL, software=KFS_SW)
    assert len(fake_ftlib.instances) == 1
    [inst] = fake_ftlib.instances
    assert (inst.callsign, inst.software) == ("KFS", "SigMonD 3.99")
    assert len(inst.spots) == 2     # both reach ftlib's spotEquals pool


def test_the_identitys_software_does_not_flip_between_passes(fake_ftlib):
    """A pass holding only the undeclared receiver's rows must reuse the
    same instance, or the pool splits across passes."""
    cache = {}
    pf.forward_rows([_psk("KFS/NW", "CM87tj")], psk_cache=cache,
                    overrides=KFS_DECL, software=KFS_SW)
    pf.forward_rows([_psk("KFS/OMNI", "CM87tj")], psk_cache=cache,
                    overrides=KFS_DECL, software=KFS_SW)
    assert len(fake_ftlib.instances) == 1


def test_software_for_identity_never_borrows_another_sites_declaration():
    assert pf.software_for_identity("KFS", KFS_DECL, KFS_SW) == "SigMonD 3.99"
    assert pf.software_for_identity("AC0G/B4", KFS_DECL, KFS_SW) is None
    assert pf.software_for_identity("KFS", KFS_DECL, {}) is None
