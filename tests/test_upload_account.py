"""upload_account: the gateway login travels in the queued name and is stored.

Run with:  python3 -m pytest tests/test_upload_account.py -v
"""
from __future__ import annotations

import io
import json
import os
import re
import subprocess
import sys
import tarfile
import threading
import types as _types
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

import wsprdaemon_reflector as rf  # noqa: E402
import wsprdaemon_server as ws  # noqa: E402

NOISE = ' '.join(['0'] * 12 + ['-120.5', '-130.25', '3'])


# ---------- the name ----------

@pytest.mark.parametrize('login,name,want', [
    ('K9TRV-2', 'K9TRV-2_270102_0000.tbz', 'K9TRV-2'),
    ('W0CWA_K', 'W0CWA_260102_0120_43.tbz', 'W0CWA_K'),
    ('noisegraphs', 'KP4MD_260102_0127_11.tbz', 'noisegraphs'),
    ('a.b', 'x.tbz', 'a.b'),
    # a sender claiming to be somebody else, in every shape
    ('EVIL', '@K9TRV-2@x.tbz', 'EVIL'),
    ('EVIL', '@@x.tbz', 'EVIL'),
    ('EVIL', '@.tbz', 'EVIL'),
    # no usable login: unknown, never the sender's claim
    (None, '@K9TRV-2@x.tbz', ''),
    ('bad login', '@K9TRV-2@x.tbz', ''),
    ('a@b', '@K9TRV-2@x.tbz', ''),
])
def test_server_reads_back_the_folder_login(login, name, want):
    q = rf.queued_name(name, login)
    assert q.endswith('.tbz') and '/' not in q and not q.startswith('.')
    assert ws.upload_account_from_name(q) == want


def test_a_name_from_an_older_gateway_is_unknown():
    assert ws.upload_account_from_name('K9TRV-2_270102_0000.tbz') == ''
    assert ws.upload_account_from_name('KP4MD@home_270102.tbz') == ''


def test_a_listed_relay_keeps_the_stations_login():
    q = rf.queued_name('@KC4AAA-2@a.tbz', 'relay', ['relay'])
    assert q == '@KC4AAA-2@a.tbz'


def test_a_listed_relay_without_a_login_in_the_name_is_the_relay():
    for name in ('KC4AAA-2_270102.tbz', '@@a.tbz', '@bad name@a.tbz'):
        assert ws.upload_account_from_name(rf.queued_name(name, 'relay', ['relay'])) == 'relay'


def test_an_unlisted_login_cannot_act_as_a_relay():
    assert ws.upload_account_from_name(
        rf.queued_name('@KC4AAA-2@a.tbz', 'EVIL', ['relay'])) == 'EVIL'


@pytest.mark.parametrize('login,relays', [('EVIL', []), ('relay', ['relay'])])
def test_a_very_long_name_still_fits_and_stays_distinct(login, relays):
    pre = '@KC4AAA@' if relays else ''
    a = rf.queued_name(pre + 'a' * 240 + '.tbz', login, relays)
    b = rf.queued_name(pre + 'a' * 239 + 'b.tbz', login, relays)
    assert a != b and max(len(a), len(b)) <= rf.QUEUED_NAME_MAX
    assert ws.upload_account_from_name(a) == ('KC4AAA' if relays else 'EVIL')
    assert a.endswith('.tbz')


# ---------- through the real scanner ----------

def _scanner(tmp_path, **cfg):
    config = dict(rf.DEFAULT_CONFIG, queue_base_dir=str(tmp_path / 'q'),
                  destinations=[{'name': 'WD10'}, {'name': 'WD30'}],
                  receipts_home_dir=str(tmp_path / 'home'), min_age_seconds=0, **cfg)
    return rf.FileScanner(config, threading.Event(), rf.QueueManager(config))


def _upload(tmp_path, login, name, data=b'x'):
    up = tmp_path / 'home' / login / 'uploads'
    up.mkdir(parents=True, exist_ok=True)
    (up / name).write_bytes(data)
    # what scan_upload_dirs records while it scans /home
    rf.UPLOAD_DIR_LOGIN[str(up)] = login
    return str(up / name)


def test_the_queue_names_the_login_and_the_receipt_keeps_the_upload_name(tmp_path):
    src = _upload(tmp_path, 'K9TRV-2', 'K9TRV-2_270102_0000.tbz')
    os.utime(src, (1_700_000_000, 1_700_000_000))
    _scanner(tmp_path).process_file(src)
    for dest in ('WD10', 'WD30'):
        got = list((tmp_path / 'q' / dest).iterdir())
        assert [p.name for p in got] == ['@K9TRV-2@K9TRV-2_270102_0000.tbz']
        assert got[0].stat().st_mtime == 1_700_000_000   # station liveness reads it
    assert not os.path.exists(src)
    receipt = next((tmp_path / 'home' / 'K9TRV-2' / 'receipts').iterdir()).read_text()
    assert receipt.split('\t')[1:3] == ['K9TRV-2', 'K9TRV-2_270102_0000.tbz']


def test_two_logins_using_one_file_name_both_arrive(tmp_path):
    # Before 2.8.0 the second was taken for the first and deleted.
    sc = _scanner(tmp_path)
    sc.process_file(_upload(tmp_path, 'AAA', 'same.tbz', b'one'))
    sc.process_file(_upload(tmp_path, 'BBB', 'same.tbz', b'two'))
    q = tmp_path / 'q' / 'WD30'
    assert {p.name: p.read_bytes() for p in q.iterdir()} == {
        '@AAA@same.tbz': b'one', '@BBB@same.tbz': b'two'}


def test_relay_logins_come_from_the_config(tmp_path):
    sc = _scanner(tmp_path, relay_logins=['relay'])
    sc.process_file(_upload(tmp_path, 'relay', '@KC4AAA-2@a.tbz'))
    assert [p.name for p in (tmp_path / 'q' / 'WD30').iterdir()] == ['@KC4AAA-2@a.tbz']


# ---------- through the real parser and inserts ----------

def _tar(path: Path, files: dict):
    with tarfile.open(path, 'w:bz2') as t:
        for name, text in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(text.encode())
            t.addfile(info, io.BytesIO(text.encode()))
    return path


FT8 = {'time': '2027-01-02T00:00:00Z', 'mode': 'ft8', 'tx_call': 'W1AW',
       'frequency': 14074000, 'upload_account': 'K9TRV-2'}   # a claim, to be ignored


def _parse(tmp_path, name):
    tbz = _tar(tmp_path / name, {
        'wspr/noise/K9TRV-2_EN82bi/KA9Q_0/20/K9TRV_KA9Q_0_20_20270102_000000_noise.txt': NOISE + '\n',
        'ft8/K9TRV-2_EN82bi/KA9Q_0/20/a_ft8.jsonl': json.dumps(FT8) + '\n'})
    _, spots, noise, psk, _, _ = ws.extract_and_parse_tbz(tbz, tmp_path / 'x', ['ft8'])
    return spots, noise, psk


@pytest.mark.parametrize('name,want', [('@EVIL@a.tbz', 'EVIL'), ('a.tbz', '')])
def test_rows_take_the_account_from_the_name_never_from_the_row(tmp_path, name, want):
    _, noise, psk = _parse(tmp_path, name)
    assert [r['upload_account'] for r in noise] == [want]
    assert [r['upload_account'] for r in psk] == [want]
    assert psk[0]['rx_sign'] == 'K9TRV-2'


class Client:
    def __init__(self):
        self.calls = []

    def execute(self, sql, data):
        self.calls.append((sql, data))

    def row(self, n=-1):
        sql, data = self.calls[n]
        return dict(zip(re.search(r'\((.*)\)', sql).group(1).split(','), data[0]))


SPOT = {'date': '270102', 'time': '0000', 'band': 20, 'rx_sign': 'K9TRV-2', 'tx_sign': 'W1AW',
        'freq_hz': 14097100, 'power_dbm': 23, 'snr': -10, 'rx_id': 'KA9Q_0', 'dt': 0.1,
        'upload_account': 'EVIL'}


def test_all_three_inserts_carry_the_account(tmp_path):
    _, noise, psk = _parse(tmp_path, '@EVIL@a.tbz')
    c = Client()
    assert ws.insert_spots(c, [dict(SPOT)], 'wsprdaemon', 'spots')
    assert ws.insert_noise(c, noise, 'wsprdaemon', 'noise')
    assert ws.insert_psk_spots(c, psk, 'psk', 'spots')
    assert [c.row(i)['upload_account'] for i in range(3)] == ['EVIL'] * 3


def test_a_table_that_refused_the_column_still_gets_its_rows():
    class Refuses:
        def command(self, sql):
            raise RuntimeError('not enough privileges')

    class Accepts:
        def command(self, sql):
            assert "ADD COLUMN IF NOT EXISTS `upload_account`" in sql
            assert "DEFAULT ''" in sql
    try:
        ws.ensure_upload_account(Refuses(), 'wsprdaemon', 'spots')
        c = Client()
        assert ws.insert_spots(c, [dict(SPOT)], 'wsprdaemon', 'spots')
        row = c.row()
        assert 'upload_account' not in row and row['tx_sign'] == 'W1AW' and row['rx_status'] == 'No Info'
    finally:
        ws.ensure_upload_account(Accepts(), 'wsprdaemon', 'spots')
    c = Client()
    ws.insert_spots(c, [dict(SPOT)], 'wsprdaemon', 'spots')
    assert c.row()['upload_account'] == 'EVIL'


# ---------- mismatches are reported, never dropped ----------

@pytest.mark.parametrize('account,reporter,ok', [
    ('K9TRV-2', 'K9TRV-2', True), ('K9TRV_4', 'K9TRV-4', True), ('W0CWA_K', 'W0CWA/K', True),
    ('N8GA-6M', 'N8GA', True), ('k9trv', 'K9TRV', True), ('EA8_DF4UE', 'EA8/DF4UE', True),
    ('EVIL', 'K9TRV-2', False), ('K9TR', 'K9TRV', False), ('a-relay', 'KC4AAA-2', False)])
def test_account_matches_reporter(account, reporter, ok):
    assert ws.account_matches_reporter(account, reporter) is ok


def test_a_mismatch_is_logged_once_a_day(monkeypatch):
    seen = []
    monkeypatch.setattr(ws, 'log', lambda m, level='INFO': seen.append((level, m)))
    monkeypatch.setattr(ws, '_mismatch_last_warned', {})
    rows = [{'upload_account': a, 'rx_sign': r} for a, r in (
        ('EVIL', 'K9TRV-2'), ('EVIL', 'K9TRV-2'), ('noisegraphs', 'KP4MD'), ('', 'KP4MD'),
        ('K9TRV-2', 'K9TRV-2'), ('EVIL', ''))]
    ws.warn_account_mismatches(rows)
    ws.warn_account_mismatches(rows)
    assert len(seen) == 1 and seen[0][0] == 'WARNING'
    assert 'EVIL' in seen[0][1] and 'K9TRV-2' in seen[0][1]
    ws._mismatch_last_warned[('EVIL', 'K9TRV-2')] = '2000-01-01'
    ws.warn_account_mismatches(rows)
    assert len(seen) == 2


def test_a_reporter_that_is_not_text_does_not_stop_ingest(monkeypatch):
    # psk rows are the sender's JSON: rx_sign can be any type
    monkeypatch.setattr(ws, '_mismatch_last_warned', {})
    ws.warn_account_mismatches([{'upload_account': 'A', 'rx_sign': v} for v in (5, ['x'], {}, None, 'B')])


# ---------- copying between servers that differ ----------

SYNC = (ROOT / 'ch-sync-peers.sh').read_text()


def _shared(local, peer):
    fn = re.search(r'^shared_cols\(\) \{.*?^\}', SYNC, re.M | re.S).group(0)
    return subprocess.run(['bash', '-c', fn + '\nshared_cols "$1" "$2"', 'x', local, peer],
                          capture_output=True, text=True, check=True).stdout.strip()


def test_sync_copies_only_columns_both_have():
    assert _shared('time, snr, upload_account', 'time, id, snr') == 'time, snr'
    assert _shared('time, snr', 'snr, time, upload_account') == 'time, snr'
    assert _shared('time, snr', 'time, snr') == 'time, snr'
    assert _shared('time, upload', 'time, upload_account') == 'time'
    assert _shared('a', 'b') == ''
