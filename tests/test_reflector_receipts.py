"""Gateway receipts: ReceiptLog appends one line per tarball to
/home/<login>/receipts/YYYY-MM-DD.tsv.

Run with:  python3 -m pytest tests/test_reflector_receipts.py -v
"""
from __future__ import annotations

import hashlib
import logging
import os
import sys
import threading
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

import wsprdaemon_reflector as rf  # noqa: E402

NOW = 1766102400.0  # 2025-12-19T00:00:00Z


def _clock():
    return NOW


def _mk(home, login, name=b"a.tbz", data=b"abc"):
    up = home / login / "uploads"
    up.mkdir(parents=True, exist_ok=True)
    p = up / name.decode()
    p.write_bytes(data)
    return str(p)


def _log(home, **kw):
    return rf.ReceiptLog(home_dir=home, clock=_clock, **kw)


def test_record_appends_one_line_with_hash_and_size(tmp_path):
    p = _mk(tmp_path, "alice")
    _log(tmp_path).record(p, "queued")
    got = (tmp_path / "alice" / "receipts" / "2025-12-19.tsv").read_text()
    assert got == ("2025-12-19T00:00:00Z\talice\ta.tbz\t3\t"
                   + hashlib.sha256(b"abc").hexdigest() + "\tqueued\n")


def test_receipts_dir_0755_and_file_0644(tmp_path):
    old = os.umask(0o077)
    try:
        p = _mk(tmp_path, "alice")
        _log(tmp_path).record(p, "queued")
    finally:
        os.umask(old)
    d = tmp_path / "alice" / "receipts"
    assert (d.stat().st_mode & 0o777) == 0o755
    assert ((d / "2025-12-19.tsv").stat().st_mode & 0o777) == 0o644


def test_two_records_same_day_append_not_overwrite(tmp_path):
    p = _mk(tmp_path, "alice")
    q = _mk(tmp_path, "alice", b"b.tbz", b"xyz")
    r = _log(tmp_path)
    r.record(p, "queued")
    r.record(q, "corrupt")
    lines = (tmp_path / "alice" / "receipts" / "2025-12-19.tsv").read_text().splitlines()
    assert len(lines) == 2
    assert lines[0].split("\t")[2] == "a.tbz" and lines[1].split("\t")[5] == "corrupt"


def test_noisegraphs_gets_receipts_like_any_login(tmp_path):
    p = _mk(tmp_path, "noisegraphs")
    _log(tmp_path).record(p, "queued")
    assert (tmp_path / "noisegraphs" / "receipts" / "2025-12-19.tsv").exists()


def test_record_never_raises_and_warns_once_per_streak(tmp_path, caplog):
    p = _mk(tmp_path, "alice")
    (tmp_path / "alice" / "receipts").write_text("in the way")
    r = _log(tmp_path)
    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            r.record(p, "queued")
    warns = [x for x in caplog.records if x.levelno == logging.WARNING]
    assert len(warns) == 1
    assert r.failures == 3
    (tmp_path / "alice" / "receipts").unlink()
    r.record(p, "queued")
    assert r.failures == 0
    assert (tmp_path / "alice" / "receipts" / "2025-12-19.tsv").exists()


def test_unknown_login_path_writes_nothing(tmp_path):
    other = tmp_path / "elsewhere"
    other.mkdir()
    f = other / "a.tbz"
    f.write_bytes(b"abc")
    _log(tmp_path).record(str(f), "queued")
    assert not list(tmp_path.rglob("*.tsv"))
    assert not list(tmp_path.rglob("receipts"))


def test_prune_deletes_older_than_retain_days_hourly_only(tmp_path):
    d = tmp_path / "alice" / "receipts"
    d.mkdir(parents=True)
    for n in ("2025-12-04.tsv", "2025-12-05.tsv"):
        (d / n).write_text("x\n")
    t = [NOW]
    r = rf.ReceiptLog(home_dir=tmp_path, retain_days=14, clock=lambda: t[0])
    r.prune()
    assert not (d / "2025-12-04.tsv").exists()
    assert (d / "2025-12-05.tsv").exists()
    (d / "2025-12-01.tsv").write_text("x\n")
    t[0] += 3599
    r.prune()
    assert (d / "2025-12-01.tsv").exists()
    t[0] += 2
    r.prune()
    assert not (d / "2025-12-01.tsv").exists()


def test_symlinked_uploads_maps_to_login(tmp_path):
    real = tmp_path / "store" / "bob-up"
    real.mkdir(parents=True)
    (real / "a.tbz").write_bytes(b"abc")
    (tmp_path / "home" / "bob").mkdir(parents=True)
    (tmp_path / "home" / "bob" / "uploads").symlink_to(real)
    files = list(rf.scan_upload_dirs(threading.Event(), home_dir=tmp_path / "home"))
    assert files
    assert rf.receipt_login(str(Path(files[0]))) == "bob"


def test_scanner_never_yields_receipts_files(tmp_path):
    _mk(tmp_path, "alice")
    rd = tmp_path / "alice" / "receipts"
    rd.mkdir()
    (rd / "x.tsv").write_text("x")
    (rd / "y.tbz").write_bytes(b"y")
    files = list(rf.scan_upload_dirs(threading.Event(), home_dir=tmp_path))
    assert files and all("receipts" not in f for f in files)


def test_symlinked_receipts_dir_refused_target_untouched(tmp_path):
    p = _mk(tmp_path, "alice")
    target = tmp_path / "victim"
    target.mkdir(mode=0o700)
    (tmp_path / "alice" / "receipts").symlink_to(target)
    r = _log(tmp_path)
    r.record(p, "queued")
    assert not list(target.iterdir())
    assert (target.stat().st_mode & 0o777) == 0o700
    assert r.failures == 1


def test_symlinked_day_file_refused_target_untouched(tmp_path):
    p = _mk(tmp_path, "alice")
    rd = tmp_path / "alice" / "receipts"
    rd.mkdir()
    victim = tmp_path / "victim.txt"
    victim.write_text("keep\n")
    victim.chmod(0o600)
    (rd / "2025-12-19.tsv").symlink_to(victim)
    r = _log(tmp_path)
    r.record(p, "queued")
    assert victim.read_text() == "keep\n"
    assert (victim.stat().st_mode & 0o777) == 0o600
    assert r.failures == 1


def test_name_with_newline_or_tab_writes_no_line(tmp_path):
    r = _log(tmp_path)
    for bad in ("a\nb.tbz", "a\tb.tbz", "a\rb.tbz"):
        p = _mk(tmp_path, "alice", bad.encode())
        r.record(p, "queued")
    assert not list((tmp_path / "alice").glob("receipts/*.tsv"))
    assert r.failures == 3
