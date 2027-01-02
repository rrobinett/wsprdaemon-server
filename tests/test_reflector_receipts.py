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


# ---- Task 2: wiring into FileScanner ----

def _scanner(tmp_path, dests=("A", "B"), **extra):
    cfg = {
        'queue_base_dir': str(tmp_path / "queues"),
        'destinations': [{'name': n} for n in dests],
        'scan_interval': 1,
        'receipts_home_dir': str(tmp_path / "home"),
    }
    cfg.update(extra)
    full = dict(rf.DEFAULT_CONFIG)
    full.update(cfg)
    (tmp_path / "queues").mkdir(exist_ok=True)
    return rf.FileScanner(full, threading.Event(), mock.Mock())


def _receipt_lines(tmp_path, login="alice"):
    d = tmp_path / "home" / login / "receipts"
    out = []
    if d.exists():
        for f in sorted(d.glob("*.tsv")):
            out += f.read_text().splitlines()
    return out


def test_process_file_writes_queued_receipt_before_unlink(tmp_path):
    s = _scanner(tmp_path)
    p = _mk(tmp_path / "home", "alice")
    seen = []
    real = os.unlink

    def spy(path, *a, **k):
        if str(path) == p:
            seen.append(list(_receipt_lines(tmp_path)))
        return real(path, *a, **k)

    with mock.patch.object(rf.os, "unlink", spy):
        s.process_file(p)
    assert len(seen) == 1 and len(seen[0]) == 1
    assert seen[0][0].split("\t")[5] == "queued"
    assert not os.path.exists(p)


def test_partial_queue_writes_no_receipt_then_exactly_one(tmp_path):
    s = _scanner(tmp_path)
    p = _mk(tmp_path / "home", "alice")
    real_mkdir = Path.mkdir

    def bad_mkdir(self, *a, **k):
        if self.name == "B":
            raise OSError(5, "boom")
        return real_mkdir(self, *a, **k)

    with mock.patch.object(Path, "mkdir", bad_mkdir):
        s.process_file(p)
    assert os.path.exists(p)
    assert _receipt_lines(tmp_path) == []
    s.process_file(p)
    lines = _receipt_lines(tmp_path)
    assert len(lines) == 1 and lines[0].split("\t")[5] == "queued"
    assert not os.path.exists(p)


def test_corrupt_writes_corrupt_receipt_before_delete(tmp_path):
    s = _scanner(tmp_path)
    p = _mk(tmp_path / "home", "alice")
    seen = []
    real = os.unlink

    def spy(path, *a, **k):
        if str(path) == p:
            seen.append(list(_receipt_lines(tmp_path)))
        return real(path, *a, **k)

    with mock.patch.object(rf.os, "unlink", spy):
        s.delete_corrupt_file(p, "a.tbz", "bad tar")
    assert len(seen) == 1 and seen[0][0].split("\t")[5] == "corrupt"
    assert not os.path.exists(p)


def test_corrupt_receipt_before_quarantine(tmp_path):
    q = tmp_path / "quar"
    q.mkdir()
    s = _scanner(tmp_path, quarantine_dir=str(q))
    p = _mk(tmp_path / "home", "alice")
    s.delete_corrupt_file(p, "a.tbz", "bad tar")
    assert (q / "a.tbz").exists()
    assert _receipt_lines(tmp_path)[0].split("\t")[5] == "corrupt"


def _snapshot(tmp_path):
    q = tmp_path / "queues"
    return sorted((str(f.relative_to(q)), f.read_bytes()) for f in q.rglob("*") if f.is_file())


def test_receipt_failure_still_queues_and_deletes(tmp_path):
    s = _scanner(tmp_path)
    (tmp_path / "home" / "alice").mkdir(parents=True)
    p = _mk(tmp_path / "home", "alice")
    # a regular file where the receipts dir should be: every record fails
    (tmp_path / "home" / "alice" / "receipts").write_text("x")
    s.process_file(p)
    assert not os.path.exists(p)
    assert [n for n, _ in _snapshot(tmp_path)] == ["A/@alice@a.tbz", "B/@alice@a.tbz"]
    assert s.receipts.failures >= 1


def test_receipts_disabled_writes_nothing(tmp_path):
    s = _scanner(tmp_path, receipts_enabled=False)
    assert s.receipts is None
    p = _mk(tmp_path / "home", "alice")
    s.process_file(p)
    assert not os.path.exists(p)
    assert not (tmp_path / "home" / "alice" / "receipts").exists()
    assert len(_snapshot(tmp_path)) == 2


def test_legacy_behaviour_unchanged_with_receipts(tmp_path):
    res = {}
    for flag in (True, False):
        base = tmp_path / str(flag)
        base.mkdir()
        s = _scanner(base, receipts_enabled=flag)
        ps = [_mk(base / "home", "alice", b"a.tbz", b"abc"),
              _mk(base / "home", "bob", b"b.tbz", b"defg")]
        for p in ps:
            s.process_file(p)
        res[flag] = (_snapshot(base), [os.path.exists(p) for p in ps])
    assert res[True] == res[False]


def test_run_cycle_prunes(tmp_path):
    s = _scanner(tmp_path)
    s.receipts = mock.Mock()
    with mock.patch.object(s, "scan_and_queue", lambda: s.stop_event.set()):
        s.run()
    s.receipts.prune.assert_called_once()


def test_version_is_2_8_0():
    assert rf.VERSION == "2.8.0"


def test_symlinked_upload_refused_no_hash_oracle(tmp_path):
    _mk(tmp_path, "alice")
    secret = tmp_path / "secret"
    secret.write_bytes(b"root only")
    link = tmp_path / "alice" / "uploads" / "x.tbz"
    link.symlink_to(secret)
    r = _log(tmp_path)
    r.record(str(link), "corrupt")
    assert not list((tmp_path / "alice").glob("receipts/*.tsv"))
    assert r.failures == 1


def test_fifo_and_directory_uploads_refused_without_hang(tmp_path):
    _mk(tmp_path, "alice")
    up = tmp_path / "alice" / "uploads"
    os.mkfifo(up / "y.tbz")
    (up / "z.tbz").mkdir()
    r = _log(tmp_path)
    r.record(str(up / "y.tbz"), "corrupt")
    r.record(str(up / "z.tbz"), "corrupt")
    assert not list((tmp_path / "alice").glob("receipts/*.tsv"))
    assert r.failures == 2


# ---- Final review: G1 (no chmod on an existing dir), G2 (streak per login) ----

def test_existing_receipts_dir_mode_left_alone(tmp_path):
    p = _mk(tmp_path, "alice")
    rd = tmp_path / "alice" / "receipts"
    rd.mkdir()
    rd.chmod(0o750)
    r = _log(tmp_path)
    r.record(p, "queued")
    assert (rd.stat().st_mode & 0o777) == 0o750
    assert (rd / "2025-12-19.tsv").exists()
    assert r.failures == 0


def test_existing_day_file_mode_left_alone(tmp_path):
    p = _mk(tmp_path, "alice")
    rd = tmp_path / "alice" / "receipts"
    rd.mkdir()
    rd.chmod(0o755)
    f = rd / "2025-12-19.tsv"
    f.write_text("")
    f.chmod(0o640)
    _log(tmp_path).record(p, "queued")
    assert (f.stat().st_mode & 0o777) == 0o640
    assert len(f.read_text().splitlines()) == 1


def test_broken_login_interleaved_with_healthy_warns_once(tmp_path, caplog):
    a = _mk(tmp_path, "alice")
    (tmp_path / "alice" / "receipts").write_text("in the way")
    b = _mk(tmp_path, "bob")
    r = _log(tmp_path)
    with caplog.at_level(logging.WARNING):
        for _ in range(2):
            r.record(a, "queued")
            r.record(b, "queued")
    warns = [x for x in caplog.records if x.levelno == logging.WARNING]
    assert len(warns) == 1
    assert r.failures == 2
    assert r.failures_by_login == {"alice": 2}
    assert len((tmp_path / "bob" / "receipts" / "2025-12-19.tsv").read_text().splitlines()) == 2


# ---- Final review: G4 (a login-writable receipts dir cannot stall or
# redirect root).  st_uid checks compare against os.geteuid(), which in
# these tests is the test process's own euid, so tmp_path dirs count as
# "owned by the reflector".

def test_fifo_at_day_file_name_refused_without_hang(tmp_path):
    p = _mk(tmp_path, "alice")
    rd = tmp_path / "alice" / "receipts"
    rd.mkdir(mode=0o755)
    os.mkfifo(rd / "2025-12-19.tsv")
    r = _log(tmp_path)
    t = threading.Thread(target=r.record, args=(p, "queued"), daemon=True)
    t.start()
    t.join(5)
    assert not t.is_alive()
    assert r.failures == 1


def test_hard_linked_day_file_refused_target_untouched(tmp_path):
    p = _mk(tmp_path, "alice")
    rd = tmp_path / "alice" / "receipts"
    rd.mkdir(mode=0o755)
    victim = tmp_path / "victim.txt"
    victim.write_text("keep\n")
    os.link(victim, rd / "2025-12-19.tsv")
    r = _log(tmp_path)
    r.record(p, "queued")
    assert victim.read_text() == "keep\n"
    assert r.failures == 1


def test_world_writable_receipts_dir_refused(tmp_path):
    p = _mk(tmp_path, "alice")
    rd = tmp_path / "alice" / "receipts"
    rd.mkdir()
    rd.chmod(0o777)
    r = _log(tmp_path)
    r.record(p, "queued")
    assert not list(rd.iterdir())
    assert (rd.stat().st_mode & 0o777) == 0o777
    assert r.failures == 1


def test_receipts_dir_owned_by_euid_0755_writes(tmp_path):
    p = _mk(tmp_path, "alice")
    rd = tmp_path / "alice" / "receipts"
    rd.mkdir()
    rd.chmod(0o755)
    assert rd.stat().st_uid == os.geteuid()
    r = _log(tmp_path)
    r.record(p, "queued")
    assert len((rd / "2025-12-19.tsv").read_text().splitlines()) == 1
    assert r.failures == 0
