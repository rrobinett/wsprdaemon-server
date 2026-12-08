"""TruncatingFileHandler trims a log that holds bytes that are not UTF-8.

wd30 2026-12-08: one cut multi-byte character (a lone 0xe2) in wsprdaemon_server.log made every
truncation raise UnicodeDecodeError; the log grew to 58 MB past its 10 MB cap and the server printed
"Error truncating log file" ~20,000 times a day.  Truncation works on bytes, so no byte can stop it.
"""
import importlib
import logging
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

MODULES = ["wsprdaemon_server", "wsprnet_scraper", "wsprdaemon_reflector"]


def _handler_class(name):
    try:
        mod = importlib.import_module(name)
    except ImportError as e:  # a module's heavy dependency missing here
        pytest.skip(f"{name}: {e}")
    return mod.TruncatingFileHandler


def _bad_log(path, n=400):
    with open(path, "wb") as f:
        for i in range(n):
            f.write(b"[2026-11-26 01:52:14] INFO: line %04d \xe2\x86\x92 ok\n" % i)
            if i == 10:
                f.write(b"[2026-11-26 01:52:14] INFO: cut here \xe2[2026-11-25 22:59:1\n")


@pytest.mark.parametrize("name", MODULES)
def test_truncates_a_log_with_invalid_utf8(name, tmp_path, capsys):
    cls = _handler_class(name)
    path = tmp_path / "x.log"
    _bad_log(path)
    before = os.path.getsize(path)
    h = cls(str(path), max_bytes=1000, keep_ratio=0.75)
    try:
        h.truncate_file()
    finally:
        h.close()
    after = os.path.getsize(path)
    assert after < before
    assert "Error truncating" not in capsys.readouterr().out
    data = path.read_bytes()
    assert data.endswith(b"line 0399 \xe2\x86\x92 ok\n")   # the newest line kept whole
    assert b"line 0000 " not in data                         # the oldest dropped
    assert data.startswith(b"[Log truncated")


@pytest.mark.parametrize("name", MODULES)
def test_emit_keeps_the_log_under_its_cap(name, tmp_path, capsys):
    cls = _handler_class(name)
    path = tmp_path / "y.log"
    _bad_log(path)
    h = cls(str(path), max_bytes=4000, keep_ratio=0.75)
    h.setFormatter(logging.Formatter("%(message)s"))
    try:
        h.emit(logging.makeLogRecord({"msg": "new → record", "levelno": logging.INFO,
                                      "levelname": "INFO"}))
    finally:
        h.close()
    assert os.path.getsize(path) <= 4000
    assert path.read_bytes().endswith("new → record\n".encode())
    assert "Error" not in capsys.readouterr().out


@pytest.mark.parametrize("name", MODULES)
def test_appends_land_after_truncation(name, tmp_path):
    """The handler's open stream must keep writing to the same file after a truncation."""
    cls = _handler_class(name)
    path = tmp_path / "z.log"
    _bad_log(path)
    h = cls(str(path), max_bytes=10**9, keep_ratio=0.5)
    h.setFormatter(logging.Formatter("%(message)s"))
    try:
        h.truncate_file()
        h.emit(logging.makeLogRecord({"msg": "after", "levelno": logging.INFO, "levelname": "INFO"}))
        h.flush()
    finally:
        h.close()
    data = path.read_bytes()
    assert data.endswith(b"after\n")
    assert b"\x00" not in data
