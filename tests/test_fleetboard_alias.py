"""Tests for fleetboard.alias: keyed public aliases and the private key file."""
from __future__ import annotations

import hashlib
import stat
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fleetboard.alias import KEY_FILE_ENV, alias, load_key  # noqa: E402


def test_alias_is_keyed_and_stable():
    a = alias("HOST", "10.0.0.5", b"k1")
    assert a == alias("HOST", "10.0.0.5", b"k1") and a.startswith("HOST-") and len(a) == 13
    assert a != alias("HOST", "10.0.0.5", b"k2")
    assert a[5:] != hashlib.sha256(b"10.0.0.5").hexdigest()[:8]


def test_alias_refuses_empty_key():
    with pytest.raises(ValueError):
        alias("RADIO", "x.local", b"")


def test_load_key_creates_private_file_once(tmp_path):
    p = tmp_path / "cfg" / "alias-key"
    k = load_key(p)
    assert len(k) == 32 and p.read_bytes() == k
    assert stat.S_IMODE(p.stat().st_mode) == 0o600
    assert stat.S_IMODE(p.parent.stat().st_mode) == 0o700
    assert load_key(p) == k


def test_load_key_reads_env_path(tmp_path, monkeypatch):
    p = tmp_path / "envkey"
    monkeypatch.setenv(KEY_FILE_ENV, str(p))
    k = load_key()
    assert p.exists() and load_key() == k


def test_load_key_refuses_a_short_key(tmp_path):
    p = tmp_path / "short"
    p.write_bytes(b"x" * 15)
    with pytest.raises(ValueError):
        load_key(p)
    p.write_bytes(b"x" * 16)
    assert load_key(p) == b"x" * 16
    p.write_bytes(b"")
    with pytest.raises(ValueError):
        load_key(p)
