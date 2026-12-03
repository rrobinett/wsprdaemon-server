"""Opaque public aliases for names that must not be published.

A radiod address or a hostname-shaped station name goes out as
<prefix>-<8 hex of HMAC-SHA256>.  The key stays private on wd30, so no one can
recover a private value (an RFC 1918 address, say) by hashing a small set of
candidates.  The key is never logged or published.
"""
from __future__ import annotations

import hashlib
import hmac
import os
from pathlib import Path

DEFAULT_KEY_FILE = "~/.config/fleetboard/alias-key"
KEY_FILE_ENV = "FLEETBOARD_ALIAS_KEY_FILE"
MIN_KEY_BYTES = 16


def alias(prefix: str, value: str, key: bytes) -> str:
    """prefix-<first 8 hex of HMAC-SHA256(key, value)>.  Refuses an empty key,
    so no unkeyed alias can reach a public row."""
    if not key:
        raise ValueError("alias needs a non-empty alias_key")
    return "%s-%s" % (prefix, hmac.new(key, value.encode("utf-8", "replace"),
                                       hashlib.sha256).hexdigest()[:8])


def load_key(path: str | os.PathLike | None = None) -> bytes:
    """The alias key: from `path`, else $FLEETBOARD_ALIAS_KEY_FILE, else
    ~/.config/fleetboard/alias-key.  Created with 32 random bytes (file 0600,
    directory 0700) when absent.  Refuses (ValueError) a key file shorter than
    16 bytes: a short key lets anyone hash a few candidates and match an alias."""
    p = Path(os.path.expanduser(str(path or os.environ.get(KEY_FILE_ENV) or DEFAULT_KEY_FILE)))
    try:
        key = p.read_bytes()
    except FileNotFoundError:
        pass
    else:
        if len(key) < MIN_KEY_BYTES:
            raise ValueError("alias key file %s holds %d bytes; it needs at least %d"
                             % (p, len(key), MIN_KEY_BYTES))
        return key
    p.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    key = os.urandom(32)
    fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(key)
    return key
