"""What an upload may do to the gateways' accounts: make a new one, or repeat its own key.

The gateway script runs for real under bash, in a scratch home root; only the commands that
need root or a user database (sudo, getent, useradd, usermod, chown) are stand-ins.
"""
from __future__ import annotations

import base64
import os
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import wsprdaemon_server as wds  # noqa: E402

_real_run = subprocess.run


def key(seed=1, comment="wsprdaemon@host", kind="ssh-ed25519"):
    name = kind.encode()
    blob = len(name).to_bytes(4, "big") + name + b"\0\0\0\x20" + bytes([seed]) * 32
    return f"{kind} {base64.b64encode(blob).decode()} {comment}".strip()


SHIMS = {
    "sudo": 'if [ "$1" = -u ]; then shift 2; fi; exec "$@"',
    "getent": 'grep "^$2:" "$T/passwd" || exit 2',
    "useradd": 'u="${@: -1}"; echo "$*" >> "$T/calls"; mkdir "$T/home/$u"; '
               'echo "$u:x:1500:1500::$T/home/$u:/bin/false" >> "$T/passwd"',
    "usermod": 'echo "usermod $*" >> "$T/calls"',
    "chown": 'echo "chown $*" >> "$T/calls"',
}


class Gateway:
    def __init__(self, tmp, monkeypatch):
        self.tmp, self.logs = tmp, []
        (tmp / "home").mkdir()
        (tmp / "passwd").write_text("")
        (tmp / "calls").write_text("")
        (tmp / "bin").mkdir()
        for name, body in SHIMS.items():
            f = tmp / "bin" / name
            f.write_text("#!/usr/bin/env bash\n" + body + "\n")
            f.chmod(0o755)
        env = dict(os.environ, T=str(tmp), PATH=f"{tmp / 'bin'}:{os.environ['PATH']}")
        monkeypatch.setattr(wds, "GW_HOME_ROOT", str(tmp / "home"))
        monkeypatch.setattr(wds, "GW_HOSTS", ["gw"])
        monkeypatch.setattr(wds, "log", lambda m, *a: self.logs.append(m))
        monkeypatch.setattr(wds.subprocess, "run", lambda argv, input=None, **kw: _real_run(
            ["bash", "-s"], input=input, capture_output=True, env=env, cwd=tmp))

    def account(self, user, keys=None, uid=1500, shell="/bin/false", home=None):
        h = self.tmp / "home" / user
        (h / ".ssh").mkdir(parents=True)
        if keys is not None:
            (h / ".ssh" / "authorized_keys").write_text(keys)
        with open(self.tmp / "passwd", "a") as f:
            f.write(f"{user}:x:{uid}:{uid}::{home or h}:{shell}\n")
        return h

    def upload(self, reporter, pubkey):
        d = self.tmp / "worker"
        d.mkdir(exist_ok=True)
        (d / "client_upload_info.txt").write_text(f"reporter_id={reporter}\nssh_public_key={pubkey}\n")
        wds.maybe_provision_sftp(d)

    def keys(self, user):
        return (self.tmp / "home" / user / ".ssh" / "authorized_keys").read_text()

    @property
    def calls(self):
        return (self.tmp / "calls").read_text()


@pytest.fixture
def gw(tmp_path, monkeypatch):
    return Gateway(tmp_path, monkeypatch)


def test_a_new_station_gets_an_account_that_can_upload(gw):
    gw.upload("AC0G/B1", key())
    assert gw.keys("AC0G_B1") == key() + "\n"
    assert (gw.tmp / "home/AC0G_B1/uploads").is_dir()
    assert "-s /bin/false -G sftponly AC0G_B1" in gw.calls
    assert f"chown root:root {gw.tmp}/home/AC0G_B1" in gw.calls
    assert any("Provisioned SFTP user AC0G_B1" in m for m in gw.logs)


def test_repeating_the_same_key_repairs_the_account_and_adds_nothing(gw):
    gw.account("KPH2", key() + "\n")
    gw.upload("KPH2", key())
    assert gw.keys("KPH2") == key() + "\n"
    assert "usermod -aG sftponly KPH2" in gw.calls
    assert (gw.tmp / "home/KPH2/uploads").is_dir()


def test_same_key_with_another_comment_is_added_whole(gw):
    gw.account("KPH2", key(comment="old@name"))           # no newline at the end
    gw.upload("KPH2", key(comment="new@name"))
    assert [l for l in gw.keys("KPH2").splitlines() if l] == [key(comment="old@name"), key(comment="new@name")]


def test_an_account_with_no_key_yet_takes_the_first(gw):
    gw.account("KPH2", "# made by hand\n")
    gw.upload("KPH2", key())
    assert gw.keys("KPH2") == key() + "\n"


@pytest.mark.parametrize("existing", [
    key(2) + "\n",
    "  " + key(2) + "\n",
    'restrict,command="/usr/bin/rrsync /x" ' + key(1) + "\n",
])
def test_a_second_key_is_refused_and_nothing_changes(gw, existing):
    gw.account("KPH2", existing)
    gw.upload("KPH2", key(1))
    assert gw.keys("KPH2") == existing
    assert gw.calls == ""
    assert any("already has another key" in m for m in gw.logs)


@pytest.mark.parametrize("over", [
    {"uid": 0}, {"uid": 999}, {"shell": "/bin/bash"}, {"home": "/var/lib/other"},
])
def test_an_account_that_is_not_a_station_is_refused(gw, over):
    gw.account("admin1", None, **over)
    gw.upload("admin1", key())
    assert gw.calls == ""
    assert not (gw.tmp / "home/admin1/.ssh/authorized_keys").exists()
    assert any("not a station account" in m for m in gw.logs)


def test_links_in_the_home_are_refused(gw):
    target = gw.tmp / "target"
    target.write_text("")
    h = gw.account("KPH2")
    (h / ".ssh" / "authorized_keys").symlink_to(target)
    gw.upload("KPH2", key())
    assert target.read_text() == "" and gw.calls == ""


@pytest.mark.parametrize("bad", [
    key(comment="it's"),
    key(comment='a"b'),
    key(comment="a$b"),
    key(comment="a`b"),
    key(comment="a;b"),
    key(comment="a|b"),
    key(comment="a&b"),
    key(comment="a\\b"),
    'command="sh" ' + key(),
    "ssh-ed25519 AAAA test",
    "ssh-ed25519 not*base64 test",
    key().replace("ssh-ed25519", "ssh-rsa", 1),
    "ssh-dss " + key().split()[1],
    "ssh-ed25519",
    key(comment="x" * 101),
])
def test_anything_but_one_plain_key_never_reaches_a_gateway(gw, monkeypatch, bad):
    sent = []
    monkeypatch.setattr(wds.subprocess, "run", lambda *a, **k: sent.append(a))
    gw.upload("KPH2", bad)
    assert sent == []
    with pytest.raises(ValueError):
        wds._provision_sftp_user_on_gw("gw", "KPH2", bad)


@pytest.mark.parametrize("name", ["AB", "x" * 33, "12345", "___", "-rf1"])
def test_unusable_names_never_reach_a_gateway(gw, monkeypatch, name):
    sent = []
    monkeypatch.setattr(wds.subprocess, "run", lambda *a, **k: sent.append(a))
    gw.upload(name, key())
    assert sent == []


@pytest.mark.parametrize("good", [
    key(comment=""), key(comment="KFS Main (rx888) #1"), key(kind="ssh-rsa"),
    key(kind="ecdsa-sha2-nistp256"), key(kind="sk-ssh-ed25519@openssh.com"),
])
def test_ordinary_keys_pass(good):
    assert wds._valid_ssh_pubkey(good)


@pytest.mark.parametrize("brk", ["\n", "\r", "\x0b", "\x85", "\u2028", "\0"])
def test_a_key_is_one_line(brk):
    assert not wds._valid_ssh_pubkey(key() + brk + key(2))
    assert not wds._valid_ssh_pubkey(key() + brk)


@pytest.mark.parametrize("reporter, account", [
    ("K9TRV-5", "K9TRV-5"), ("AC0G/B1", "AC0G_B1"), ("W7WKR_2", "W7WKR_2"), ("KA7OEI-9/P", "KA7OEI-9_P"),
])
def test_the_account_is_the_name_the_station_logs_in_with(gw, reporter, account):
    gw.upload(reporter, key())
    assert gw.keys(account) == key() + "\n"


def test_a_rac_account_with_the_same_key_becomes_an_upload_account(gw):
    """K9TRV-4/-5: the RAC registrar made the account, outside sftponly and without uploads/."""
    gw.account("K9TRV-5", key(comment="wd-rac-K9TRV-5") + "\n")
    gw.upload("K9TRV-5", key(comment="wd-rac-K9TRV-5"))
    assert gw.keys("K9TRV-5") == key(comment="wd-rac-K9TRV-5") + "\n"
    assert "usermod -aG sftponly K9TRV-5" in gw.calls
    assert (gw.tmp / "home/K9TRV-5/uploads").is_dir()
