"""fleetboard.service mirrors sigmondb-publish.service; the timer fires every 5 minutes."""
import configparser
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _unit(fn):
    cp = configparser.ConfigParser(strict=False, interpolation=None)
    cp.optionxform = str
    with open(os.path.join(ROOT, fn)) as f:
        cp.read_file(f)
    return cp


def test_service_mirrors_publish_unit():
    s, p = _unit("fleetboard.service")["Service"], _unit("sigmondb-publish.service")["Service"]
    for k in ("User", "Group", "WorkingDirectory", "EnvironmentFile", "NoNewPrivileges"):
        assert s[k] == p[k]
    assert s["ExecStart"] == ("/opt/wsprdaemon-server/venv/bin/python -m fleetboard run "
                              "--conf /etc/wsprdaemon/clickhouse.conf")
    assert s["SyslogIdentifier"] == "fleetboard" and s["TimeoutStartSec"] == "4min"


def test_timer():
    t = _unit("fleetboard.timer")
    assert t["Timer"]["OnCalendar"] == "*:0/5" and t["Timer"]["Persistent"] == "true"
    assert "RandomizedDelaySec" not in t["Timer"]
    assert t["Install"]["WantedBy"] == "timers.target"


def _environment(fn):
    """Every Environment= line of a unit, in order (configparser keeps only the last)."""
    with open(os.path.join(ROOT, fn)) as f:
        return [ln.strip().split("=", 1)[1] for ln in f if ln.strip().startswith("Environment=")]


def test_service_runs_in_utc():
    assert "TZ=UTC" in _environment("fleetboard.service")


def test_service_pins_the_alias_key_file():
    # wsprdaemon's key, wherever the run starts: a hand run as another user
    # must not coin a second key and re-alias every hidden name.
    assert ("FLEETBOARD_ALIAS_KEY_FILE=/home/wsprdaemon/.config/fleetboard/alias-key"
            in _environment("fleetboard.service"))
