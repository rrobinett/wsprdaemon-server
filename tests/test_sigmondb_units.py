"""The hourly chain: publish pulls solve pulls attribute, in that order."""
import configparser
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _unit(name):
    cp = configparser.ConfigParser(strict=False, interpolation=None)
    cp.optionxform = str
    with open(os.path.join(ROOT, f"{name}.service")) as f:
        cp.read_file(f)
    return cp


def test_publish_pulls_solve_pulls_attribute_in_order():
    pub, sol, att = (_unit(n) for n in ("sigmondb-publish", "sigmondb-solve", "sigmondb-attribute"))
    assert "sigmondb-solve.service" in pub["Unit"]["Wants"] and "sigmondb-solve.service" in pub["Unit"]["After"]
    assert "sigmondb-attribute.service" in sol["Unit"]["Wants"] and "sigmondb-attribute.service" in sol["Unit"]["After"]
    assert "Requires" not in pub["Unit"] and "Requires" not in sol["Unit"]
    assert sol["Service"]["ExecStart"].endswith("solve --from-db --write-db")
    assert att["Service"]["ExecStart"].endswith("-m sigmondb attribute")
    assert not os.path.exists(os.path.join(ROOT, "sigmondb-attribute.timer"))


def test_new_units_match_the_brief():
    for n, tmo in (("sigmondb-attribute", "30min"), ("sigmondb-solve", "15min")):
        u = _unit(n)
        s = u["Service"]
        assert s["Type"] == "oneshot" and s["User"] == "wsprdaemon" and s["Group"] == "wsprdaemon"
        assert s["WorkingDirectory"] == "/home/wsprdaemon/wsprdaemon-server"
        assert s["ExecStart"].startswith("/opt/wsprdaemon-server/venv/bin/python -m sigmondb ")
        assert s["TimeoutStartSec"] == tmo and s["NoNewPrivileges"] == "true"
        assert s["SyslogIdentifier"] == n
        assert s["Nice"] == "10" and s["IOSchedulingClass"] == "idle"     # gentle on wd30
        assert "clickhouse-server.service" in u["Unit"]["After"]


def test_view_from_here_unit_and_timer():
    u = _unit("sigmondb-view-from-here")
    s = u["Service"]
    assert s["ExecStart"] == "/opt/wsprdaemon-server/iri-venv/bin/python -m sigmondb view-from-here"
    assert s["User"] == "wsprdaemon" and s["Nice"] == "10" and s["TimeoutStartSec"] == "30min"
    assert "sigmondb-iono-cells.service" in u["Unit"]["After"]
    t = configparser.ConfigParser(strict=False, interpolation=None)
    t.optionxform = str
    with open(os.path.join(ROOT, "sigmondb-view-from-here.timer")) as f:
        t.read_file(f)
    assert t["Timer"]["OnCalendar"] == "*-*-* *:40:00 UTC"
    assert t["Timer"]["Unit"] == "sigmondb-view-from-here.service"


def test_path_unit_and_timer():
    u = _unit("sigmondb-path")
    s = u["Service"]
    assert s["ExecStart"] == "/opt/wsprdaemon-server/venv/bin/python -m sigmondb path"
    assert s["Type"] == "oneshot" and s["User"] == "wsprdaemon" and s["Group"] == "wsprdaemon"
    assert s["WorkingDirectory"] == "/home/wsprdaemon/wsprdaemon-server"
    assert s["Nice"] == "10" and s["IOSchedulingClass"] == "idle" and s["NoNewPrivileges"] == "true"
    assert s["SyslogIdentifier"] == "sigmondb-path"
    assert "clickhouse-server.service" in u["Unit"]["After"]
    t = configparser.ConfigParser(strict=False, interpolation=None)
    t.optionxform = str
    with open(os.path.join(ROOT, "sigmondb-path.timer")) as f:
        t.read_file(f)
    assert t["Timer"]["OnCalendar"] == "*-*-* *:50:00 UTC"
    assert t["Timer"]["Unit"] == "sigmondb-path.service"
