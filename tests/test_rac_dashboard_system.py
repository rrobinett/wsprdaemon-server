"""The RAC page knows a sigmond station on bare metal, and still offers it its own login."""
import importlib.util
import json
import re
from pathlib import Path

import pytest

SERVER = Path(__file__).resolve().parents[1] / "frp" / "rac-dashboard-server.py"


def proxy(name, port, **meta):
    return {"name": name, "status": "online", "conf": {"remotePort": port, "metadatas": meta}}


WD_TUNNEL = [proxy("K9TRV-3-vm-ssh", 35963), proxy("K9TRV-3-vm-web", 45963),
             proxy("K9TRV-3-vm-grape", 40963)]
APPLIANCE = [proxy("B4-vm-ssh", 36302), proxy("B4-host-ssh", 51302)]


@pytest.fixture
def dash(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("racd", SERVER)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "LOGINS_FILE", str(tmp_path / "logins.json"))
    monkeypatch.setattr(mod, "DB_PATH", str(tmp_path / "h.db"))
    monkeypatch.setattr(mod, "load_creds", lambda: {"163": {"account": "wsprdaemon"}})
    monkeypatch.setattr(mod, "probe_ports", lambda ports: {p: p != 40963 for p in ports})
    monkeypatch.setattr(mod, "fetch_proxies", lambda: WD_TUNNEL + APPLIANCE)
    mod.init_db()
    return mod


def row(mod, name, tier="mesh"):
    html = mod.render_main("10.112.0.2", tier)
    html = html.decode() if isinstance(html, bytes) else html
    return re.search(r'<tr[^>]* id="row-%s">.*?</tr>' % re.escape(name), html, re.S).group(0)


def station(mod, name):
    out = mod.render_api("mesh")
    doc = json.loads(out)
    return next(s for s in doc["stations"] if s["name"] == name)


def test_unmarked_wd_tunnel_reads_as_before_with_a_mark_button(dash):
    r = row(dash, "K9TRV-3")
    assert 'class="sys"' not in r and 'data-v="sigmond"' in r
    assert ">down<" in r
    assert station(dash, "K9TRV-3")["system"] is None


def test_marked_station_says_sigmond_and_keeps_its_own_login(dash):
    dash.save_login(163, "system", "sigmond")
    r = row(dash, "K9TRV-3")
    assert 'class="sys"' in r
    assert "ssh -p 35963 wsprdaemon@" in r and "sigmond@" not in r
    assert ">down<" not in r                     # WD's GRAPE page is not a fault here
    s = station(dash, "K9TRV-3")
    assert (s["system"], s["account"]) == ("sigmond", "wsprdaemon")
    dash.save_login(163, "system", "")
    assert 'class="sys"' not in row(dash, "K9TRV-3")


def test_marking_keeps_a_saved_login(dash):
    dash.save_login(163, "vm", "george")
    dash.save_login(163, "system", "sigmond")
    assert "ssh -p 35963 george@" in row(dash, "K9TRV-3")
    assert station(dash, "K9TRV-3")["account"] == "george"


def test_a_tunnel_can_say_it_itself(dash, monkeypatch):
    monkeypatch.setattr(dash, "fetch_proxies", lambda: [
        proxy("X1-vm-ssh", 35901, system="sigmond", user="op"), proxy("X1-vm-web", 45901)])
    r = row(dash, "X1")
    assert 'class="sys"' in r and "op@" in r and 'class="mark"' not in r


def test_appliance_needs_no_mark_and_keeps_the_sigmond_login(dash):
    r = row(dash, "B4")
    assert 'class="sys"' in r and 'class="mark"' not in r
    assert "ssh -p 36302 sigmond@" in r and "ssh -p 51302 root@" in r
    assert station(dash, "B4")["system"] == "sigmond"


def test_only_the_mesh_tier_gets_the_button(dash):
    assert 'class="mark"' not in row(dash, "K9TRV-3", tier="rac")


@pytest.mark.parametrize("body,code", [
    ("rac=163&w=system&u=sigmond", 200), ("rac=163&w=system&u=", 200),
    ("rac=163&w=system&u=windows", 400), ("rac=163&w=other&u=x", 400)])
def test_the_save_request(dash, body, code):
    import io
    h = object.__new__(dash.Handler)
    h.headers = {"X-RAC-Login": "1", "Content-Length": str(len(body))}
    h.rfile = io.BytesIO(body.encode())
    got = []
    h._post_login(lambda c, t: got.append((c, t)))
    assert got[0][0] == code
