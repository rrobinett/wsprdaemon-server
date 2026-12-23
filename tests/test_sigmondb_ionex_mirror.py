"""sigmondb ionex-fetch: wd30 keeps one copy of the global ionosphere maps (IGS, CODE and CODE
forecasts) and the CAS satellite code biases for the fleet.

Each file covers the globe (or the constellation) for one day, so one Earthdata login on wd30
serves every station; nginx serves the directory flat at /gnss-products/.  hf-timestd stations
set IONEX_MIRROR_URL and hamsci-physics stations GNSS_BIAS_MIRROR_URL to it.
No network here: a fake `get` stands for CDDIS."""
import gzip
import os
import sys
from datetime import date, datetime, timezone

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sigmondb import cli, ionex_mirror  # noqa: E402

TODAY = date(2026, 12, 23)
GZ = gzip.compress(b"     1.0            IONEX VERSION / TYPE\n")
HTML = b"<!DOCTYPE html><title>Earthdata Login</title>"


class FakeCDDIS:
    def __init__(self, files):
        self.files, self.asked = files, []

    def __call__(self, url):
        self.asked.append(url)
        name = url.rsplit("/", 1)[1]
        return self.files.get(name, (404, b""))


def name(d, product):
    return ionex_mirror.filename(d, product)


def test_filename_matches_hf_timestd():
    assert name(date(2026, 12, 11), "FIN") == "IGS0OPSFIN_20263450000_01D_02H_GIM.INX.gz"
    assert name(date(2026, 12, 22), "RAP") == "IGS0OPSRAP_20263560000_01D_02H_GIM.INX.gz"


def test_url_is_year_doy_name():
    assert ionex_mirror.cddis_url(date(2026, 12, 11), "FIN") == (
        "https://cddis.nasa.gov/archive/gnss/products/ionex/2026/345/"
        "IGS0OPSFIN_20263450000_01D_02H_GIM.INX.gz")


def test_fetches_published_maps_and_skips_missing(tmp_path):
    d = date(2026, 12, 22)
    cddis = FakeCDDIS({name(d, "RAP"): (200, GZ)})
    rc = ionex_mirror.update(str(tmp_path), get=cddis, today=TODAY, days=2, out=lambda s: None)
    assert rc == 0
    assert (tmp_path / name(d, "RAP")).read_bytes() == GZ
    assert sorted(os.listdir(tmp_path)) == [name(d, "RAP")]


def test_login_page_is_not_kept_and_stops(tmp_path):
    d = date(2026, 12, 22)
    cddis = FakeCDDIS({name(d, "FIN"): (200, HTML), name(d, "RAP"): (200, HTML)})
    rc = ionex_mirror.update(str(tmp_path), get=cddis, today=TODAY, days=3, out=lambda s: None)
    assert rc == 2
    assert os.listdir(tmp_path) == []
    assert len(cddis.asked) == 1


def test_existing_gzip_is_not_fetched_again(tmp_path):
    d = date(2026, 12, 22)
    (tmp_path / name(d, "RAP")).write_bytes(GZ)
    cddis = FakeCDDIS({})
    ionex_mirror.update(str(tmp_path), get=cddis, today=TODAY, days=1, out=lambda s: None)
    assert not any(u.endswith(name(d, "RAP")) for u in cddis.asked)


def test_existing_html_is_replaced(tmp_path):
    d = date(2026, 12, 22)
    (tmp_path / name(d, "FIN")).write_bytes(HTML)
    cddis = FakeCDDIS({name(d, "FIN"): (200, GZ)})
    ionex_mirror.update(str(tmp_path), get=cddis, today=TODAY, days=1, out=lambda s: None)
    assert (tmp_path / name(d, "FIN")).read_bytes() == GZ


def test_network_error_counts_as_failure_and_continues(tmp_path):
    d1, d2 = date(2026, 12, 22), date(2026, 12, 21)

    def get(url):
        if name(d1, "FIN") in url:
            raise OSError("timeout")
        return (200, GZ) if name(d2, "RAP") in url else (404, b"")
    rc = ionex_mirror.update(str(tmp_path), get=get, today=TODAY, days=2, out=lambda s: None)
    assert rc == 1
    assert (tmp_path / name(d2, "RAP")).exists()


def test_prunes_maps_older_than_keep_days(tmp_path):
    old, new = date(2026, 10, 1), date(2026, 12, 20)
    for d in (old, new):
        (tmp_path / name(d, "FIN")).write_bytes(GZ)
    (tmp_path / "README").write_text("keep")
    ionex_mirror.update(str(tmp_path), get=FakeCDDIS({}), today=TODAY, days=1, keep_days=60,
                        out=lambda s: None)
    assert sorted(os.listdir(tmp_path)) == sorted([name(new, "FIN"), "README"])


def test_cli_has_ionex_fetch():
    p = cli.build_parser() if hasattr(cli, "build_parser") else None
    if p is None:
        pytest.skip("cli exposes no parser builder")
    a = p.parse_args(["ionex-fetch"])
    assert a.fn is cli.cmd_ionex_fetch and a.out_dir == "/srv/wd_data/gnss-products"


def bias(d):
    return ionex_mirror.bias_filename(d)


def test_bias_name_and_url_match_hamsci_physics():
    d = date(2026, 12, 20)
    assert bias(d) == "CAS0OPSRAP_20263540000_01D_01D_DCB.BIA.gz"
    assert ionex_mirror.bias_url(d) == (
        "https://cddis.nasa.gov/archive/gnss/products/bias/2026/"
        "CAS0OPSRAP_20263540000_01D_01D_DCB.BIA.gz")


def test_bias_files_are_fetched_beside_the_maps(tmp_path):
    d = date(2026, 12, 20)
    cddis = FakeCDDIS({bias(d): (200, GZ)})
    ionex_mirror.update(str(tmp_path), get=cddis, today=TODAY, days=3, out=lambda s: None)
    assert (tmp_path / bias(d)).read_bytes() == GZ


def test_old_bias_files_are_pruned(tmp_path):
    old, new = date(2026, 10, 1), date(2026, 12, 20)
    for d in (old, new):
        (tmp_path / bias(d)).write_bytes(GZ)
    ionex_mirror.update(str(tmp_path), get=FakeCDDIS({}), today=TODAY, days=1, keep_days=60,
                        out=lambda s: None)
    assert os.listdir(tmp_path) == [bias(new)]


# --- CODE hourly maps and forecasts -------------------------------------------------------------

GZ_OLD = gzip.compress(b"old forecast\n")
GZ_NEW = gzip.compress(b"new forecast\n")


class AnswerAll:
    """Answers every URL with a gzip body and records the URLs."""

    def __init__(self, body=GZ):
        self.body, self.urls = body, []

    def __call__(self, url):
        self.urls.append(url)
        return 200, self.body


def test_cod_names():
    d = date(2026, 12, 23)
    assert ionex_mirror.gim_filename(d, "P0D") == "COD0OPSP0D_20263570000_01D_01H_GIM.INX.gz"
    assert ionex_mirror.gim_filename(d, "P1D") == "COD0OPSP1D_20263570000_01D_01H_GIM.INX.gz"
    assert ionex_mirror.gim_filename(d, "CODRAP") == "COD0OPSRAP_20263570000_01D_01H_GIM.INX.gz"
    assert ionex_mirror.gim_filename(d, "RAP") == "IGS0OPSRAP_20263570000_01D_02H_GIM.INX.gz"
    assert ionex_mirror.gim_filename(d, "FIN") == "IGS0OPSFIN_20263570000_01D_02H_GIM.INX.gz"
    assert ionex_mirror.filename(d, "RAP") == ionex_mirror.gim_filename(d, "RAP")


def test_forecasts_fetched_for_today_and_tomorrow(tmp_path):
    fake = AnswerAll()
    ionex_mirror.update(str(tmp_path), get=fake, today=TODAY, days=2, out=lambda s: None)
    assert any("/2026/357/COD0OPSP0D_2026357" in u for u in fake.urls)
    assert any("/2026/358/COD0OPSP1D_2026358" in u for u in fake.urls)


def test_current_forecasts_refetched_every_run(tmp_path):
    fake = AnswerAll()
    ionex_mirror.update(str(tmp_path), get=fake, today=TODAY, days=1, out=lambda s: None)
    fake.urls.clear()
    ionex_mirror.update(str(tmp_path), get=fake, today=TODAY, days=1, out=lambda s: None)
    assert sorted(u.rsplit("/", 1)[1][:10] for u in fake.urls) == ["COD0OPSP0D", "COD0OPSP1D"]


def test_past_forecast_not_refetched(tmp_path):
    (tmp_path / "COD0OPSP0D_20263560000_01D_01H_GIM.INX.gz").write_bytes(GZ)
    fake = AnswerAll()
    ionex_mirror.update(str(tmp_path), get=fake, today=TODAY, days=1, out=lambda s: None)
    assert not any("COD0OPSP0D_2026356" in u or "COD0OPSP1D_2026356" in u for u in fake.urls)


def test_past_days_fetch_code_rapid(tmp_path):
    fake = AnswerAll()
    ionex_mirror.update(str(tmp_path), get=fake, today=TODAY, days=1, out=lambda s: None)
    assert (tmp_path / "COD0OPSRAP_20263560000_01D_01H_GIM.INX.gz").exists()


def test_forecast_404_is_not_a_failure(tmp_path):
    rc = ionex_mirror.update(str(tmp_path), get=FakeCDDIS({}), today=TODAY, days=1,
                             out=lambda s: None)
    assert rc == 0


def test_prune_covers_cod_names(tmp_path):
    old = tmp_path / "COD0OPSP1D_20260010000_01D_01H_GIM.INX.gz"
    old.write_bytes(GZ)
    ionex_mirror.update(str(tmp_path), get=AnswerAll(), today=TODAY, days=1, keep_days=60,
                        out=lambda s: None)
    assert not old.exists()


def test_refreshed_forecast_replaced_atomically(tmp_path):
    p = tmp_path / "COD0OPSP0D_20263570000_01D_01H_GIM.INX.gz"
    p.write_bytes(GZ_OLD)
    ionex_mirror.update(str(tmp_path), get=AnswerAll(GZ_NEW), today=TODAY, days=1,
                        out=lambda s: None)
    assert p.read_bytes() == GZ_NEW
    assert not [n for n in os.listdir(tmp_path) if n.startswith(".incoming-")]


def _p0d_late(tmp_path, hour, today=TODAY):
    lines = []
    ionex_mirror.update(str(tmp_path), get=FakeCDDIS({}), today=today, days=1,
                        out=lines.append,
                        now=datetime(2026, 12, 23, hour, 30, tzinfo=timezone.utc))
    return [l for l in lines if "COD0OPSP0D" in l and "404" in l]


def test_late_p0d_warns_after_ten_utc(tmp_path):
    assert len(_p0d_late(tmp_path, 10)) == 1


def test_missing_p0d_before_ten_utc_is_quiet(tmp_path):
    assert _p0d_late(tmp_path, 9) == []


def test_present_p0d_does_not_warn(tmp_path):
    fake = AnswerAll()
    lines = []
    ionex_mirror.update(str(tmp_path), get=fake, today=TODAY, days=1, out=lines.append,
                        now=datetime(2026, 12, 23, 15, 0, tzinfo=timezone.utc))
    assert not [l for l in lines if "404" in l]


def test_today_defaults_to_the_utc_date(tmp_path):
    fake = FakeCDDIS({})
    ionex_mirror.update(str(tmp_path), get=fake, days=1, out=lambda s: None,
                        now=datetime(2026, 12, 23, 23, 30, tzinfo=timezone.utc))
    assert any("/2026/357/COD0OPSP0D" in u for u in fake.asked)
