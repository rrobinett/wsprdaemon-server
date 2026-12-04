"""Tests for fleetboard.info: the hand-kept facts and their allowlisted parser."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fleetboard.info import load_info, parse_info_lines  # noqa: E402


def test_info_refuses_unknown_keys():
    with pytest.raises(ValueError, match="line 1: unknown keys \\['host'\\]"):
        parse_info_lines(['{"kind": "station", "station": "AC0G-B4", "host": "b4"}'])


def test_info_refuses_unknown_kind_and_long_grid():
    with pytest.raises(ValueError, match="line 1"):
        parse_info_lines(['{"kind": "reach", "station": "X"}'])
    with pytest.raises(ValueError, match="grid4"):
        parse_info_lines(['{"kind": "site", "callsign": "AC0G", "grid4": "EM38ww", '
                          '"operator_name": "M"}'])


def test_info_refuses_non_local_radiod_names():
    for bad in ('["10.0.0.5"]', '[]', '"x-status.local"', '[3]'):
        with pytest.raises(ValueError, match="radiods"):
            parse_info_lines(['{"kind": "radio_host", "station": "AC0G-B1", "radiods": %s}' % bad])


def test_info_requires_every_key_and_non_empty_names():
    with pytest.raises(ValueError, match="display_name"):
        parse_info_lines(['{"kind": "station", "station": "AC0G-B4", "display_name": ""}'])
    with pytest.raises(ValueError, match="operator_name"):
        parse_info_lines(['{"kind": "site", "callsign": "AC0G", "grid4": "EM38"}'])
    with pytest.raises(ValueError, match="line 2"):
        parse_info_lines(['', 'not json'])


def test_info_allows_zero_rows():
    assert parse_info_lines(['', '  ']) == []
    info = load_info([])
    assert info.operator == {} and info.display == {} and info.radio_host == {}


def test_load_info_maps_radiods_case_insensitively():
    info = load_info(parse_info_lines([
        '{"kind": "radio_host", "station": "AC0G-B1", "radiods": ["ac0g-b1-a-status.local", "AC0G-B1-B-status.local"]}',
        '{"kind": "site", "callsign": "AC0G", "grid4": "EM38", "operator_name": "Michael Hauan"}']))
    assert info.radio_host["ac0g-b1-b-status.local"] == "AC0G-B1"
    assert info.operator[("AC0G", "EM38")] == "Michael Hauan"


def test_load_info_later_rows_win():
    info = load_info([
        {"kind": "station", "station": "S", "display_name": "one"},
        {"kind": "station", "station": "S", "display_name": "two"}])
    assert info.display == {"S": "two"}


def test_info_refuses_trailing_newline_non_dict_and_missing_kind():
    with pytest.raises(ValueError, match="grid4"):
        parse_info_lines(['{"kind": "site", "callsign": "AC0G", "grid4": "EM38\\n", '
                          '"operator_name": "M"}'])
    with pytest.raises(ValueError, match="radiods"):
        parse_info_lines(['{"kind": "radio_host", "station": "AC0G-B1", '
                          '"radiods": ["ac0g-b1-a-status.local\\n"]}'])
    with pytest.raises(ValueError, match="line 1: not a JSON object"):
        parse_info_lines(['[]'])
    with pytest.raises(ValueError, match="line 1: unknown kind"):
        parse_info_lines(['{"station": "X"}'])


def test_operator_callsign_ignores_case():
    i = load_info(parse_info_lines([
        '{"kind": "site", "callsign": "ac0g", "grid4": "EM38", "operator_name": "Michael Hauan"}']))
    assert i.operator == {("AC0G", "EM38"): "Michael Hauan"}


def test_station_row_may_name_its_site():
    i = load_info(parse_info_lines([
        '{"kind": "station", "station": "KPH1", "site": "kph"}',
        '{"kind": "station", "station": "sigma", "display_name": "AC0G-SIGMA"}']))
    assert i.site_name == {"KPH1": "KPH"}
    assert i.display == {"sigma": "AC0G-SIGMA"}


def test_station_row_needs_a_fact_and_a_site_shape():
    for line in ('{"kind": "station", "station": "KPH1"}',
                 '{"kind": "station", "station": "KPH1", "site": ""}',
                 '{"kind": "station", "station": "KPH1", "site": "KPH/1"}',
                 '{"kind": "station", "station": "KPH1", "display_name": ""}'):
        with pytest.raises(ValueError):
            parse_info_lines([line])
