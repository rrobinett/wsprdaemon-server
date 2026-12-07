"""Tests for fleetboard.actions: one line per action a station needs, built
from its drift report.  Fixtures follow the real 2026-12-06 reports."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fleetboard.actions import actions, public_fix  # noqa: E402

APPLY = "smd align --apply"
REPORT = "see smd align --report on the station"


def fault(kind, subject, fix=APPLY, detail="x"):
    return {"kind": kind, "subject": subject, "detail": detail, "fix": fix,
            "key": "%s:%s" % (kind, subject)}


# KFS-MAIN on 12-06: v3.95.6 with v3.96 out, 15 source drift (lag), a host
# one release apart, one stray.
KFS_COUNTS = {"host": {"drift": 1}, "source": {"drift": 15}, "stray": {"drift": 1}}


def test_a_station_behind_gets_one_catch_up_line():
    lines, n_local = actions("v3.95.6", "behind", "v3.96", (), KFS_COUNTS, 17)
    assert lines[0] == {"fix": APPLY, "what": ["catch up v3.95.6 to v3.96"], "more": 0, "fault": False}


def test_lag_drift_is_not_counted_as_a_local_difference():
    _, n_local = actions("v3.95.6", "behind", "v3.96", (), KFS_COUNTS, 17)
    # 17 drift - 15 source (lag) - 1 host (its own line) = the one stray
    assert n_local == 1


def test_a_proxmox_host_apart_gets_a_pm_align_line():
    lines, _ = actions("v3.95.6", "behind", "v3.96", (), KFS_COUNTS, 17)
    assert {"fix": "pm-align --apply", "what": ["Proxmox host differs from its VM"],
            "more": 0, "fault": False} in lines


def test_a_current_station_with_nothing_wrong_has_no_lines():
    lines, n_local = actions("v3.96", "current", "v3.96", (), {"stray": {"drift": 1}}, 1)
    assert lines == []
    assert n_local == 1


def test_a_current_station_keeps_its_source_drift_as_local():
    # Current, yet a checkout managed locally (Phil's ka9q-radio) reads as source drift.
    _, n_local = actions("v3.96", "current", "v3.96", (), {"source": {"drift": 1}}, 1)
    assert n_local == 1


def test_a_canary_ahead_shows_no_lag_and_no_local_source_drift():
    # SIGMA before the bless: 15 checkouts ahead of the v3.95 pins.
    counts = {"override": {"drift": 2}, "source": {"drift": 15}, "stray": {"drift": 1}, "unit": {"drift": 2}}
    lines, n_local = actions("v3.96", "candidate", "v3.95.7", (), counts, 20, baseline="candidate")
    assert lines == []
    assert n_local == 5


def test_faults_sharing_a_fix_with_the_lag_join_its_line():
    faults = (fault("build", "hamsci-physics"), fault("build", "station-web"))
    lines, _ = actions("v3.95.6", "behind", "v3.96", faults, {}, 0)
    assert lines == [{"fix": APPLY, "what": ["catch up v3.95.6 to v3.96", "build hamsci-physics",
                                             "build station-web"], "more": 0, "fault": True}]


def test_faults_group_by_fix_in_first_seen_order():
    faults = (fault("build", "ubersdr-decoders", "smd admin native-build --apply ubersdr-decoders"),
              fault("unit", "mag-recorder.service"),
              fault("unit", "ka9q-web.service"))
    lines, _ = actions("v3.91", "unjudged", None, faults, {}, 0)
    assert [l["fix"] for l in lines] == ["smd admin native-build --apply ubersdr-decoders", APPLY]
    assert lines[1]["what"] == ["unit mag-recorder.service", "unit ka9q-web.service"]
    assert all(l["fault"] for l in lines)


def test_a_long_line_names_three_and_counts_the_rest():
    faults = tuple(fault("unit", "u%d.service" % i) for i in range(6))
    lines, _ = actions("v3.96", "current", "v3.96", faults, {}, 0)
    assert lines[0]["what"] == ["unit u0.service", "unit u1.service", "unit u2.service"]
    assert lines[0]["more"] == 3


def test_a_path_subject_is_never_published():
    faults = (fault("stray", "/opt/git/sigmond/ft8_lib", "remove /opt/git/sigmond/ft8_lib or add it"),)
    lines, _ = actions("v3.96", "current", "v3.96", faults, {}, 0)
    assert lines == [{"fix": REPORT, "what": ["stray"], "more": 0, "fault": True}]
    assert "/opt" not in repr(lines)


def test_an_unknown_kind_reads_item():
    lines, _ = actions("v3.96", "current", "v3.96", (fault("weird kind", "x"),), {}, 0)
    assert lines[0]["what"] == ["item x"]


def test_public_fix_keeps_known_commands_only():
    assert public_fix(APPLY) == APPLY
    assert public_fix("smd align --apply --install-missing") == "smd align --apply --install-missing"
    assert public_fix("smd align --apply --allow-rollback (or accept it)") == "smd align --apply --allow-rollback"
    assert public_fix("smd start gmag-webui") == "smd start gmag-webui"
    assert public_fix("pm-align --apply") == "pm-align --apply"
    assert public_fix("smd admin native-build --apply ubersdr-decoders") == \
        "smd admin native-build --apply ubersdr-decoders"
    assert public_fix("resolve the checkout by hand, then smd align --apply") == REPORT
    assert public_fix("rm -rf /home/x; smd align --apply") == REPORT
    assert public_fix("smd start a;b") == REPORT
    assert public_fix(None) == REPORT


def test_no_counts_falls_back_to_the_whole_drift_count():
    _, n_local = actions("v3.95.6", "behind", "v3.96", (), {}, 17)
    assert n_local == 17


def test_counts_never_drive_local_below_zero():
    _, n_local = actions("v3.95.6", "behind", "v3.96", (), {"source": {"drift": 9}}, 3)
    assert n_local == 0


def test_no_report_has_no_lines_and_no_count():
    assert actions(None, "unreported", "v3.96", (), {}, None) == ([], None)


def test_a_line_stays_a_fault_when_a_plain_item_joins_after():
    # A host fault fixed by pm-align, then the host-differs drift on the same command.
    lines, _ = actions("v3.96", "current", "v3.96", (fault("host", "pm-heartbeat", "pm-align --apply"),),
                       {"host": {"drift": 1}}, 1)
    assert lines == [{"fix": "pm-align --apply", "what": ["host pm-heartbeat", "Proxmox host differs from its VM"],
                      "more": 0, "fault": True}]


# AC0G-ND on 12-07: aligned to the v3.96 candidate, reported after the bless;
# 14 checkouts differ from the blessed v3.96 pins.
ND_COUNTS = {"host": {"drift": 1}, "override": {"drift": 1}, "source": {"drift": 14}, "stray": {"drift": 1}}


def test_a_candidate_record_at_the_blessed_tag_names_its_differing_components():
    lines, n_local = actions("v3.96", "current", "v3.96", (), ND_COUNTS, 17, baseline="candidate")
    assert lines[0] == {"fix": REPORT, "what": ["14 components differ from blessed v3.96"],
                        "more": 0, "fault": False}
    assert n_local == 2   # the override and the stray


def test_no_release_record_names_its_differing_components():
    # G3ZIL: no aligned record; 23 source drift.
    counts = {"build": {"fault": 2}, "source": {"drift": 23}, "stray": {"drift": 1}, "unit": {"drift": 1}}
    lines, n_local = actions(None, "unknown", "v3.96", (), counts, 25, baseline="none")
    assert {"fix": REPORT, "what": ["23 components differ from blessed v3.96"], "more": 0, "fault": False} in lines
    assert n_local == 2


def test_a_blessed_current_station_keeps_source_drift_local_and_one_component_reads_singular():
    lines, n_local = actions("v3.96", "current", "v3.96", (), {"source": {"drift": 1}}, 1, baseline="blessed")
    assert lines == [] and n_local == 1
    lines, _ = actions("v3.96", "current", "v3.96", (), {"source": {"drift": 1}}, 1, baseline="candidate")
    assert lines[0]["what"] == ["1 component differs from blessed v3.96"]


def test_no_latest_tag_says_the_release():
    lines, _ = actions(None, "unknown", None, (), {"source": {"drift": 3}}, 3, baseline="none")
    assert lines[0]["what"] == ["3 components differ from the release"]


def test_a_subject_that_could_name_a_host_or_person_publishes_its_kind_only():
    for bad in ("10.0.0.9", "host.example.com", "op@box", "meteor-scatter@x.service",
                "catalog:hf-timestd.description", "a.b.service", "x" * 80):
        lines, _ = actions("v3.96", "current", "v3.96", (fault("unit", bad),), {}, 0)
        assert lines[0]["what"] == ["unit"], bad
    for good in ("hamsci-physics", "station-web", "mag-recorder.service", "timestd-ionex-download.timer",
                 "ubersdr_wsprd"):
        lines, _ = actions("v3.96", "current", "v3.96", (fault("unit", good),), {}, 0)
        assert lines[0]["what"] == ["unit " + good], good


def test_a_fix_argument_that_could_name_a_host_is_withheld():
    for bad in ("smd start host.example.com", "smd start 10.0.0.9", "smd start op@box",
                "smd admin native-build --apply a.b"):
        assert public_fix(bad) == REPORT, bad
    assert public_fix("smd start igmp-querier") == "smd start igmp-querier"
