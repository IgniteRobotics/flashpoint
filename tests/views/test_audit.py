"""The Imports audit: one row per match, a light per check group, the level of each check.

Spec: import-status ("Audit table", "Audit checks"). Design: import-status-view D-a, D-b, D-c,
D-e. Synthetic lakes; the corpus scenarios are in test_audit_corpus.py.
"""

from pathlib import Path
from typing import Any

import pytest

from flashpoint import config
from flashpoint.views.audit import AuditQueries
from tests.views.audit_lake import CANIVORE, AuditLake, Hoot, check, rows_by_label

GROUPS = ("Logs", "Import", "Timing", "Identity")


@pytest.fixture
def build(tmp_path: Path) -> AuditLake:
    return AuditLake(tmp_path / "lake")


def _audit(build: AuditLake, **filters: Any) -> dict[str, Any]:
    return AuditQueries(build.done(), config.config_root()).audit(**filters)


def _event(build: AuditLake, event: str = "2026gacmp") -> dict[str, Any]:
    events = {e["event"]: e for e in _audit(build)["events"]}
    found: dict[str, Any] = events[event]
    return found


def _ids(row: dict[str, Any]) -> set[str]:
    return {c["id"] for c in row["checks"]}


# --- a clean match: every check passes ---------------------------------------------------


def test_clean_match_is_ok(build: AuditLake) -> None:
    build.match("2026gacmp_qm7")
    row = rows_by_label(_event(build))["Q7"]
    assert row["lights"] == dict.fromkeys(GROUPS, "ok")
    assert row["level"] == "ok" and row["checks"] == []
    assert row["match_key"] == "2026gacmp_qm7" and row["robot"] == "2026-comp"


# --- Logs ----------------------------------------------------------------------------------


def test_hoots_without_a_wpilog(build: AuditLake) -> None:
    build.match("2026gacmp_qm7", wpilog=False)
    row = rows_by_label(_event(build))["Q7"]
    assert row["lights"]["Logs"] == "problem"
    found = check(row, "no-wpilog")
    assert found["level"] == "problem"
    assert (
        "No wpilog: hoots can't be aligned, so Replay shows only the raw logs" in found["message"]
    )


def test_missing_canivore_hoot(build: AuditLake) -> None:
    build.match("2026gacmp_qm7", hoots=(Hoot("rio"),))
    row = rows_by_label(_event(build))["Q7"]
    assert row["lights"]["Logs"] == "warning"
    found = check(row, "missing-bus")
    assert found["level"] == "warning" and "CANivore" in found["message"]


def test_practice_match_with_a_wpilog_only(build: AuditLake) -> None:
    build.match("2026gacmp_pm2", hoots=())
    row = rows_by_label(_event(build))["P2"]
    assert row["lights"]["Logs"] == "warning"
    buses = [c for c in row["checks"] if c["id"] == "missing-bus"]
    assert len(buses) == 2  # rio and the CANivore both have slots in 2026-comp
    assert all(c["level"] == "warning" for c in buses)


def test_no_robot_file_needs_one_hoot(build: AuditLake) -> None:
    build.match("2026gacmp_qm7", robot=None, hoots=())
    build.match("2026gacmp_qm8", robot=None, hoots=(Hoot("rio"),))
    rows = rows_by_label(_event(build))
    assert check(rows["Q7"], "no-hoot")["level"] == "warning"
    assert rows["Q8"]["lights"]["Logs"] == "ok"


def test_two_sessions_for_one_match(build: AuditLake) -> None:
    build.match("2026gacmp_e10")
    build.match("2026gacmp_e10", wpilog=False, name_tag="-extra")
    event = _event(build)
    assert [r["label"] for r in event["rows"]].count("E10") == 1
    row = rows_by_label(event)["E10"]
    assert row["lights"]["Logs"] == "warning"
    assert "no-wpilog" not in _ids(row)
    found = check(row, "unaligned-session")
    assert found["level"] == "warning" and "-extra" in found["message"]
    assert len(row["sessions"]) == 2


# --- Import --------------------------------------------------------------------------------


def test_failed_ingest_is_retried(build: AuditLake) -> None:
    build.match("2026gacmp_qm7")
    build.failed("GACMP_Q7_rio_2026-03-08_12-30-00.hoot", "owlet-not-cached")
    row = rows_by_label(_event(build))["Q7"]
    found = check(row, "ingest-failed")
    assert found["level"] == "warning"
    assert (
        "owlet-not-cached" in found["message"] and "retried on the next import" in found["message"]
    )


def test_quarantined_file_error_has_no_command(build: AuditLake) -> None:
    build.match("2026gadal_qm11")
    build.quarantined("GADAL_Q11_rio_2026-03-08_12-30-00.hoot", "empty-file")
    row = rows_by_label(_event(build, "2026gadal"))["Q11"]
    assert row["lights"]["Import"] == "problem"
    found = check(row, "quarantined")
    assert found["level"] == "problem" and "empty-file" in found["message"]
    assert found["command"] is None


def test_quarantined_suspect_offers_rebuild(build: AuditLake) -> None:
    build.match("2026gadal_qm11")
    build.quarantined("FRC_20260308_123000_GADAL_Q11.wpilog", "owlet-timeout")
    row = rows_by_label(_event(build, "2026gadal"))["Q11"]
    assert check(row, "quarantined")["command"] == "flashpoint rebuild --quarantined"


def test_quarantined_file_names_a_match_with_no_session(build: AuditLake) -> None:
    build.match("2026gadal_qm30")
    build.quarantined("GADAL_Q11_rio_2026-03-08_12-30-00.hoot", "empty-file")
    rows = rows_by_label(_event(build, "2026gadal"))
    assert rows["Q11"]["lights"]["Import"] == "problem"
    assert rows["Q11"]["lights"]["Logs"] == "problem"  # no wpilog in the lake either


def test_short_coverage(build: AuditLake) -> None:
    build.match("2026gacmp_qm7", hoots=(Hoot("rio", warnings=("short-coverage",)), Hoot(CANIVORE)))
    row = rows_by_label(_event(build))["Q7"]
    assert check(row, "short-coverage")["level"] == "warning"


@pytest.mark.parametrize(
    "kw",
    [
        {"hoots": (Hoot("rio", warnings=("incomplete-read",)), Hoot(CANIVORE))},
        {"truncated_bytes": 12},
        {"orphan_records": 3},
    ],
)
def test_lost_tail_is_info(build: AuditLake, kw: dict[str, Any]) -> None:
    build.match("2026gacmp_e10", **kw)
    row = rows_by_label(_event(build))["E10"]
    assert row["lights"]["Import"] == "info"
    found = check(row, "lost-tail")
    expected = "The log's tail was lost, usually at power-off; everything before it is imported"
    assert found["level"] == "info" and expected in found["message"]


# --- given-up pulls (pulls ledger status `failed`) -----------------------------------------


def test_given_up_pull_counts_towards_its_match(build: AuditLake) -> None:
    build.match("2026gacmp_qm7", wpilog=False)
    build.pull("/home/lvuser/logs/FRC_20260308_123000_GACMP_Q7.wpilog", "failed", "size-mismatch")
    row = rows_by_label(_event(build))["Q7"]
    assert row["lights"]["Logs"] == "problem"
    found = check(row, "pull-given-up")
    assert found["level"] == "warning"
    assert "size-mismatch" in found["message"] and "10.68.29.2" in found["message"]
    assert "FRC_20260308_123000_GACMP_Q7.wpilog" in found["message"]


def test_copied_by_hand(build: AuditLake) -> None:
    build.match("2026gacmp_qm7", start="2026-03-08T12:30:00+00:00")
    build.pull("/home/lvuser/logs/FRC_20260308_123000_GACMP_Q7.wpilog", "failed", "size-mismatch")
    row = rows_by_label(_event(build))["Q7"]  # the same file name reached the lake
    assert "pull-given-up" not in _ids(row) and row["level"] == "ok"


def test_pending_pull_never_counts(build: AuditLake) -> None:
    build.match("2026gacmp_qm7")
    build.pull("/home/lvuser/logs/FRC_20260308_130000_GACMP_Q7.wpilog", "pending", "vanished")
    row = rows_by_label(_event(build))["Q7"]
    assert row["level"] == "ok"


# --- file-name matching (design D-c) -------------------------------------------------------


def test_unknown_event_code_attaches_nowhere(build: AuditLake) -> None:
    build.match("2026gacmp_qm7")
    build.quarantined("FRC_20260308_123000_ZZZZ_Q7.wpilog", "empty-file")
    build.quarantined("bench-test.hoot", "empty-file")
    audit = _audit(build)
    assert [e["event"] for e in audit["events"]] == ["2026gacmp"]
    assert rows_by_label(audit["events"][0])["Q7"]["level"] == "ok"


# --- Timing --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("confidence", "method"), [("low", "enable-edges"), ("very-low", "wall-clock")]
)
def test_low_alignment(build: AuditLake, confidence: str, method: str) -> None:
    hoot = Hoot("rio", confidence=confidence, method=method)
    build.match("2026gacmp_qm7", hoots=(hoot, Hoot(CANIVORE)))
    row = rows_by_label(_event(build))["Q7"]
    assert row["lights"]["Timing"] == "warning"
    found = check(row, "alignment")
    assert confidence in found["message"] and method in found["message"]


@pytest.mark.parametrize("anchor", ["filename", "none"])
def test_wpilog_anchor_fallback(build: AuditLake, anchor: str) -> None:
    build.match("2026gacmp_qm7", anchor=anchor)
    row = rows_by_label(_event(build))["Q7"]
    assert check(row, "anchor")["level"] == "warning"


# --- Identity ------------------------------------------------------------------------------


def test_unmapped_devices(build: AuditLake) -> None:
    build.match("2026gacmp_qm7", unmapped=((CANIVORE, "TalonFX", 42),))
    build.match("2026gacmp_qm8", unmapped=((CANIVORE, "TalonFX", 42),))
    event = _event(build)
    row = rows_by_label(event)["Q7"]
    assert row["lights"]["Identity"] == "info"
    found = check(row, "unmapped-devices")
    assert found["level"] == "info" and "TalonFX" in found["message"] and "42" in found["message"]
    assert found["link"] == "#view=setup&tab=config&robot=2026-comp"
    assert len(event["warnings"]) == 1  # once per robot, not per match
    header = event["warnings"][0]
    assert header["level"] == "warning" and header["robot"] == "2026-comp"
    assert "1 device" in header["message"]
    assert header["link"] == "#view=setup&tab=config&robot=2026-comp"


def test_no_inventory_is_info(build: AuditLake) -> None:
    build.match("2026gacmp_qm7", inventory="absent")
    found = check(rows_by_label(_event(build))["Q7"], "no-inventory")
    expected = "Devices are identified by CAN id (legacy epochs), not serial number"
    assert found["level"] == "info" and expected in found["message"]


def test_missing_signals_is_info_with_count(build: AuditLake) -> None:
    build.match("2026gacmp_qm7", missing_signals=5)
    found = check(rows_by_label(_event(build))["Q7"], "missing-signals")
    assert found["level"] == "info" and "5" in found["message"]


def test_framing(build: AuditLake) -> None:
    build.match("2026gacmp_qm7", framing="ds")
    build.match("2026gacmp_qm8", framing=None)
    rows = rows_by_label(_event(build))
    assert check(rows["Q7"], "framing")["level"] == "info"
    found = check(rows["Q8"], "framing")
    assert found["level"] == "warning" and "No auto and teleop bands" in found["message"]


# --- the table -----------------------------------------------------------------------------


def test_match_order_and_counts(build: AuditLake) -> None:
    build.match("2026gacmp_e2")
    build.match("2026gacmp_qm12", inventory="absent")
    build.match("2026gacmp_pm2", wpilog=False)
    build.match("2026gacmp_qm7", framing=None)
    build.match("2026gacmp_qm19r2")
    event = _event(build)
    assert [r["label"] for r in event["rows"]] == ["P2", "Q7", "Q12", "Q19r2", "E2"]
    assert event["counts"] == {"ok": 2, "info": 1, "warning": 1, "problem": 1}


def test_events_newest_first_and_filters(build: AuditLake) -> None:
    build.match("2026gadal_qm30", start="2026-03-01T12:00:00+00:00")
    build.match("2026gacmp_qm7", start="2026-04-09T12:00:00+00:00")
    assert [e["event"] for e in _audit(build)["events"]] == ["2026gacmp", "2026gadal"]
    lake = build.lake
    only = AuditQueries(lake, config.config_root()).audit(event="2026gadal")
    assert [e["event"] for e in only["events"]] == ["2026gadal"]
    none = AuditQueries(lake, config.config_root()).audit(robot="other-robot")
    assert none["events"] == []
    season = AuditQueries(lake, config.config_root()).audit(season=2025)
    assert season["events"] == []


def test_lights_are_the_worst_check(build: AuditLake) -> None:
    build.match("2026gacmp_qm7", inventory="absent", unmapped=((CANIVORE, "TalonFX", 42),),
                framing=None)  # fmt: skip
    row = rows_by_label(_event(build))["Q7"]
    assert row["lights"]["Identity"] == "warning" and row["level"] == "warning"


def test_empty_lake(tmp_path: Path) -> None:
    lake = AuditLake(tmp_path / "lake").done()
    assert AuditQueries(lake, config.config_root()).audit()["events"] == []
