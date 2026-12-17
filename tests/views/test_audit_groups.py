"""The two groups below the audit tables: files that never became part of a match, and
sessions with no match key.

Spec: import-status ("Files and sessions outside the audit"). Design: import-status-view D-c.
"""

from pathlib import Path
from typing import Any

from flashpoint import config
from flashpoint.views.audit import AuditQueries
from tests.views.audit_lake import AuditLake, rows_by_label


def _audit(build: AuditLake) -> dict[str, Any]:
    result: dict[str, Any] = AuditQueries(build.done(), config.config_root()).audit()
    return result


def _named(entries: list[dict[str, Any]], name: str) -> dict[str, Any]:
    found = [e for e in entries if e["name"] == name]
    assert len(found) == 1, (name, entries)
    result: dict[str, Any] = found[0]
    return result


def test_file_with_no_match_in_its_name(tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm7")
    build.quarantined("bench-test.hoot", "empty-file")
    audit = _audit(build)
    entry = _named(audit["not_in_match"], "bench-test.hoot")
    assert entry["kind"] == "quarantined" and entry["reason"] == "empty-file"
    assert "0 bytes" in entry["message"] and entry["command"] is None
    assert rows_by_label(audit["events"][0])["Q7"]["level"] == "ok"  # under no event


def test_unknown_event_and_failed_ingest(tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm7")
    build.quarantined("FRC_20260308_123000_ZZZZ_Q7.wpilog", "owlet-timeout")
    build.failed("practice.hoot", "owlet-not-cached")
    entries = _audit(build)["not_in_match"]
    unknown = _named(entries, "FRC_20260308_123000_ZZZZ_Q7.wpilog")
    assert unknown["kind"] == "quarantined"
    assert unknown["command"] == "flashpoint rebuild --quarantined"
    failed = _named(entries, "practice.hoot")
    assert failed["kind"] == "failed" and "retried on the next import" in failed["message"]


def test_given_up_pull_with_no_match_name(tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm7")
    build.pull("/home/lvuser/logs/FRC_TBD_123.wpilog", "failed", "size-mismatch")
    entry = _named(_audit(build)["not_in_match"], "FRC_TBD_123.wpilog")
    assert entry["kind"] == "pull" and entry["reason"] == "size-mismatch"
    assert entry["source"] == "10.68.29.2"
    assert entry["path"] == "/home/lvuser/logs/FRC_TBD_123.wpilog"
    assert "copy it by hand" in entry["message"]


def test_renamed_tbd_log(tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm7")
    build.pull("/home/lvuser/logs/FRC_TBD_123.wpilog", "pending", "vanished")
    audit = _audit(build)
    assert audit["not_in_match"] == []
    assert rows_by_label(audit["events"][0])["Q7"]["level"] == "ok"


def test_matched_files_are_not_listed(tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm7")
    build.quarantined("GACMP_Q7_rio_2026-03-08_12-30-00.hoot", "empty-file")
    assert _audit(build)["not_in_match"] == []


def test_session_without_a_match_key(tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm7")
    sid = build.match("", start="2026-02-20T18:30:00+00:00")  # no match key
    audit = _audit(build)
    assert len(audit["not_a_match"]) == 1
    entry = audit["not_a_match"][0]
    assert entry["session_id"] == sid and entry["robot"] == "2026-comp"
    assert entry["start"].startswith("2026-02-20T18:30")
    assert len(entry["files"]) == 3  # its wpilog and two hoots
    assert entry["replay"] is None  # Replay builds match-keyed sessions only
    assert [e["event"] for e in audit["events"]] == ["2026gacmp"]


def test_groups_on_an_empty_lake(tmp_path: Path) -> None:
    audit = _audit(AuditLake(tmp_path / "lake"))
    assert audit == {"events": [], "not_in_match": [], "not_a_match": []}
