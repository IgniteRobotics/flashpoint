"""Missing match rows from the cached The Blue Alliance schedule.

Spec: import-status ("Audit table": missing match rows; "Qualification schedule from The Blue
Alliance": "Restored offline"). Design: import-status-view D-d, D-d2.
"""

import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from flashpoint import config
from flashpoint.acquire.backup import restore, run_backup
from flashpoint.cli import main
from flashpoint.lake.paths import LakePaths
from flashpoint.meta import schedule
from flashpoint.views.audit import AuditQueries
from tests.acquire.test_backup_activity import fake_rclone  # noqa: F401 - pytest fixture
from tests.views.audit_lake import AuditLake, rows_by_label
from tests.wpilog_builder import WpilogBuilder

KEY = "tba-test-key-0123456789abcdef"


@pytest.fixture
def root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A config root with team 6829 and a read key (the schedule check is on)."""
    target = tmp_path / "cfg"
    shutil.copytree(config.config_root(), target)
    path = target / "acquire.toml"
    path.write_text(path.read_text() + f'tba_key = "{KEY}"\n')
    monkeypatch.delenv("FLASHPOINT_TBA_KEY", raising=False)
    return target


def _event(lake: LakePaths, root: Path, event: str = "2026gacmp") -> dict[str, Any]:
    events = {e["event"]: e for e in AuditQueries(lake, root).audit()["events"]}
    found: dict[str, Any] = events[event]
    return found


def test_scheduled_match_with_no_logs(tmp_path: Path, root: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm4")
    build.match("2026gacmp_qm19")
    build.schedule("2026gacmp", [4, 11, 19], fetched_at=datetime(2026, 3, 9, 10, tzinfo=UTC))
    event = _event(build.done(), root)
    assert [r["label"] for r in event["rows"]] == ["Q4", "Q11", "Q19"]
    missing = rows_by_label(event)["Q11"]
    assert missing["missing"] is True and missing["sessions"] == []
    assert missing["lights"]["Logs"] == "warning" and missing["level"] == "warning"
    message = missing["checks"][0]["message"]
    assert "6829" in message and "The Blue Alliance" in message and "2026-03-09" in message
    assert "USB stick" in message and "robot pull" in message
    assert rows_by_label(event)["Q4"]["missing"] is False
    assert event["counts"]["warning"] == 1
    assert event["schedule"]["checked"] is True


def test_unplayed_and_playoff_matches_are_not_missing(tmp_path: Path, root: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm4")
    build.match("2026gacmp_e2")
    build.schedule("2026gacmp", [4], unplayed=(80,))
    event = _event(build.done(), root)
    assert [r["label"] for r in event["rows"]] == ["Q4", "E2"]


def test_a_match_with_only_a_bad_file_is_not_missing(tmp_path: Path, root: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm4")
    build.quarantined("GACMP_Q11_rio_2026-03-08_12-30-00.hoot")
    build.schedule("2026gacmp", [4, 11])
    row = rows_by_label(_event(build.done(), root))["Q11"]
    assert row["missing"] is False and row["lights"]["Import"] == "problem"


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("no-schedule", "not fetched yet"),
        ("no-key", "no The Blue Alliance read key"),
        ("no-team", "no team number"),
    ],
)
def test_no_schedule(tmp_path: Path, root: Path, change: str, reason: str) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm4")
    build.match("2026gacmp_qm19")
    if change != "no-schedule":
        build.schedule("2026gacmp", [4, 11, 19])
    path = root / "acquire.toml"
    if change == "no-key":
        path.write_text(path.read_text().replace(f'tba_key = "{KEY}"\n', ""))
    if change == "no-team":
        path.write_text(path.read_text().replace("team = 6829\n", ""))
    event = _event(build.done(), root)
    assert [r["label"] for r in event["rows"]] == ["Q4", "Q19"]
    assert event["schedule"]["checked"] is False
    message = event["schedule"]["message"]
    assert message.startswith("Missing matches not checked: no schedule") and reason in message


def _q4(tmp_path: Path) -> LakePaths:
    b = WpilogBuilder().start(1, "NT:/FMSInfo/EventName", "string").start(2, "x", "double")
    b.string(1, 10, "GACMP")
    b.double(2, 20, 1.0)
    log = b.write(tmp_path / "FRC_20260308_151200_GACMP_Q4.wpilog")
    lake = LakePaths(tmp_path / "lake")
    assert main(["ingest", "--lake", str(lake.root), "--no-derive", str(log)]) == 0
    assert main(["derive", "--lake", str(lake.root)]) == 0
    played = [schedule.ScheduledMatch(n, played=True) for n in (4, 11)]
    schedule.write_schedule(lake.meta, "2026gacmp", played, datetime(2026, 3, 9, tzinfo=UTC))
    return lake


@pytest.mark.usefixtures("fake_rclone")
def test_restored_offline(tmp_path: Path, root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(schedule, "TBA_BASE_URL", "http://127.0.0.1:9/unreachable")
    lake = _q4(tmp_path)
    before = [(r["label"], r["missing"]) for r in _event(lake, root)["rows"]]
    assert before == [("Q4", False), ("Q11", True)]
    remote = tmp_path / "remote"
    run_backup(lake, str(remote))
    restored = LakePaths(tmp_path / "restored")
    restore(restored, str(remote))
    assert main(["rebuild", "--lake", str(restored.root), "--no-report"]) == 0
    after = [(r["label"], r["missing"]) for r in _event(restored, root)["rows"]]
    assert after == before
