"""The cached The Blue Alliance schedules are lake data: backup carries them, restore brings
them back, and a rebuild keeps them, so a lake restored with no network still checks for
missing matches.

Spec: import-status, "Qualification schedule from The Blue Alliance" ("Restored offline").
Design: import-status-view D-d2. The audit-level comparison of missing match rows is in the
audit tests (task 3.3).
"""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from flashpoint.acquire.backup import restore, run_backup
from flashpoint.cli import main
from flashpoint.lake.paths import LakePaths
from flashpoint.meta import schedule
from tests.acquire.test_backup_activity import fake_rclone  # noqa: F401 - pytest fixture
from tests.wpilog_builder import WpilogBuilder

EVENT = "2026gacmp"
FETCHED = datetime(2026, 3, 8, 18, 0, tzinfo=UTC)
MATCHES = [schedule.ScheduledMatch(n, played=True) for n in (4, 11, 19)]


def _lake(tmp_path: Path) -> LakePaths:
    b = WpilogBuilder().start(1, "NT:/FMSInfo/EventName", "string").start(2, "x", "double")
    b.string(1, 10, "GACMP")
    b.double(2, 20, 1.0)
    log = b.write(tmp_path / "FRC_20260308_151200_GACMP_Q4.wpilog")
    lake = LakePaths(tmp_path / "lake")
    assert main(["ingest", "--lake", str(lake.root), "--no-derive", str(log)]) == 0
    assert main(["derive", "--lake", str(lake.root)]) == 0
    schedule.write_schedule(lake.meta, EVENT, MATCHES, FETCHED)
    return lake


@pytest.mark.usefixtures("fake_rclone")
def test_restored_offline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FLASHPOINT_TBA_KEY", raising=False)  # nothing may be fetched
    monkeypatch.setattr(schedule, "TBA_BASE_URL", "http://127.0.0.1:9/unreachable")
    lake = _lake(tmp_path)
    original = schedule.schedule_path(lake.meta, EVENT).read_bytes()
    remote = tmp_path / "remote"
    run_backup(lake, str(remote))

    restored = LakePaths(tmp_path / "restored")
    restore(restored, str(remote))
    assert schedule.schedule_path(restored.meta, EVENT).read_bytes() == original

    assert main(["rebuild", "--lake", str(restored.root), "--no-report"]) == 0
    cached = schedule.load_schedule(restored.meta, EVENT)
    assert cached is not None
    assert list(cached.matches) == MATCHES and cached.fetched_at == FETCHED
