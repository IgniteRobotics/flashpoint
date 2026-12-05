"""The served activity state: warnings, the watch, and machine-check caching.

Spec: import-activity, "Served activity state". Design: live-import-updates D-f, D-g.
"""

import json
from collections import namedtuple
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity
from flashpoint.lake.ledger import Ledger
from flashpoint.lake.paths import LakePaths
from flashpoint.web.activity import ActivityService
from tests.setup.test_fixes import fake_registry

T0 = datetime(2026, 12, 5, 18, 0, tzinfo=UTC)
GB = 1024**3
MB = 1024**2
Usage = namedtuple("Usage", "total used free")


class Clocks:
    def __init__(self) -> None:
        self.wall = T0
        self.mono = 5000.0

    def now(self) -> datetime:
        return self.wall

    def monotonic(self) -> float:
        return self.mono

    def tick(self, seconds: float) -> None:
        self.wall += timedelta(seconds=seconds)
        self.mono += seconds


class Disk:
    def __init__(self, free: int) -> None:
        self.free = free
        self.calls = 0

    def __call__(self, _path: Any) -> Usage:
        self.calls += 1
        return Usage(500 * GB, 500 * GB - self.free, self.free)


@pytest.fixture
def clocks() -> Clocks:
    return Clocks()


@pytest.fixture
def lake(tmp_path: Path) -> LakePaths:
    lake = LakePaths(tmp_path / "lake")
    lake.meta.mkdir(parents=True)
    return lake


def _service(lake: LakePaths, tmp_path: Path, clocks: Clocks, disk: Disk | None = None,
             downloaded: bool = True) -> ActivityService:  # fmt: skip
    registry = fake_registry(tmp_path)
    cache = tmp_path / "cache"
    if downloaded:
        registry(cache).binary_for(19, download=True)
    return ActivityService(
        lake,
        tmp_path / "cfg",
        cache_root=cache,
        registry=registry,
        disk_usage=disk or Disk(100 * GB),
        now=clocks.now,
        monotonic=clocks.monotonic,
    )


def _ids(state: dict[str, Any]) -> list[str]:
    return [w["id"] for w in state["warnings"]]


def _warning(state: dict[str, Any], wid: str) -> dict[str, Any]:
    (found,) = [w for w in state["warnings"] if w["id"] == wid]
    return dict(found)


def _status(lake: LakePaths, finished: datetime, warnings: list[dict[str, Any]] | None = None,
            ) -> None:  # fmt: skip
    started = finished - timedelta(seconds=5)
    lake.status.write_text(json.dumps({
        "version": 1,
        "last_cycle": {"started": started.isoformat(), "finished": finished.isoformat(),
                       "stopped": False},
        "sources": [], "warnings": warnings or [], "failed_files": [], "inbox": [],
        "ingest": None, "derive": {"pending": False, "error": None}, "errors": [],
        "backup": {"last_time": None, "result": None},
    }))  # fmt: skip


def _hoot_format(lake: LakePaths, compliancy: int = 19) -> None:
    ledger = Ledger(lake.ledger)
    try:
        ledger.execute(
            "INSERT INTO hoot_logs (log_id, bus, compliancy) VALUES (?, ?, ?)",
            ("h" * 64, "rio", compliancy),
        )
    finally:
        ledger.close()


def _ingest(lake: LakePaths, clocks: Clocks, result: str = "success",
            reason: str | None = None) -> str:  # fmt: skip
    run = activity.Run(lake.meta, "ingest", environ={}, now=clocks.now, alive=False)
    run.start(files=1, skipped=0)
    run.event("file", name="GADAL_Q11.hoot", sha256="e" * 64, type="hoot", result=result,
              reason=reason, warnings=[], match=None)  # fmt: skip
    run.end("ok" if result == "success" else "problems", counts={})
    clocks.tick(1)
    return run.id


def test_shape_on_an_empty_lake(lake: LakePaths, tmp_path: Path, clocks: Clocks) -> None:
    state = _service(lake, tmp_path, clocks).snapshot()
    assert set(state) == {"current", "recent", "warnings", "watch"}
    assert state["current"] == [] and state["recent"] == [] and state["watch"] is None
    assert state["warnings"] == []


def test_owlet_missing_for_a_format_the_lake_holds(
    lake: LakePaths, tmp_path: Path, clocks: Clocks
) -> None:
    _hoot_format(lake)
    state = _service(lake, tmp_path, clocks, downloaded=False).snapshot()
    owlet = _warning(state, "owlet")
    assert owlet["level"] == "problem" and "26.0.0-fake" in owlet["message"]
    assert owlet["fix"] == {"kind": "setup", "action": "owlet"}


def test_owlet_missing_on_an_empty_lake_is_a_warning(
    lake: LakePaths, tmp_path: Path, clocks: Clocks
) -> None:
    state = _service(lake, tmp_path, clocks, downloaded=False).snapshot()
    assert _warning(state, "owlet")["level"] == "warning"


def test_owlet_downloaded(lake: LakePaths, tmp_path: Path, clocks: Clocks) -> None:
    _hoot_format(lake)
    assert "owlet" not in _ids(_service(lake, tmp_path, clocks).snapshot())


@pytest.mark.parametrize(
    ("free", "level", "shown"),
    [(800 * MB, "problem", "800 MB"), (3 * GB, "warning", "3.0 GB"), (10 * GB, None, None)],
)
def test_lake_disk(lake: LakePaths, tmp_path: Path, clocks: Clocks, free: int,
                   level: str | None, shown: str | None) -> None:  # fmt: skip
    state = _service(lake, tmp_path, clocks, Disk(free)).snapshot()
    if level is None:
        assert "lake-disk" not in _ids(state)
        return
    disk = _warning(state, "lake-disk")
    assert disk["level"] == level and shown in disk["message"]
    assert disk["fix"]


def test_robot_space(lake: LakePaths, tmp_path: Path, clocks: Clocks) -> None:
    low = {"kind": "low-space", "host": "10.68.29.2", "root": "/home/lvuser/logs",
           "free_bytes": 50 * MB}  # fmt: skip
    _status(lake, T0 - timedelta(seconds=10), [low])
    robot = _warning(_service(lake, tmp_path, clocks).snapshot(), "robot-space")
    assert robot["level"] == "warning"
    assert "10.68.29.2" in robot["message"] and "50 MB" in robot["message"]


def test_watch_running(lake: LakePaths, tmp_path: Path, clocks: Clocks) -> None:
    _status(lake, T0 - timedelta(seconds=20))
    state = _service(lake, tmp_path, clocks).snapshot()
    assert state["watch"] == {"running": True, "last_cycle": (T0 - timedelta(seconds=20))
                              .isoformat()}  # fmt: skip
    assert "watch-stopped" not in _ids(state)


def test_watch_died(lake: LakePaths, tmp_path: Path, clocks: Clocks) -> None:
    _status(lake, T0 - timedelta(minutes=5))
    state = _service(lake, tmp_path, clocks).snapshot()
    assert state["watch"]["running"] is False
    stopped = _warning(state, "watch-stopped")
    assert (
        stopped["level"] == "warning"
        and stopped["since"] == (T0 - timedelta(minutes=5)).isoformat()
    )


def test_watch_busy_in_a_long_cycle_is_running(
    lake: LakePaths, tmp_path: Path, clocks: Clocks
) -> None:
    _status(lake, T0 - timedelta(minutes=5))
    run = activity.Run(lake.meta, "acquire", environ={activity.TRIGGER_ENV: "acquire"},
                       now=clocks.now, alive=False)  # fmt: skip
    run.start()
    state = _service(lake, tmp_path, clocks).snapshot()
    assert state["watch"]["running"] is True and "watch-stopped" not in _ids(state)


def test_watch_from_last_month_is_not_a_warning(
    lake: LakePaths, tmp_path: Path, clocks: Clocks
) -> None:
    _status(lake, T0 - timedelta(days=30))
    state = _service(lake, tmp_path, clocks).snapshot()
    assert state["watch"]["running"] is False and "watch-stopped" not in _ids(state)


def test_last_import_with_problems(lake: LakePaths, tmp_path: Path, clocks: Clocks) -> None:
    service = _service(lake, tmp_path, clocks)
    _ingest(lake, clocks, "quarantined", "empty-file")
    last = _warning(service.snapshot(), "last-import")
    assert last["level"] == "warning"
    assert "GADAL_Q11.hoot" in last["message"] and "empty-file" in last["message"]
    _ingest(lake, clocks)
    assert "last-import" not in _ids(service.snapshot())


def test_machine_checks_are_cached_for_a_minute(
    lake: LakePaths, tmp_path: Path, clocks: Clocks
) -> None:
    disk = Disk(100 * GB)
    service = _service(lake, tmp_path, clocks, disk)
    service.snapshot()
    clocks.tick(30)
    service.snapshot()
    assert disk.calls == 1
    clocks.tick(31)
    service.snapshot()
    assert disk.calls == 2
    _ingest(lake, clocks)  # an import ended: check again
    service.snapshot()
    assert disk.calls == 3
    service.snapshot()
    assert disk.calls == 3


def test_owlet_check_never_downloads(lake: LakePaths, tmp_path: Path, clocks: Clocks) -> None:
    _hoot_format(lake)
    _service(lake, tmp_path, clocks, downloaded=False).snapshot()
    assert [p for p in (tmp_path / "cache").rglob("*") if p.is_file()] == []
