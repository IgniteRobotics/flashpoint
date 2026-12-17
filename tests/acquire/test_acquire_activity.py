"""The acquire cycle writes its imports to the activity journal.

Spec: import-activity ("Activity journal": acquire events, "Idle watch cycles"; "Linked steps":
"One import from the watch"; "Interrupted runs": "Watch stopped"; "Journal writes never fail an
import": dry run). Design: live-import-updates D-b.
"""

import os
import sys
import threading
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity
from flashpoint.acquire.config import AcquireConfig
from flashpoint.acquire.cycle import run_cycle
from flashpoint.acquire.pulls import PullLedger
from flashpoint.acquire.removable import RemovableMedia
from flashpoint.acquire.robot import RobotClient
from flashpoint.acquire.volumes import Volume
from flashpoint.acquire.watch import run_acquire
from flashpoint.lake.paths import LakePaths
from tests.acquire.fake_robot import FakeRobot
from tests.acquire.helpers import put_robot_file, synthetic_wpilog

ROOT = "/home/lvuser/logs"
Q7 = "FRC_20260409_215113_GACMP_Q7.wpilog"
ACTIVE = "FRC_20260409_221500_GACMP_Q8.wpilog"


def _no_sleep(_: float) -> None:
    pass


def _no_robot(_config: AcquireConfig) -> RobotClient | None:
    return None


class Detector:
    def __init__(self, *plugged: Volume) -> None:
        self.plugged = list(plugged)

    def __call__(self) -> list[Volume]:
        return list(self.plugged)


@pytest.fixture(autouse=True)
def _isolated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLASHPOINT_CACHE", str(tmp_path / "cache"))
    monkeypatch.delenv(activity.PARENT_ENV, raising=False)
    monkeypatch.delenv(activity.TRIGGER_ENV, raising=False)


@pytest.fixture
def lake(tmp_path: Path) -> LakePaths:
    return LakePaths(tmp_path / "lake")


@pytest.fixture
def pulls(lake: LakePaths) -> Any:
    ledger = PullLedger(lake.ledger)
    yield ledger
    ledger.close()


def _media(pulls: PullLedger, lake: LakePaths, *plugged: Volume) -> RemovableMedia:
    return RemovableMedia(
        pulls, lake.inbox, enabled=True, settle_s=0, sleep=_no_sleep, detect=Detector(*plugged)
    )


def _stick(tmp_path: Path) -> Volume:
    stick = Volume("VOL-1", "ROBOTLOGS", tmp_path / "Volumes" / "ROBOTLOGS")
    target = stick.mount / "logs" / Q7
    target.parent.mkdir(parents=True)
    target.write_bytes(synthetic_wpilog())
    os.utime(target, (500, 500))
    return stick


def _cycle(lake: LakePaths, pulls: PullLedger, media: RemovableMedia, **kwargs: Any) -> Any:
    kwargs.setdefault("connect", _no_robot)
    kwargs.setdefault("sleep", _no_sleep)
    kwargs.setdefault("stop", threading.Event())
    return run_cycle(AcquireConfig(settle_s=0), lake, pulls, media, **kwargs)


def _events(lake: LakePaths) -> list[dict[str, Any]]:
    return [e for e in activity.read_journal(lake.meta) if e["kind"] != "alive"]


def _root_of(events: list[dict[str, Any]], run: str) -> str:
    parents = {e["run"]: e["parent"] for e in events}
    while parents.get(run):
        run = str(parents[run])  # walks up to the root
    return run


def test_idle_cycles_write_nothing(lake: LakePaths, pulls: PullLedger) -> None:
    media = _media(pulls, lake)
    for _ in range(10):
        _cycle(lake, pulls, media)
    assert activity.read_journal(lake.meta) == []


def test_idle_one_shot_acquire_writes_nothing(lake: LakePaths) -> None:
    config = AcquireConfig(hosts=["127.0.0.1:1"], removable_media=False, settle_s=0)
    assert run_acquire(config, lake, watch=False) == 0
    assert activity.read_journal(lake.meta) == []


def test_dry_run_writes_nothing(lake: LakePaths, pulls: PullLedger, tmp_path: Path) -> None:
    _cycle(lake, pulls, _media(pulls, lake, _stick(tmp_path)), dry_run=True)
    assert activity.read_journal(lake.meta) == []


def test_one_import_from_a_volume(lake: LakePaths, pulls: PullLedger, tmp_path: Path) -> None:
    _cycle(lake, pulls, _media(pulls, lake, _stick(tmp_path)))
    events = _events(lake)
    roots = {e["run"] for e in events if e["parent"] is None}
    assert len(roots) == 1
    (root,) = roots
    acquire = [e for e in events if e["run"] == root]
    assert acquire[0]["step"] == "acquire" and acquire[0]["kind"] == "run-start"
    assert {e["trigger"] for e in events} == {"acquire"}
    kinds = [e["kind"] for e in acquire]
    assert kinds[:2] == ["run-start", "pull-start"]
    pull_start = acquire[1]
    assert (pull_start["source"], pull_start["label"], pull_start["files"]) == (
        "volume", "ROBOTLOGS", 1
    )  # fmt: skip
    (pull_file,) = [e for e in acquire if e["kind"] == "pull-file"]
    assert (pull_file["name"], pull_file["result"], pull_file["reason"]) == (Q7, "verified", None)
    (pull_end,) = [e for e in acquire if e["kind"] == "pull-end"]
    assert pull_end["label"] == "ROBOTLOGS" and pull_end["counts"] == {"verified": 1}
    (eject,) = [e for e in acquire if e["kind"] == "eject-ok"]
    assert eject["label"] == "ROBOTLOGS"
    assert kinds.index("pull-start") < kinds.index("pull-file") < kinds.index("pull-end")
    steps = {e["step"] for e in events if e["run"] != root}
    assert steps == {"ingest", "derive", "report"}
    assert all(_root_of(events, e["run"]) == root for e in events)
    ingest = next(e for e in events if e["step"] == "ingest")
    assert ingest["parent"] == root
    assert events[-1]["run"] == root and events[-1]["kind"] == "run-end"
    assert events[-1]["outcome"] == "ok"
    (report_end,) = [e for e in events if e["step"] == "report" and e["kind"] == "run-end"]
    assert report_end["matches"] == ["2026gacmp_qm7"]


def test_robot_pull(tmp_path: Path, fake_robot: FakeRobot) -> None:
    put_robot_file(fake_robot.root, f"{ROOT}/{Q7}", synthetic_wpilog(), 1000)
    put_robot_file(fake_robot.root, f"{ROOT}/{ACTIVE}", synthetic_wpilog(3), 2000)
    lake = LakePaths(tmp_path / "lake")
    host = f"{fake_robot.host}:{fake_robot.port}"
    config = AcquireConfig(hosts=[host], settle_s=0, removable_media=False)
    assert run_acquire(config, lake, watch=False) == 0
    events = _events(lake)
    (start,) = [e for e in events if e["kind"] == "pull-start"]
    assert (start["source"], start["label"], start["files"]) == ("robot", host, 1)
    (pulled,) = [e for e in events if e["kind"] == "pull-file"]
    assert (pulled["name"], pulled["result"]) == (Q7, "verified")
    assert [e["kind"] for e in events if e["kind"] == "eject-ok"] == []


def test_owed_build_alone_is_an_import(lake: LakePaths, pulls: PullLedger, tmp_path: Path) -> None:
    _cycle(lake, pulls, _media(pulls, lake, _stick(tmp_path)), report_command=_failing)
    before = len({e["run"] for e in _events(lake) if e["parent"] is None})
    result = _cycle(lake, pulls, _media(pulls, lake), report_pending=True)
    assert result.report_pending is False
    roots = [e for e in _events(lake) if e["parent"] is None and e["kind"] == "run-start"]
    assert len(roots) == before + 1  # a cycle with only an owed Replay build still records


def _failing(_lake: LakePaths) -> list[str]:
    return [sys.executable, "-c", "raise SystemExit(1)"]


SLOW_INGEST = """
import sys, time
from pathlib import Path
from flashpoint import activity

run = activity.Run(Path(sys.argv[1]), "ingest")
run.start(files=1, skipped=0)
time.sleep(60)
run.end("ok")
"""


@pytest.mark.skipif(sys.platform == "win32", reason="stops the group with SIGTERM (POSIX)")
def test_stopped_cycle_and_its_ingest_end_stopped(lake: LakePaths, pulls: PullLedger) -> None:
    lake.inbox.mkdir(parents=True)
    (lake.inbox / Q7).write_bytes(synthetic_wpilog())

    def slow(_paths: Sequence[Path], lk: LakePaths) -> list[str]:
        return [sys.executable, "-c", SLOW_INGEST, str(lk.meta)]

    stop = threading.Event()

    def stop_once_ingesting() -> None:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if any(e["step"] == "ingest" for e in activity.read_journal(lake.meta)):
                stop.set()
                return
            time.sleep(0.05)

    watcher = threading.Thread(target=stop_once_ingesting, daemon=True)
    watcher.start()
    result = _cycle(lake, pulls, _media(pulls, lake), stop=stop, ingest_command=slow)
    watcher.join(5)
    assert result.stopped
    events = _events(lake)
    ends = {e["step"]: e for e in events if e["kind"] == "run-end"}
    assert ends["acquire"]["outcome"] == "stopped"
    assert ends["ingest"]["outcome"] == "stopped"
    ingest_start = next(e for e in events if e["step"] == "ingest")
    assert ingest_start["parent"] == ends["acquire"]["run"]
