"""Pull retries and failures in an import's outcome and problem list.

Spec: import-activity ("Activity journal": "Pull retried next cycle"; "Served activity state":
"Failed pull"). Added 2026-12-15 after the field run on PR #167, with mentor approval: a pull
that vanished mid-copy made the import PROBLEMS with nothing listed.
"""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity
from flashpoint.acquire.cycle import CycleResult, SourceOutcome, _Activity
from flashpoint.acquire.transfer import TransferResult, TransferStatus
from flashpoint.lake.paths import LakePaths

T0 = datetime(2026, 12, 15, 20, 0, tzinfo=UTC)
WPILOG = "FRC_TBD_00bb85c0ce1a7bc3.wpilog"
HOOT = "rio_2026-04-05_16-48-08.hoot"
HOST = "10.68.29.2"


@pytest.fixture(autouse=True)
def _isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(activity.PARENT_ENV, raising=False)
    monkeypatch.delenv(activity.TRIGGER_ENV, raising=False)


class Wall:
    def __init__(self) -> None:
        self.t = T0

    def __call__(self) -> datetime:
        self.t += timedelta(seconds=1)
        return self.t


def _events(lake: LakePaths) -> list[dict[str, Any]]:
    text = activity.journal_path(lake.meta).read_text(encoding="utf-8")
    return [json.loads(line) for line in text.splitlines()]


def _cycle_outcome(tmp_path: Path, status: TransferStatus, reason: str) -> str:
    lake = LakePaths(tmp_path / "lake")
    act = _Activity(lake, enabled=True)
    act.ensure()
    pulled = TransferResult(f"/home/lvuser/logs/{HOOT}", tmp_path / HOOT, 10,
                            TransferStatus.VERIFIED)  # fmt: skip
    other = TransferResult(f"/home/lvuser/logs/{WPILOG}", tmp_path / WPILOG, 0, status, reason)
    result = CycleResult(
        started="2026-12-16T01:08:43+00:00",
        sources=[SourceOutcome("robot", HOST, HOST, transfers=[pulled, other])],
    )
    act.end(result, stopped=False)
    last = _events(lake)[-1]
    assert (last["step"], last["kind"]) == ("acquire", "run-end")
    return str(last["outcome"])


# --- the cycle's outcome ---------------------------------------------------------------------


def test_retried_pull_leaves_the_cycle_ok(tmp_path: Path) -> None:
    # The file vanished mid-copy; the next cycle tries it again, so nothing is wrong yet.
    assert _cycle_outcome(tmp_path, TransferStatus.RETRY, "vanished") == "ok"


def test_failed_pull_makes_the_cycle_problems(tmp_path: Path) -> None:
    # The third failed attempt: no automatic retry, so someone has to look.
    assert _cycle_outcome(tmp_path, TransferStatus.FAILED, "size-mismatch") == "problems"


# --- the served import -----------------------------------------------------------------------


def _pull_import(meta: Path, wall: Wall, result: str, reason: str | None, outcome: str) -> None:
    root = activity.Run(meta, "acquire", trigger="acquire", environ={}, now=wall, alive=False,
                        signals=False)  # fmt: skip
    root.start()
    root.event("pull-start", source="robot", label=HOST, files=2)
    root.event("pull-file", label=HOST, name=HOOT, result="verified", reason=None)
    root.event("pull-file", label=HOST, name=WPILOG, result=result, reason=reason)
    root.event("pull-end", label=HOST, counts={"verified": 1, result: 1})
    ingest = activity.Run(meta, "ingest", environ=root.child_env({}), now=wall, alive=False,
                          signals=False)  # fmt: skip
    ingest.start(files=1, skipped=0)
    ingest.event("file", name=HOOT, sha256="a" * 64, type="hoot", result="success", reason=None,
                 warnings=[], match=None)  # fmt: skip
    ingest.end("ok", counts={})
    root.end(outcome)


def _newest(meta: Path, wall: Wall) -> dict[str, Any]:
    recent = activity.ActivityReader(meta, now=wall).state()["recent"]
    assert recent, "no import read from the journal"
    return dict(recent[0])


def test_failed_pull_is_listed_as_a_problem(tmp_path: Path) -> None:
    meta, wall = tmp_path / "lake" / "meta", Wall()
    _pull_import(meta, wall, "failed", "size-mismatch", "problems")
    item = _newest(meta, wall)
    assert item["outcome"] == "problems"
    assert item["files"] == {"ingested": 1, "failed": 1, "quarantined": 0, "skipped": 0}
    assert item["problems"] == [{"name": WPILOG, "result": "failed", "reason": "size-mismatch"}]


def test_retried_pull_is_not_a_problem(tmp_path: Path) -> None:
    meta, wall = tmp_path / "lake" / "meta", Wall()
    _pull_import(meta, wall, "retry", "vanished", "ok")
    item = _newest(meta, wall)
    assert item["outcome"] == "ok"
    assert item["files"] == {"ingested": 1, "failed": 0, "quarantined": 0, "skipped": 0}
    assert item["problems"] == []
