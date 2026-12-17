"""`ingest`, `rebuild`, `derive` and `report` write their runs to the activity journal.

Spec: import-activity ("Activity journal", "Linked steps", "Journal writes never fail an
import"). Design: live-import-updates D-b.
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity
from flashpoint.acquire.watch import AcquireLock
from flashpoint.cli import main
from flashpoint.lake.paths import LakePaths
from tests.conftest import REPO_CONFIG
from tests.wpilog_builder import WpilogBuilder

Q7 = "FRC_20260409_215113_GACMP_Q7.wpilog"
Q8 = "FRC_20260409_221500_GACMP_Q8.wpilog"


def _wpilog(path: Path, records: int = 2) -> Path:
    b = WpilogBuilder().start(1, "NT:/FMSInfo/EventName", "string").start(2, "x", "double")
    b.string(1, 10, "GACMP")
    for i in range(records):
        b.double(2, 20 + i, float(i))
    return b.write(path)


def _bad(path: Path) -> Path:
    path.write_bytes(b"x" * 20)
    return path


def _events(lake: Path) -> list[dict[str, Any]]:
    return activity.read_journal(lake / "meta")


def _runs(events: list[dict[str, Any]], step: str) -> list[str]:
    seen: list[str] = []
    for e in events:
        if e["step"] == step and e["run"] not in seen:
            seen.append(e["run"])
    return seen


def _of(events: list[dict[str, Any]], run: str, kind: str | None = None) -> list[dict[str, Any]]:
    return [e for e in events if e["run"] == run and (kind is None or e["kind"] == kind)]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv(activity.PARENT_ENV, raising=False)
    monkeypatch.delenv(activity.TRIGGER_ENV, raising=False)
    monkeypatch.setenv("FLASHPOINT_CACHE", str(tmp_path / "cache"))


class FakeRuns:
    """Stands in for `subprocess.run`: records each child's argv, env and the journal's
    length when it started."""

    def __init__(self, lake: Path) -> None:
        self.lake = lake
        self.calls: list[tuple[str, dict[str, str], int]] = []
        self.codes = {"derive": 0, "report": 0}

    def __call__(self, args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        env = kwargs.get("env") or {}
        self.calls.append((args[3], dict(env), len(_events(self.lake))))
        return subprocess.CompletedProcess(args, self.codes[args[3]], "", "")


@pytest.fixture
def runs(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> FakeRuns:
    fake = FakeRuns(tmp_path / "lake")
    monkeypatch.setattr(subprocess, "run", fake)
    return fake


# --- ingest -------------------------------------------------------------------------------


def test_ingest_run(tmp_path: Path, runs: FakeRuns) -> None:
    lake = tmp_path / "lake"
    log = _wpilog(tmp_path / Q7)
    assert main(["ingest", "--lake", str(lake), str(log)]) == 0
    events = _events(lake)
    (run,) = _runs(events, "ingest")
    start, *files, end = _of(events, run)
    assert (start["kind"], start["files"], start["skipped"]) == ("run-start", 1, 0)
    assert (start["parent"], start["trigger"]) == (None, "manual")
    (file,) = files
    assert file["kind"] == "file" and file["name"] == Q7 and file["type"] == "wpilog"
    assert len(file["sha256"]) == 64 and file["result"] == "success"
    assert file["reason"] is None and file["warnings"] == []
    assert file["match"] == "2026gacmp_qm7"
    assert end["kind"] == "run-end" and end["outcome"] == "ok"
    assert end["counts"] == {
        "ingested": 1, "skipped": 0, "failed": 0, "quarantined": 0, "quarantined_earlier": 0
    }  # fmt: skip


def test_children_get_the_ingest_as_parent_and_it_ends_last(tmp_path: Path, runs: FakeRuns) -> None:
    lake = tmp_path / "lake"
    assert main(["ingest", "--lake", str(lake), str(_wpilog(tmp_path / Q7))]) == 0
    events = _events(lake)
    (run,) = _runs(events, "ingest")
    assert [c[0] for c in runs.calls] == ["derive", "report"]
    for _step, env, journal_length in runs.calls:
        assert env[activity.PARENT_ENV] == run and env[activity.TRIGGER_ENV] == "manual"
        assert journal_length < len(events)  # the ingest's run-end came after the child
    assert events[-1]["run"] == run and events[-1]["kind"] == "run-end"


def test_quarantined_file(tmp_path: Path, runs: FakeRuns) -> None:
    lake = tmp_path / "lake"
    good, bad = _wpilog(tmp_path / Q7), _bad(tmp_path / "bad.wpilog")
    assert main(["ingest", "--lake", str(lake), str(good), str(bad)]) == 1
    events = _events(lake)
    (run,) = _runs(events, "ingest")
    files = {f["name"]: f for f in _of(events, run, "file")}
    assert files["bad.wpilog"]["result"] == "quarantined"
    assert files["bad.wpilog"]["reason"] == "invalid-header"
    assert files[Q7]["result"] == "success"
    (end,) = _of(events, run, "run-end")
    assert end["outcome"] == "problems" and end["counts"]["quarantined"] == 1


def test_failed_derive_fails_the_ingest_run(tmp_path: Path, runs: FakeRuns) -> None:
    runs.codes["derive"] = 1
    lake = tmp_path / "lake"
    assert main(["ingest", "--lake", str(lake), str(_wpilog(tmp_path / Q7))]) == 1
    events = _events(lake)
    (run,) = _runs(events, "ingest")
    (end,) = _of(events, run, "run-end")
    assert end["outcome"] == "failed"


def test_nothing_new(tmp_path: Path, runs: FakeRuns) -> None:
    lake = tmp_path / "lake"
    log = _wpilog(tmp_path / Q7)
    assert main(["ingest", "--lake", str(lake), str(log)]) == 0
    calls = len(runs.calls)
    assert main(["ingest", "--lake", str(lake), str(log)]) == 0
    events = _events(lake)
    second = _runs(events, "ingest")[1]
    start, end = _of(events, second)
    assert (start["files"], start["skipped"]) == (0, 1)
    assert end["kind"] == "run-end" and end["outcome"] == "ok"
    assert len(runs.calls) == calls  # no derive or Replay build
    assert _runs(events, "derive") == [] and _runs(events, "report") == []


def test_quarantined_earlier_is_counted_not_listed(tmp_path: Path, runs: FakeRuns) -> None:
    lake = tmp_path / "lake"
    bad = _bad(tmp_path / "bad.wpilog")
    main(["ingest", "--lake", str(lake), str(bad)])
    assert main(["ingest", "--lake", str(lake), str(bad)]) == 0
    events = _events(lake)
    second = _runs(events, "ingest")[1]
    assert _of(events, second, "file") == []
    (end,) = _of(events, second, "run-end")
    assert end["counts"]["quarantined_earlier"] == 1 and end["outcome"] == "ok"


def test_read_only_journal(
    tmp_path: Path, runs: FakeRuns, capsys: pytest.CaptureFixture[str]
) -> None:
    if sys.platform != "win32" and os.geteuid() == 0:
        pytest.skip("root ignores file permissions")
    lake = LakePaths(tmp_path / "lake")
    lake.meta.mkdir(parents=True)
    journal = lake.meta / "activity.jsonl"
    journal.write_text("")
    journal.chmod(0o444)
    try:
        code = main(["ingest", "--lake", str(lake.root), str(_wpilog(tmp_path / Q7))])
    finally:
        journal.chmod(0o644)
    out = capsys.readouterr()
    assert code == 0
    assert "1 ingested, 0 skipped, 0 failed" in out.out
    assert len([line for line in out.err.splitlines() if str(journal) in line]) == 1, out.err
    assert journal.read_text() == ""


def test_rebuild_run(tmp_path: Path, runs: FakeRuns) -> None:
    lake = tmp_path / "lake"
    main(["ingest", "--lake", str(lake), "--no-derive", str(_bad(tmp_path / "bad.wpilog"))])
    assert main(["rebuild", "--lake", str(lake), "--quarantined"]) == 1
    events = _events(lake)
    (run,) = _runs(events, "rebuild")
    start, file, end = _of(events, run)
    assert (start["kind"], start["files"]) == ("run-start", 1)
    assert (file["result"], file["reason"]) == ("quarantined", "invalid-header")
    assert end["kind"] == "run-end" and end["outcome"] == "problems"


# --- derive and report --------------------------------------------------------------------


def _ingested(tmp_path: Path, *names: str) -> Path:
    lake = tmp_path / "lake"
    logs = [str(_wpilog(tmp_path / n, records=2 + i)) for i, n in enumerate(names)]
    assert main(["ingest", "--lake", str(lake), "--no-derive", *logs]) == 0
    return lake


def test_manual_derive_and_report(tmp_path: Path) -> None:
    lake = _ingested(tmp_path, Q7, Q8)
    assert main(["derive", "--lake", str(lake)]) == 0
    assert main(["report", "--lake", str(lake)]) == 0
    events = _events(lake)
    (derive,) = _runs(events, "derive")
    start, *_alive, end = _of(events, derive)
    assert (start["kind"], start["parent"], start["trigger"]) == ("run-start", None, "manual")
    assert (end["kind"], end["outcome"], end["sessions"]) == ("run-end", "ok", 2)
    (report,) = _runs(events, "report")
    (end,) = _of(events, report, "run-end")
    assert end["outcome"] == "ok"
    assert sorted(end["matches"]) == ["2026gacmp_qm7", "2026gacmp_qm8"]
    assert main(["report", "--lake", str(lake)]) == 0  # nothing changed
    second = _runs(_events(lake), "report")[1]
    (end,) = _of(_events(lake), second, "run-end")
    assert (end["outcome"], end["matches"]) == ("ok", [])


def test_derive_error_is_recorded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lake = _ingested(tmp_path, Q7)
    broken = tmp_path / "cfg"
    shutil.copytree(REPO_CONFIG, broken)
    robot = broken / "robots" / "2026-comp.toml"
    robot.write_text(robot.read_text() + "\nbogus_key = 1\n")
    monkeypatch.setenv("FLASHPOINT_CONFIG", str(broken))
    assert main(["derive", "--lake", str(lake)]) != 0
    events = _events(lake)
    (derive,) = _runs(events, "derive")
    (end,) = _of(events, derive, "run-end")
    assert end["outcome"] == "failed" and "bogus_key" in end["error"]


def test_report_lock_held_is_recorded(tmp_path: Path) -> None:
    lake = _ingested(tmp_path, Q7)
    assert main(["derive", "--lake", str(lake)]) == 0
    with AcquireLock(lake / "meta" / "report.lock"):
        assert main(["report", "--lake", str(lake)]) == 3
    events = _events(lake)
    (report,) = _runs(events, "report")
    (end,) = _of(events, report, "run-end")
    assert end["outcome"] == "failed" and "already running" in end["error"]


def test_derive_report_child_has_the_derive_as_parent(tmp_path: Path, runs: FakeRuns) -> None:
    lake = _ingested(tmp_path, Q7)
    runs.calls.clear()
    assert main(["derive", "--lake", str(lake), "--report"]) == 0
    (derive,) = _runs(_events(lake), "derive")
    ((step, env, _length),) = runs.calls
    assert step == "report" and env[activity.PARENT_ENV] == derive


def test_setup_trigger_makes_a_setup_root(
    tmp_path: Path, runs: FakeRuns, monkeypatch: pytest.MonkeyPatch
) -> None:
    lake = _ingested(tmp_path, Q7)
    runs.calls.clear()
    monkeypatch.setenv(activity.TRIGGER_ENV, "setup")
    assert main(["derive", "--lake", str(lake), "--report"]) == 0
    events = _events(lake)
    (derive,) = _runs(events, "derive")
    (start,) = _of(events, derive, "run-start")
    assert (start["parent"], start["trigger"]) == (None, "setup")
    ((_step, env, _length),) = runs.calls
    assert env[activity.TRIGGER_ENV] == "setup" and env[activity.PARENT_ENV] == derive


def test_real_children_link_to_the_ingest(tmp_path: Path) -> None:
    """No fakes: the derive and Replay build processes write their own runs."""
    lake = tmp_path / "lake"
    assert main(["ingest", "--lake", str(lake), str(_wpilog(tmp_path / Q7))]) == 0
    events = _events(lake)
    (ingest,) = _runs(events, "ingest")
    (derive,) = _runs(events, "derive")
    (report,) = _runs(events, "report")
    assert _of(events, derive)[0]["parent"] == ingest
    assert _of(events, report)[0]["parent"] == ingest
    (end,) = _of(events, report, "run-end")
    assert end["matches"] == ["2026gacmp_qm7"]
    assert events[-1]["run"] == ingest and events[-1]["kind"] == "run-end"
    assert json.dumps(events)  # all plain JSON
