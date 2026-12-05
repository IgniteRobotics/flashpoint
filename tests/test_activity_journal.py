"""The activity journal: line format, linked runs, `alive`, rotation and failure handling.

Spec: import-activity ("Activity journal", "Linked steps", "Interrupted runs", "Journal writes
never fail an import", "Journal size limit"). Design: live-import-updates D-a, D-b, D-c.
"""

import json
import os
import re
import subprocess
import sys
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity

AT = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")
RUN_ID = re.compile(r"^\d{8}T\d{6}-[0-9a-f]{6}$")
FIELDS = {"v", "at", "step", "run", "parent", "trigger", "kind"}


class Clock:
    """A monotonic clock the test moves by hand."""

    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


def _lines(meta: Path) -> list[dict[str, Any]]:
    path = meta / "activity.jsonl"
    if not path.is_file():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _run(meta: Path, step: str = "ingest", **kwargs: Any) -> activity.Run:
    kwargs.setdefault("environ", {})
    kwargs.setdefault("alive", False)
    return activity.Run(meta, step, **kwargs)


def test_constants() -> None:
    assert activity.JOURNAL == "activity.jsonl"
    assert activity.ROTATE_BYTES == 5 * 1024 * 1024
    assert activity.KEEP_PARTS == 3
    assert activity.ALIVE_S == 15.0
    assert activity.INTERRUPTED_S == 60.0
    assert activity.LOCK_TIMEOUT_S == 2.0
    assert activity.PARENT_ENV == "FLASHPOINT_ACTIVITY_PARENT"
    assert activity.TRIGGER_ENV == "FLASHPOINT_ACTIVITY_TRIGGER"


def test_line_format(tmp_path: Path) -> None:
    meta = tmp_path / "lake" / "meta"
    run = _run(meta)
    run.start(files=2, skipped=1)
    run.event("file", name="a.wpilog", sha256="a" * 64, type="wpilog", result="success",
              reason=None, warnings=[], match="2026gacmp_qm7")  # fmt: skip
    run.end("ok", counts={"ingested": 1})
    lines = _lines(meta)
    assert [line["kind"] for line in lines] == ["run-start", "file", "run-end"]
    for line in lines:
        assert set(line) >= FIELDS, line
        assert line["v"] == 1
        assert AT.match(line["at"]), line["at"]
        assert (line["step"], line["run"], line["parent"], line["trigger"]) == (
            "ingest",
            run.id,
            None,
            "manual",
        )
    assert (lines[0]["files"], lines[0]["skipped"]) == (2, 1)
    assert lines[1]["result"] == "success" and lines[1]["match"] == "2026gacmp_qm7"
    assert lines[2]["outcome"] == "ok" and lines[2]["counts"] == {"ingested": 1}
    assert (meta / "activity.jsonl").read_bytes().endswith(b"\n")


def test_at_is_utc_with_milliseconds(tmp_path: Path) -> None:
    meta = tmp_path / "meta"
    when = datetime(2026, 12, 5, 18, 0, 1, 234567, tzinfo=UTC)
    _run(meta, now=lambda: when).start()
    assert _lines(meta)[0]["at"] == "2026-12-05T18:00:01.234Z"


def test_end_is_written_once(tmp_path: Path) -> None:
    meta = tmp_path / "meta"
    run = _run(meta)
    run.start()
    run.end("ok")
    run.end("failed")
    assert [line["kind"] for line in _lines(meta)] == ["run-start", "run-end"]


def test_run_ids(tmp_path: Path) -> None:
    ids = {_run(tmp_path / "meta").id for _ in range(500)}
    assert len(ids) == 500 and all(RUN_ID.match(i) for i in ids)


def test_run_ids_from_two_processes_in_the_same_second(tmp_path: Path) -> None:
    code = (
        "import sys; from pathlib import Path; from flashpoint import activity;"
        "print(activity.Run(Path(sys.argv[1]), 'ingest', environ={}, alive=False).id)"
    )
    procs = [
        subprocess.Popen(
            [sys.executable, "-c", code, str(tmp_path / "meta")], stdout=subprocess.PIPE, text=True
        )
        for _ in range(2)
    ]
    ids = [p.communicate(timeout=60)[0].strip() for p in procs]
    assert len(set(ids)) == 2 and all(RUN_ID.match(i) for i in ids)


def test_a_run_with_no_environment_is_a_manual_root(tmp_path: Path) -> None:
    run = _run(tmp_path / "meta", environ={})
    assert (run.parent, run.trigger) == (None, "manual")


def test_children_inherit_parent_and_trigger(tmp_path: Path) -> None:
    meta = tmp_path / "meta"
    root = _run(meta, "acquire", trigger="acquire")
    env = root.child_env({"PATH": "/bin"})
    assert env["PATH"] == "/bin"
    assert env[activity.PARENT_ENV] == root.id and env[activity.TRIGGER_ENV] == "acquire"
    child = _run(meta, "ingest", environ=env)
    assert (child.parent, child.trigger) == (root.id, "acquire")
    grandchild = _run(meta, "derive", environ=child.child_env({}))
    assert (grandchild.parent, grandchild.trigger) == (child.id, "acquire")


def test_trigger_without_parent_makes_a_root(tmp_path: Path) -> None:
    run = _run(tmp_path / "meta", "derive", environ={activity.TRIGGER_ENV: "setup"})
    assert (run.parent, run.trigger) == (None, "setup")


def test_child_env_defaults_to_this_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FLASHPOINT_TEST_MARK", "yes")
    env = _run(tmp_path / "meta").child_env()
    assert env["FLASHPOINT_TEST_MARK"] == "yes"


def test_trigger_env_is_set_only_inside_the_block(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(activity.TRIGGER_ENV, raising=False)
    monkeypatch.delenv(activity.PARENT_ENV, raising=False)
    with activity.trigger_env("setup"):
        assert os.environ[activity.TRIGGER_ENV] == "setup"
        assert activity.PARENT_ENV not in os.environ
    assert activity.TRIGGER_ENV not in os.environ


def test_alive_after_fifteen_quiet_seconds(tmp_path: Path) -> None:
    meta = tmp_path / "meta"
    clock = Clock()
    run = _run(meta, monotonic=clock)
    run.start()
    clock.t += 14.0
    run.beat()
    assert [line["kind"] for line in _lines(meta)] == ["run-start"]
    clock.t += 1.5
    run.beat()
    assert [line["kind"] for line in _lines(meta)] == ["run-start", "alive"]
    clock.t += 10.0
    run.event("file", name="a.hoot")
    clock.t += 10.0
    run.beat()  # 10 s after the file event: nothing yet
    assert [line["kind"] for line in _lines(meta)] == ["run-start", "alive", "file"]
    run.end("ok")
    clock.t += 30.0
    run.beat()  # an ended run is silent
    assert [line["kind"] for line in _lines(meta)][-1] == "run-end"


def test_alive_thread_is_a_daemon(tmp_path: Path) -> None:
    run = activity.Run(tmp_path / "meta", "ingest", environ={})
    run.start()
    try:
        mine = [t for t in threading.enumerate() if t.name.startswith("activity-")]
        assert mine and all(t.daemon for t in mine)
    finally:
        run.end("ok")


def test_rotation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    meta = tmp_path / "meta"
    monkeypatch.setattr(activity, "ROTATE_BYTES", 2000)
    run = _run(meta)
    run.start()
    for i in range(200):
        run.event("file", name=f"f{i:03}.wpilog", pad="x" * 40)
    parts = sorted(p.name for p in meta.glob("activity*.jsonl"))
    assert parts == ["activity.1.jsonl", "activity.2.jsonl", "activity.3.jsonl", "activity.jsonl"]
    for part in meta.glob("activity*.jsonl"):
        assert part.stat().st_size <= 2000 + 400
        for line in part.read_text().splitlines():
            json.loads(line)
    events = activity.read_journal(meta)
    names = [e["name"] for e in events if e["kind"] == "file"]
    assert names == sorted(names) and names[-1] == "f199.wpilog"
    assert activity.journal_parts(meta) == [
        meta / "activity.3.jsonl", meta / "activity.2.jsonl", meta / "activity.1.jsonl",
        meta / "activity.jsonl",
    ]  # fmt: skip


def test_parts_listed_oldest_first_and_only_when_present(tmp_path: Path) -> None:
    meta = tmp_path / "meta"
    assert activity.journal_parts(meta) == []
    meta.mkdir()
    (meta / "activity.jsonl").write_text("")
    (meta / "activity.2.jsonl").write_text("")
    assert activity.journal_parts(meta) == [meta / "activity.2.jsonl", meta / "activity.jsonl"]


def test_read_only_journal_warns_once(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    if sys.platform != "win32" and os.geteuid() == 0:
        pytest.skip("root ignores file permissions")
    meta = tmp_path / "meta"
    meta.mkdir()
    journal = meta / "activity.jsonl"
    journal.write_text("")
    journal.chmod(0o444)
    try:
        run = _run(meta)
        run.start()
        run.event("file", name="a")
        run.end("ok")
    finally:
        journal.chmod(0o644)
    err = capsys.readouterr().err
    warnings = [line for line in err.splitlines() if str(journal) in line]
    assert len(warnings) == 1, err
    assert journal.read_text() == ""


def test_held_lock_drops_the_line_with_one_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    meta = tmp_path / "meta"
    monkeypatch.setattr(activity, "LOCK_TIMEOUT_S", 0.2)
    run = _run(meta)
    with activity.journal_lock(meta):
        run.start()
        run.event("file", name="a")
    run.end("ok")
    err = capsys.readouterr().err
    assert len([line for line in err.splitlines() if "activity.jsonl" in line]) == 1, err
    assert [line["kind"] for line in _lines(meta)] == ["run-end"]


def test_torn_line_is_skipped_and_the_next_run_is_read(tmp_path: Path) -> None:
    meta = tmp_path / "meta"
    first = _run(meta)
    first.start()
    with (meta / "activity.jsonl").open("a", encoding="utf-8") as f:
        f.write('{"v": 1, "kind": "fi')  # a writer killed mid-line
    second = _run(meta)
    second.start()
    events = activity.read_journal(meta)
    assert [(e["run"], e["kind"]) for e in events] == [
        (first.id, "run-start"), (second.id, "run-start")
    ]  # fmt: skip


def test_malformed_lines_are_skipped(tmp_path: Path) -> None:
    meta = tmp_path / "meta"
    meta.mkdir()
    good = {"v": 1, "at": "2026-12-05T18:00:00.000Z", "step": "ingest", "run": "r",
            "parent": None, "trigger": "manual", "kind": "run-start"}  # fmt: skip
    (meta / "activity.jsonl").write_text(
        "not json\n" + json.dumps(good) + "\n[1, 2]\n\n" + '{"no": "kind"}\n', encoding="utf-8"
    )
    assert activity.read_journal(meta) == [good]


def test_no_journal_reads_empty(tmp_path: Path) -> None:
    assert activity.read_journal(tmp_path / "no-meta") == []
