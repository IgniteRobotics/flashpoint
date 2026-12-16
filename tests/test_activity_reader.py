"""Reading the journal into imports: grouping, phases, recent imports, interrupted runs.

Spec: import-activity ("Served activity state", "Interrupted runs", "Journal size limit").
Design: live-import-updates D-c, D-e.
"""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity

T0 = datetime(2026, 12, 5, 18, 0, tzinfo=UTC)


class Wall:
    def __init__(self) -> None:
        self.t = T0

    def __call__(self) -> datetime:
        return self.t

    def tick(self, seconds: float = 1.0) -> None:
        self.t += timedelta(seconds=seconds)


@pytest.fixture
def wall() -> Wall:
    return Wall()


@pytest.fixture
def meta(tmp_path: Path) -> Path:
    return tmp_path / "lake" / "meta"


def _run(meta: Path, step: str, wall: Wall, parent: activity.Run | None = None,
         trigger: str = "manual") -> activity.Run:  # fmt: skip
    environ = parent.child_env({}) if parent else {activity.TRIGGER_ENV: trigger}
    return activity.Run(meta, step, environ=environ, now=wall, alive=False)


def _reader(meta: Path, wall: Wall) -> activity.ActivityReader:
    return activity.ActivityReader(meta, now=wall)


def _clean_ingest(meta: Path, wall: Wall, name: str = "Q7.wpilog") -> str:
    run = _run(meta, "ingest", wall)
    run.start(files=1, skipped=0)
    wall.tick()
    run.event("file", name=name, sha256="a" * 64, type="wpilog", result="success", reason=None,
              warnings=[], match=None)  # fmt: skip
    run.end("ok", counts={"ingested": 1, "skipped": 0, "failed": 0, "quarantined": 0,
                          "quarantined_earlier": 0})  # fmt: skip
    wall.tick()
    return run.id


def test_empty_lake(meta: Path, wall: Wall) -> None:
    assert _reader(meta, wall).state() == {"current": [], "recent": []}


def test_one_watch_import_is_one_entry(meta: Path, wall: Wall) -> None:
    root = _run(meta, "acquire", wall, trigger="acquire")
    root.start()
    root.event("pull-start", source="volume", label="ROBOTLOGS", files=2)
    for name in ("Q7.wpilog", "Q7.hoot"):
        root.event("pull-file", label="ROBOTLOGS", name=name, result="verified", reason=None)
    root.event("pull-end", label="ROBOTLOGS", counts={"verified": 2})
    root.event("eject-ok", label="ROBOTLOGS")
    ingest = _run(meta, "ingest", wall, parent=root)
    ingest.start(files=2, skipped=0)
    ingest.event("file", name="Q7.wpilog", sha256="a" * 64, type="wpilog", result="success",
                 reason=None, warnings=[], match="2026gacmp_qm7")  # fmt: skip
    ingest.event("file", name="Q7.hoot", sha256="b" * 64, type="hoot", result="quarantined",
                 reason="empty-file", warnings=[], match="2026gacmp_qm7")  # fmt: skip
    ingest.end("problems", counts={"ingested": 1, "skipped": 0, "failed": 0, "quarantined": 1,
                                   "quarantined_earlier": 0})  # fmt: skip
    derive = _run(meta, "derive", wall, parent=root)
    derive.start()
    derive.end("ok", sessions=1)
    report = _run(meta, "report", wall, parent=root)
    report.start()
    report.end("ok", matches=["2026gacmp_qm7"])
    wall.tick(5)
    root.end("problems")
    state = _reader(meta, wall).state()
    assert state["current"] == []
    (item,) = state["recent"]
    assert item["id"] == root.id
    assert (item["step"], item["trigger"], item["outcome"]) == ("acquire", "acquire", "problems")
    assert item["started"] == "2026-12-05T18:00:00.000Z"
    assert item["ended"] == "2026-12-05T18:00:05.000Z"
    assert item["source"] == "ROBOTLOGS"
    assert item["files"] == {"ingested": 1, "failed": 0, "quarantined": 1, "skipped": 0}
    assert item["problems"] == [
        {"name": "Q7.hoot", "result": "quarantined", "reason": "empty-file"}
    ]
    assert item["derived"] is True and item["matches"] == ["2026gacmp_qm7"]
    assert item["errors"] == []


def test_phases_and_progress(meta: Path, wall: Wall) -> None:
    reader = _reader(meta, wall)
    root = _run(meta, "acquire", wall, trigger="acquire")
    root.start()

    def current() -> dict[str, Any]:
        (item,) = reader.state()["current"]
        assert item["id"] == root.id and item["trigger"] == "acquire"
        return item

    root.event("pull-start", source="robot", label="10.68.29.2", files=3)
    assert (current()["phase"], current()["source"]) == ("pulling", "10.68.29.2")
    assert (current()["done"], current()["planned"]) == (0, 3)
    root.event("pull-file", label="10.68.29.2", name="a", result="verified", reason=None)
    assert current()["done"] == 1
    root.event("pull-end", label="10.68.29.2", counts={"verified": 3})
    root.event("pull-start", source="volume", label="NO NAME", files=69)
    assert (current()["phase"], current()["source"], current()["planned"]) == (
        "copying", "NO NAME", 69
    )  # fmt: skip
    root.event("pull-end", label="NO NAME", counts={"verified": 69})
    ingest = _run(meta, "ingest", wall, parent=root)
    ingest.start(files=7, skipped=2)
    assert (current()["phase"], current()["done"], current()["planned"]) == ("importing", 0, 7)
    ingest.event("file", name="a", sha256="a" * 64, type="hoot", result="success", reason=None,
                 warnings=[], match=None)  # fmt: skip
    ingest.event("file", name="b", sha256="b" * 64, type="hoot", result="failed",
                 reason="owlet-timeout", warnings=[], match=None)  # fmt: skip
    assert current()["done"] == 2
    ingest.end("problems", counts={})
    derive = _run(meta, "derive", wall, parent=root)
    derive.start()
    assert current()["phase"] == "deriving"
    derive.end("ok", sessions=1)
    report = _run(meta, "report", wall, parent=root)
    report.start()
    assert current()["phase"] == "building"
    report.end("ok", matches=[])
    root.end("problems")
    state = reader.state()
    assert state["current"] == [] and [i["id"] for i in state["recent"]] == [root.id]
    assert state["recent"][0]["problems"] == [
        {"name": "b", "result": "failed", "reason": "owlet-timeout"}
    ]


def test_manual_ingest_phase(meta: Path, wall: Wall) -> None:
    run = _run(meta, "ingest", wall)
    run.start(files=3, skipped=0)
    (item,) = _reader(meta, wall).state()["current"]
    assert (item["step"], item["trigger"], item["phase"], item["source"]) == (
        "ingest", "manual", "importing", None
    )  # fmt: skip
    assert item["started"] == "2026-12-05T18:00:00.000Z"


def test_setup_rebuild_is_a_deriving_import(meta: Path, wall: Wall) -> None:
    run = _run(meta, "derive", wall, trigger="setup")
    run.start()
    (item,) = _reader(meta, wall).state()["current"]
    assert (item["step"], item["trigger"], item["phase"]) == ("derive", "setup", "deriving")


def test_recent_is_the_last_ten_newest_first(meta: Path, wall: Wall) -> None:
    ids = [_clean_ingest(meta, wall, f"Q{i}.wpilog") for i in range(12)]
    recent = _reader(meta, wall).state()["recent"]
    assert [i["id"] for i in recent] == ids[::-1][:10]
    assert _reader(meta, wall).recent(limit=50)[-1]["id"] == ids[0]


def test_failed_child_makes_the_import_a_problem(meta: Path, wall: Wall) -> None:
    root = _run(meta, "ingest", wall)
    root.start(files=1, skipped=0)
    report = _run(meta, "report", wall, parent=root)
    report.start()
    report.end("failed", error="Replay build failed (exit 1)")
    root.end("ok", counts={})
    (item,) = _reader(meta, wall).state()["recent"]
    assert item["outcome"] == "problems"
    assert item["errors"] == [{"step": "report", "error": "Replay build failed (exit 1)"}]
    assert item["derived"] is False


def test_failed_derive_is_an_error(meta: Path, wall: Wall) -> None:
    root = _run(meta, "ingest", wall)
    root.start(files=1, skipped=0)
    derive = _run(meta, "derive", wall, parent=root)
    derive.start()
    derive.end("failed", error="robot configuration error: x")
    root.end("failed", counts={})
    (item,) = _reader(meta, wall).state()["recent"]
    assert item["outcome"] == "failed" and item["derived"] is False
    assert item["errors"] == [{"step": "derive", "error": "robot configuration error: x"}]


def test_stopped(meta: Path, wall: Wall) -> None:
    root = _run(meta, "acquire", wall, trigger="acquire")
    root.start()
    child = _run(meta, "ingest", wall, parent=root)
    child.start(files=1, skipped=0)
    child.end("stopped", counts={})
    root.end("stopped")
    (item,) = _reader(meta, wall).state()["recent"]
    assert item["outcome"] == "stopped"


def test_killed_run_is_interrupted_after_sixty_seconds(meta: Path, wall: Wall) -> None:
    run = _run(meta, "ingest", wall)
    run.start(files=3, skipped=0)
    reader = _reader(meta, wall)
    wall.tick(59)
    assert [i["id"] for i in reader.state()["current"]] == [run.id]
    wall.tick(2)
    state = reader.state()
    assert state["current"] == []
    (item,) = state["recent"]
    assert (item["id"], item["outcome"], item["ended"]) == (run.id, "interrupted", None)


def test_alive_keeps_a_long_conversion_running(meta: Path, wall: Wall) -> None:
    run = _run(meta, "ingest", wall)
    run.start(files=1, skipped=0)
    reader = _reader(meta, wall)
    for _ in range(6):  # 90 s of one conversion, `alive` every 15 s
        wall.tick(15)
        run.event("alive")
        assert [i["id"] for i in reader.state()["current"]] == [run.id]
    assert reader.state()["recent"] == []


def test_child_life_keeps_the_root_running(meta: Path, wall: Wall) -> None:
    root = _run(meta, "acquire", wall, trigger="acquire")
    root.start()
    child = _run(meta, "ingest", wall, parent=root)
    child.start(files=1, skipped=0)
    for _ in range(6):
        wall.tick(15)
        child.event("alive")
    assert [i["id"] for i in _reader(meta, wall).state()["current"]] == [root.id]


def test_incremental_reads(meta: Path, wall: Wall) -> None:
    reader = _reader(meta, wall)
    assert reader.state()["recent"] == []
    first = _clean_ingest(meta, wall)
    assert [i["id"] for i in reader.state()["recent"]] == [first]
    second = _clean_ingest(meta, wall)
    assert [i["id"] for i in reader.state()["recent"]] == [second, first]


def test_rotation_keeps_imports_from_both_files(
    meta: Path, wall: Wall, monkeypatch: pytest.MonkeyPatch
) -> None:
    reader = _reader(meta, wall)
    first = _clean_ingest(meta, wall)
    assert [i["id"] for i in reader.state()["recent"]] == [first]
    monkeypatch.setattr(activity, "ROTATE_BYTES", 10)  # the next line rotates
    second = _clean_ingest(meta, wall)
    assert (meta / "activity.1.jsonl").is_file()
    assert [i["id"] for i in reader.state()["recent"]] == [second, first]
    assert [i["id"] for i in _reader(meta, wall).state()["recent"]] == [second, first]


def test_torn_and_foreign_lines(meta: Path, wall: Wall) -> None:
    first = _clean_ingest(meta, wall)
    with (meta / "activity.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps({"v": 99, "kind": "from-the-future"}) + "\n")
        f.write('{"broken": ')
    reader = _reader(meta, wall)
    assert [i["id"] for i in reader.state()["recent"]] == [first]
    second = _clean_ingest(meta, wall)
    assert [i["id"] for i in reader.state()["recent"]] == [second, first]


def test_import_ids_are_stable(meta: Path, wall: Wall) -> None:
    first = _clean_ingest(meta, wall)
    a = _reader(meta, wall).state()["recent"][0]
    b = _reader(meta, wall).state()["recent"][0]
    assert a == b and a["id"] == first


@pytest.mark.perf
def test_cold_read_of_five_megabytes(meta: Path, wall: Wall) -> None:
    import time

    meta.mkdir(parents=True)
    lines = []
    for i in range(4000):
        run = f"20261205T180000-{i:06x}"
        base = {"v": 1, "at": "2026-12-05T18:00:00.000Z", "step": "ingest", "run": run,
                "parent": None, "trigger": "manual"}  # fmt: skip
        lines.append({**base, "kind": "run-start", "files": 4, "skipped": 0})
        lines.extend(
            {**base, "kind": "file", "name": f"f{j}.hoot", "sha256": "a" * 64, "type": "hoot",
             "result": "success", "reason": None, "warnings": [], "match": "2026gacmp_qm7"}
            for j in range(4)
        )  # fmt: skip
        lines.append({**base, "kind": "run-end", "outcome": "ok", "counts": {}})
    text = "".join(json.dumps(line) + "\n" for line in lines)
    (meta / "activity.jsonl").write_text(text[: 5 * 1024 * 1024 - 1000].rsplit("\n", 1)[0] + "\n")
    started = time.perf_counter()
    state = _reader(meta, wall).state()
    assert time.perf_counter() - started < 0.2
    assert len(state["recent"]) == 10
