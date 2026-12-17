"""`GET /api/activity` (spec: import-activity, "Served activity state")."""

import json
import time
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity, config
from flashpoint.lake.paths import LakePaths
from flashpoint.report.build import ReportBuilder
from flashpoint.report.export import export_static
from tests.report.lake import MatchLake, quiet_rows


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv(activity.PARENT_ENV, raising=False)
    monkeypatch.delenv(activity.TRIGGER_ENV, raising=False)
    monkeypatch.setenv("FLASHPOINT_CACHE", str(tmp_path / "cache"))


def test_empty_lake(serve: Any, tmp_path: Path) -> None:
    app = serve(LakePaths(tmp_path / "lake"))
    reply = app.get("/api/activity")
    assert reply.status == 200 and reply.headers["Cache-Control"] == "no-store"
    body = json.loads(reply.body)
    assert body["current"] == [] and body["recent"] == [] and body["watch"] is None
    assert isinstance(body["warnings"], list)


def test_an_import_in_progress_and_finished(serve: Any, tmp_path: Path) -> None:
    lake = LakePaths(tmp_path / "lake")
    app = serve(lake)
    run = activity.Run(lake.meta, "ingest", environ={}, alive=False)
    run.start(files=3, skipped=0)
    for name in ("a.wpilog", "b.hoot"):
        run.event("file", name=name, sha256="a" * 64, type="hoot", result="success",
                  reason=None, warnings=[], match="2026gacmp_qm7")  # fmt: skip
    (current,) = app.json("/api/activity")[1]["current"]
    assert (current["id"], current["phase"], current["done"], current["planned"]) == (
        run.id, "importing", 2, 3
    )  # fmt: skip
    report = activity.Run(lake.meta, "report", environ=run.child_env({}), alive=False)
    report.start()
    report.end("ok", matches=["2026gacmp_qm7"])
    run.end("ok", counts={})
    body = app.json("/api/activity")[1]
    assert body["current"] == []
    (recent,) = body["recent"]
    assert recent["id"] == run.id and recent["outcome"] == "ok"
    assert recent["matches"] == ["2026gacmp_qm7"]


def test_static_export_holds_no_activity(tmp_path: Path) -> None:
    lake = MatchLake(tmp_path / "lake")
    lake.add_match("2026gacmp_qm7", "q7", quiet_rows())
    builder = ReportBuilder(lake.write_meta(), config.config_root())
    try:
        builder.build()
    finally:
        builder.close()
    run = activity.Run(lake.lake.meta, "ingest", environ={}, alive=False)
    run.start(files=1, skipped=0)
    run.end("ok", counts={})
    out = tmp_path / "export"
    export_static(lake.lake, out)
    files = [p for p in out.rglob("*") if p.is_file()]
    assert files and not [p for p in files if p.name.startswith("activity")]
    for p in files:
        if p.suffix in (".js", ".json", ".html"):
            assert run.id not in p.read_text(encoding="utf-8", errors="replace")


@pytest.mark.perf
def test_five_megabyte_journal_answers_in_time(serve: Any, tmp_path: Path) -> None:
    lake = LakePaths(tmp_path / "lake")
    lake.meta.mkdir(parents=True)
    lines = []
    i = 0
    size = 0
    while size < 5 * 1024 * 1024 - 2000:
        base = {"v": 1, "at": "2026-12-05T18:00:00.000Z", "step": "ingest",
                "run": f"20261205T180000-{i:06x}", "parent": None, "trigger": "manual"}  # fmt: skip
        for line in (
            {**base, "kind": "run-start", "files": 1, "skipped": 0},
            {**base, "kind": "file", "name": "f.hoot", "sha256": "a" * 64, "type": "hoot",
             "result": "success", "reason": None, "warnings": [], "match": None},
            {**base, "kind": "run-end", "outcome": "ok", "counts": {}},
        ):  # fmt: skip
            text = json.dumps(line) + "\n"
            lines.append(text)
            size += len(text)
        i += 1
    (lake.meta / "activity.jsonl").write_text("".join(lines))
    app = serve(lake)
    started = time.perf_counter()
    status, body = app.json("/api/activity")
    assert status == 200 and len(body["recent"]) == 10
    assert time.perf_counter() - started < 0.5
