"""`/api/imports/activity`, `/api/imports/audit` and `/api/imports/match/<key>`.

Spec: import-status ("Activity list", "Audit table", "Files and sessions outside the audit",
"Import details in Replay"). Design: import-status-view D-f, D-g.
"""

import json
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity
from flashpoint.acquire.pulls import PullKey, PullStatus
from flashpoint.lake.paths import LakePaths
from tests.views.audit_lake import AuditLake, sha

OLD = "2026-01-01T00:00:00.000Z"


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv(activity.PARENT_ENV, raising=False)
    monkeypatch.delenv(activity.TRIGGER_ENV, raising=False)
    monkeypatch.delenv("FLASHPOINT_TBA_KEY", raising=False)
    monkeypatch.setenv("FLASHPOINT_CACHE", str(tmp_path / "cache"))


def _ingest(meta: Path, results: dict[str, str], trigger_env: dict[str, str] | None = None,
            outcome: str = "ok") -> activity.Run:  # fmt: skip
    run = activity.Run(meta, "ingest", environ=trigger_env or {}, alive=False)
    run.start(files=len(results), skipped=0)
    for name, result in results.items():
        reason = None if result == "success" else "empty-file"
        run.event("file", name=name, sha256=sha(name), type="hoot", result=result,
                  reason=reason, warnings=[], match="2026gacmp_qm7")  # fmt: skip
    run.end(outcome, counts={})
    return run


def _raw(meta: Path, **event: Any) -> None:
    line = {"v": 1, "at": OLD, "parent": None, "trigger": "manual", **event}
    with activity.journal_path(meta).open("a", encoding="utf-8") as f:
        f.write(json.dumps(line) + "\n")


def _activity(app: Any, query: str = "") -> dict[str, Any]:
    status, body = app.json(f"/api/imports/activity{query}")
    assert status == 200, body
    result: dict[str, Any] = body
    return result


# --- activity ------------------------------------------------------------------------------


def test_activity_on_an_empty_lake(serve: Any, tmp_path: Path) -> None:
    body = _activity(serve(LakePaths(tmp_path / "lake")))
    assert body["imports"] == [] and body["total"] == 0


def test_activity_pages_newest_first(serve: Any, tmp_path: Path) -> None:
    lake = LakePaths(tmp_path / "lake")
    lake.meta.mkdir(parents=True)
    ids = [_ingest(lake.meta, {f"f{i}.hoot": "success"}).id for i in range(60)]
    app = serve(lake)
    first = _activity(app)
    assert first["total"] == 60 and len(first["imports"]) == 50
    assert first["imports"][0]["id"] == ids[-1]
    rest = _activity(app, "?offset=50")
    assert [i["id"] for i in rest["imports"]] == list(reversed(ids[:10]))
    assert len(_activity(app, "?limit=5")["imports"]) == 5


def test_activity_steps_and_files(serve: Any, tmp_path: Path) -> None:
    lake = LakePaths(tmp_path / "lake")
    lake.meta.mkdir(parents=True)
    root = activity.Run(lake.meta, "ingest", environ={}, alive=False)
    root.start(files=2, skipped=0)
    root.event("file", name="GADAL_Q11_x.hoot", sha256="b" * 64, type="hoot",
               result="quarantined", reason="empty-file", warnings=[], match=None)  # fmt: skip
    root.event("file", name="FRC_q7.wpilog", sha256="a" * 64, type="wpilog",
               result="success", reason=None, warnings=[], match="2026gacmp_qm7")  # fmt: skip
    derive = activity.Run(lake.meta, "derive", environ=root.child_env({}), alive=False)
    derive.start()
    derive.end("ok", sessions=1)
    root.end("problems", counts={})
    (entry,) = _activity(serve(lake))["imports"]
    assert entry["outcome"] == "problems" and entry["trigger"] == "manual"
    assert [s["step"] for s in entry["steps"]] == ["ingest", "derive"]
    assert all(s["outcome"] and s["duration_s"] is not None for s in entry["steps"])
    assert entry["duration_s"] is not None
    by_name = {f["name"]: f for f in entry["file_results"]}
    assert by_name["GADAL_Q11_x.hoot"]["result"] == "quarantined"
    assert by_name["GADAL_Q11_x.hoot"]["reason"] == "empty-file"
    assert by_name["FRC_q7.wpilog"]["match"] == "2026gacmp_qm7"
    assert (entry["files"]["ingested"], entry["files"]["quarantined"]) == (1, 1)


def test_failed_pull_listed_retried_pull_not(serve: Any, tmp_path: Path) -> None:
    lake = LakePaths(tmp_path / "lake")
    lake.meta.mkdir(parents=True)
    cycle = activity.Run(lake.meta, "acquire", environ={}, alive=False, trigger="acquire")
    cycle.start()
    cycle.event("pull-start", source="robot", label="10.68.29.2", files=3)
    cycle.event(
        "pull-file", label="10.68.29.2", name="FRC_a.wpilog", result="verified", reason=None
    )
    cycle.event("pull-file", label="10.68.29.2", name="FRC_TBD_1.wpilog", result="retry",
                reason="vanished")  # fmt: skip
    cycle.event("pull-file", label="10.68.29.2", name="FRC_b.wpilog", result="failed",
                reason="size-mismatch")  # fmt: skip
    cycle.event("pull-end", label="10.68.29.2", counts={})
    cycle.end("problems")
    (entry,) = _activity(serve(lake))["imports"]
    assert entry["source"] == "10.68.29.2"
    names = {f["name"]: f for f in entry["file_results"]}
    assert "FRC_TBD_1.wpilog" not in names
    assert names["FRC_b.wpilog"]["result"] == "failed" and names["FRC_b.wpilog"]["pull"] is True
    assert names["FRC_b.wpilog"]["reason"] == "size-mismatch"


def test_problems_only(serve: Any, tmp_path: Path) -> None:
    lake = LakePaths(tmp_path / "lake")
    lake.meta.mkdir(parents=True)
    for i in range(3):
        _ingest(lake.meta, {f"ok{i}.hoot": "success"})
    bad = _ingest(lake.meta, {"bad.hoot": "quarantined"}, outcome="problems").id
    stopped = _ingest(lake.meta, {"s.hoot": "success"}, outcome="stopped").id
    _raw(lake.meta, step="ingest", run="interrupted-1", kind="run-start", files=1, skipped=0)
    app = serve(lake)
    assert _activity(app)["total"] == 6
    shown = _activity(app, "?problems=1")
    assert {i["id"] for i in shown["imports"]} == {bad, stopped, "interrupted-1"}
    assert shown["total"] == 3
    assert {i["outcome"] for i in shown["imports"]} == {"problems", "stopped", "interrupted"}


@pytest.mark.parametrize(
    "query",
    ["?bogus=1", "?limit=x", "?offset=-1", "?limit=0", "?problems=maybe", "?limit=1&limit=2"],
)
def test_activity_refuses_bad_parameters(serve: Any, tmp_path: Path, query: str) -> None:
    status, body = serve(LakePaths(tmp_path / "lake")).json(f"/api/imports/activity{query}")
    assert status == 400 and body["error"]


# --- audit ---------------------------------------------------------------------------------


def test_audit_endpoint(serve: Any, tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gadal_qm30", start="2026-03-01T12:00:00+00:00")
    build.match("2026gacmp_qm7", start="2026-04-09T12:00:00+00:00", inventory="absent")
    build.match("", start="2026-02-20T18:30:00+00:00")
    build.quarantined("bench-test.hoot")
    app = serve(build.done())
    status, body = app.json("/api/imports/audit")
    assert status == 200
    assert [e["event"] for e in body["events"]] == ["2026gacmp", "2026gadal"]
    q7 = body["events"][0]["rows"][0]
    assert q7["label"] == "Q7" and q7["lights"]["Identity"] == "info"
    assert body["events"][0]["counts"]["info"] == 1
    assert body["events"][0]["schedule"]["checked"] is False
    assert [e["name"] for e in body["not_in_match"]] == ["bench-test.hoot"]
    assert len(body["not_a_match"]) == 1
    status, only = app.json("/api/imports/audit?event=2026gadal&season=2026&robot=2026-comp")
    assert status == 200 and [e["event"] for e in only["events"]] == ["2026gadal"]
    status, none = app.json("/api/imports/audit?season=2025")
    assert status == 200 and none["events"] == []


@pytest.mark.parametrize("query", ["?metric=peak_temp", "?season=abc", "?event=1&event=2"])
def test_audit_refuses_bad_parameters(serve: Any, tmp_path: Path, query: str) -> None:
    status, body = serve(LakePaths(tmp_path / "lake")).json(f"/api/imports/audit{query}")
    assert status == 400 and body["error"]


def test_unknown_imports_endpoint(serve: Any, tmp_path: Path) -> None:
    status, _ = serve(LakePaths(tmp_path / "lake")).json("/api/imports/nope")
    assert status == 404


# --- one match: files and arrival (design D-f) ---------------------------------------------


def test_match_files_and_arrival(serve: Any, tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm7", start="2026-03-08T12:30:00+00:00", inventory="absent")
    wpilog = "FRC_20260308_123000_GACMP_Q7.wpilog"
    rio = "GACMP_Q7_rio_2026-03-08_12-30-00.hoot"
    canivore = "GACMP_Q7_6E9415C3394C485320202050101C18FF_2026-03-08_12-30-00.hoot"
    robot = PullKey("robot", "10.68.29.2", f"/home/lvuser/logs/{wpilog}", 1000, 1)
    build.pull_ledger.record_success(robot, sha(wpilog), PullStatus.VERIFIED, False)
    stick = PullKey("volume", "VOL-UUID-1", f"logs/{rio}", 1000, 1)
    build.pull_ledger.record_success(stick, sha(rio), PullStatus.VERIFIED, False)
    lake = build.done()
    cycle = activity.Run(lake.meta, "acquire", environ={}, alive=False, trigger="acquire")
    cycle.start()
    cycle.event("pull-start", source="volume", label="NO NAME", files=1)
    child = activity.Run(lake.meta, "ingest", environ=cycle.child_env({}), alive=False)
    child.start(files=1, skipped=0)
    child.event("file", name=rio, sha256=sha(rio), type="hoot", result="success",
                reason=None, warnings=[], match="2026gacmp_qm7")  # fmt: skip
    child.end("ok", counts={})
    cycle.end("ok")
    app = serve(lake)
    status, body = app.json("/api/imports/match/2026gacmp_qm7")
    assert status == 200
    assert body["match_key"] == "2026gacmp_qm7" and body["level"] == "info"
    assert [c["id"] for c in body["checks"]] == ["no-inventory"]
    files = {f["name"]: f for f in body["files"]}
    assert set(files) == {wpilog, rio, canivore}
    assert files[wpilog]["arrival"] == {"how": "robot pull", "source": "10.68.29.2"}
    assert files[rio]["arrival"] == {"how": "USB stick", "source": "NO NAME"}
    assert files[canivore]["arrival"] is None  # "arrival not recorded"
    assert files[rio]["bus"] == "rio" and files[wpilog]["kind"] == "wpilog"
    assert files[wpilog]["size"] == 1000 and files[wpilog]["first_seen"]
    assert files[wpilog]["result"] == "success"
    assert body["imports_link"] == "#view=imports&event=2026gacmp&match=2026gacmp_qm7"


def test_manual_import_and_volume_without_label(serve: Any, tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm7", start="2026-03-08T12:30:00+00:00")
    wpilog = "FRC_20260308_123000_GACMP_Q7.wpilog"
    rio = "GACMP_Q7_rio_2026-03-08_12-30-00.hoot"
    stick = PullKey("volume", "VOL-UUID-2", f"logs/{rio}", 1000, 1)
    build.pull_ledger.record_success(stick, sha(rio), PullStatus.VERIFIED, False)
    lake = build.done()
    _ingest(lake.meta, {wpilog: "success"})  # a manual `flashpoint ingest`
    files = {f["name"]: f for f in serve(lake).json("/api/imports/match/2026gacmp_qm7")[1]["files"]}
    assert files[wpilog]["arrival"] == {"how": "manual import", "source": None}
    assert files[rio]["arrival"] == {"how": "USB stick", "source": "VOL-UUID-2"}


def test_match_includes_its_bad_files(serve: Any, tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gadal_qm11")
    build.quarantined("GADAL_Q11_6E9415C3394C485320202050101C18FF_2026-03-06_17-52-51.hoot")
    body = serve(build.done()).json("/api/imports/match/2026gadal_qm11")[1]
    results = {f["name"]: f["result"] for f in body["files"]}
    assert results["GADAL_Q11_6E9415C3394C485320202050101C18FF_2026-03-06_17-52-51.hoot"] == (
        "quarantined"
    )
    assert body["level"] == "problem"


def test_unknown_match(serve: Any, tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm7")
    status, body = serve(build.done()).json("/api/imports/match/2026gacmp_qm99")
    assert status == 404 and "2026gacmp_qm99" in body["error"]
