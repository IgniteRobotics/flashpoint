"""The activity journal for real logs (spec: import-activity, "Manual ingest of Q7",
"Quarantined file")."""

from collections.abc import Callable
from pathlib import Path

import pytest

from flashpoint import activity
from flashpoint.cli import main

pytestmark = pytest.mark.corpus
FIELDS = {"v", "at", "step", "run", "parent", "trigger", "kind"}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(activity.PARENT_ENV, raising=False)
    monkeypatch.delenv(activity.TRIGGER_ENV, raising=False)


def _copy(files: list[Path], folder: Path) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    for f in files:
        (folder / f.name).write_bytes(f.read_bytes())
    return folder


def test_manual_ingest_of_q7(tmp_path: Path, corpus_group: Callable[[str], list[Path]]) -> None:
    q7 = corpus_group("2026-gacmp-q7")
    lake = tmp_path / "lake"
    assert main(["ingest", "--lake", str(lake), str(_copy(q7, tmp_path / "in"))]) == 0
    events = activity.read_journal(lake / "meta")
    assert all(set(e) >= FIELDS for e in events)
    ingest = [e for e in events if e["step"] == "ingest"]
    assert [e["kind"] for e in ingest if e["kind"] != "alive"] == (
        ["run-start"] + ["file"] * len(q7) + ["run-end"]
    )
    assert {e["name"] for e in ingest if e["kind"] == "file"} == {f.name for f in q7}
    assert all(e["result"] == "success" for e in ingest if e["kind"] == "file")
    assert ingest[-1]["outcome"] == "ok"
    derive = [e for e in events if e["step"] == "derive"]
    report = [e for e in events if e["step"] == "report"]
    assert derive and derive[-1]["kind"] == "run-end" and derive[-1]["outcome"] == "ok"
    assert report[-1]["kind"] == "run-end" and "2026gacmp_qm7" in report[-1]["matches"]
    assert {e["parent"] for e in derive + report} == {ingest[0]["run"]}


def test_quarantined_file(tmp_path: Path, corpus_group: Callable[[str], list[Path]]) -> None:
    files = corpus_group("2026-gadal-q11-empty") + corpus_group("2026-gacmp-q7")
    lake = tmp_path / "lake"
    assert main(["ingest", "--lake", str(lake), str(_copy(files, tmp_path / "in"))]) == 1
    events = [e for e in activity.read_journal(lake / "meta") if e["step"] == "ingest"]
    (empty,) = [e for e in events if e["kind"] == "file" and "GADAL_Q11" in e["name"]]
    assert (empty["result"], empty["reason"]) == ("quarantined", "empty-file")
    assert events[-1]["kind"] == "run-end" and events[-1]["outcome"] == "problems"
