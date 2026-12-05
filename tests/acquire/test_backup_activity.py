"""The activity journal is lake data: backup carries it, restore brings it back.

Spec: import-activity, "The journal belongs to the lake". Design: live-import-updates D-k.
"""

import json
import shutil
import sys
import threading
from pathlib import Path

import pytest

from flashpoint import activity
from flashpoint import config as flashpoint_config
from flashpoint.acquire.backup import restore, run_backup, snapshot_meta
from flashpoint.lake.ledger import Ledger, Stage
from flashpoint.lake.paths import LakePaths
from flashpoint.web.activity import ActivityService

FAKE = Path(__file__).with_name("fake_rclone.py")


@pytest.fixture
def fake_rclone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    if sys.platform == "win32":
        (bin_dir / "rclone.cmd").write_text(f'@"{sys.executable}" "{FAKE}" %*\r\n')
    else:
        script = bin_dir / "rclone"
        script.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{FAKE}" "$@"\n')
        script.chmod(0o755)
    monkeypatch.setenv("PATH", str(bin_dir))
    monkeypatch.setenv("FAKE_RCLONE_LOG", str(tmp_path / "rclone-calls.jsonl"))
    monkeypatch.setenv("FLASHPOINT_CACHE", str(tmp_path / "cache"))


def _seeded(root: Path) -> LakePaths:
    lake = LakePaths(root)
    lake.ensure()
    ledger = Ledger(lake.ledger)
    try:
        data = b"log 0"
        sha = "0" * 63 + "1"
        path = lake.raw / sha[:2] / f"{sha}.wpilog"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        ledger.register(sha, "wpilog", len(data), path)
        ledger.set_stage(sha, Stage.SUCCESS, flashpoint_config.PIPELINE_VERSION)
    finally:
        ledger.close()
    return lake


def _import(meta: Path, name: str = "FRC_20260409_215113_GACMP_Q7.wpilog") -> str:
    run = activity.Run(meta, "ingest", environ={}, alive=False)
    run.start(files=1, skipped=0)
    run.event("file", name=name, sha256="a" * 64, type="wpilog", result="success",
              reason=None, warnings=[], match="2026gacmp_qm7")  # fmt: skip
    run.end("ok", counts={"ingested": 1, "skipped": 0, "failed": 0, "quarantined": 0,
                          "quarantined_earlier": 0})  # fmt: skip
    return run.id


def test_backup_and_restore_keep_the_history(fake_rclone: None, tmp_path: Path) -> None:
    lake = _seeded(tmp_path / "lake")
    run_id = _import(lake.meta)
    (lake.meta / "activity.1.jsonl").write_text(
        (lake.meta / "activity.jsonl").read_text(encoding="utf-8"), encoding="utf-8"
    )
    remote = tmp_path / "remote"
    run_backup(lake, str(remote))
    restored = LakePaths(tmp_path / "restored")
    restore(restored, str(remote))
    for name in ("activity.jsonl", "activity.1.jsonl"):
        assert (restored.meta / name).read_bytes() == (lake.meta / name).read_bytes()
    state = ActivityService(restored, tmp_path / "no-config").snapshot()
    assert next(i["id"] for i in state["recent"]) == run_id


def test_restore_of_an_old_backup_starts_a_new_journal(fake_rclone: None, tmp_path: Path) -> None:
    lake = _seeded(tmp_path / "lake")
    remote = tmp_path / "remote"
    run_backup(lake, str(remote))  # no journal yet: an old backup
    restored = LakePaths(tmp_path / "restored")
    restore(restored, str(remote))
    assert not (restored.meta / "activity.jsonl").exists()
    _import(restored.meta)
    assert len(activity.read_journal(restored.meta)) == 3


def test_snapshot_during_an_import_holds_whole_lines(tmp_path: Path) -> None:
    lake = _seeded(tmp_path / "lake")
    stop = threading.Event()

    def write() -> None:
        run = activity.Run(lake.meta, "ingest", environ={}, alive=False)
        run.start(files=10_000)
        i = 0
        while not stop.is_set():
            run.event("file", name=f"f{i}.hoot", pad="y" * 300)
            i += 1
        run.end("ok")

    writer = threading.Thread(target=write, daemon=True)
    writer.start()
    try:
        for _ in range(20):
            snapshot = snapshot_meta(lake)
            copied = (snapshot / "activity.jsonl").read_text(encoding="utf-8")
            assert copied == "" or copied.endswith("\n")
            for line in copied.splitlines():
                json.loads(line)
    finally:
        stop.set()
        writer.join(10)


def test_lake_moved_by_copying_the_folder(tmp_path: Path) -> None:
    lake = _seeded(tmp_path / "lake")
    run_id = _import(lake.meta)
    moved = LakePaths(tmp_path / "elsewhere" / "lake")
    shutil.copytree(lake.root, moved.root)
    state = ActivityService(moved, tmp_path / "no-config").snapshot()
    assert [i["id"] for i in state["recent"]] == [run_id]
