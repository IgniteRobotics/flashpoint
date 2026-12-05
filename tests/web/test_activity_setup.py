"""A robot file saved from a draft starts a rebuild that records itself as a `setup` root.

Spec: import-activity, "Linked steps" ("Robot-file save"). Design: live-import-updates D-b.
"""

import json
import os
import shutil
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity, config
from flashpoint.lake.paths import LakePaths
from flashpoint.web.server import FlashpointServer
from tests.web.test_setup_api import _headers


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(activity.PARENT_ENV, raising=False)
    monkeypatch.delenv(activity.TRIGGER_ENV, raising=False)


def test_draft_save_spawns_the_rebuild_as_a_setup_root(serve: Any, tmp_path: Path) -> None:
    root = tmp_path / "cfg"
    shutil.copytree(config.config_root(), root)
    lake = LakePaths(tmp_path / "lake")
    lake.meta.mkdir(parents=True)
    (lake.meta / "sessions.parquet").write_bytes(b"stand-in")
    seen: list[tuple[list[str], str | None, str | None]] = []

    def spawner(argv: list[str]) -> None:
        seen.append(
            (argv, os.environ.get(activity.TRIGGER_ENV), os.environ.get(activity.PARENT_ENV))
        )

    app = serve(lake, spawner=spawner)
    server: FlashpointServer = app.server
    server.config_dir = root
    robots = app.json("/api/config")[1]["sections"]["robots"]
    data = next(r for r in robots if r["id"] == "2026-comp")["data"] | {"robot": "2026-practice"}
    body = json.dumps({"robot": data, "new": True}).encode()
    reply = app.get("/api/config/robots/2026-practice", "PUT", body, _headers(app))
    assert reply.status == 200 and json.loads(reply.body)["rebuild_pending"] is True
    ((argv, trigger, parent),) = seen
    assert argv[3:5] == ["derive", "--lake"] and argv[-1] == "--report"
    assert (trigger, parent) == ("setup", None)
    assert activity.TRIGGER_ENV not in os.environ  # only for the spawned rebuild
