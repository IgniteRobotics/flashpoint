"""The Imports audit on the golden corpus.

Spec: import-status ("Audit table": "Clean Q7"; "Audit checks": "Empty hoot counts towards its
match", "Lost tail is info"). Design: import-status-view D-b.
"""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from flashpoint import config
from flashpoint.cli import main
from flashpoint.lake.paths import LakePaths
from flashpoint.views.audit import AuditQueries
from tests.views.audit_lake import check, rows_by_label
from tests.wpilog_builder import WpilogBuilder

pytestmark = pytest.mark.corpus

E10_RIO = "GACMP_E10_rio_2026-04-11_19-26-19.hoot"


def _lake(tmp_path: Path, files: list[Path]) -> LakePaths:
    lake = LakePaths(tmp_path / "lake")
    assert main(["ingest", "--lake", str(lake.root), "--no-report", *map(str, files)]) in (0, 1)
    return lake


def _row(lake: LakePaths, event: str, label: str) -> dict[str, Any]:
    events = {e["event"]: e for e in AuditQueries(lake, config.config_root()).audit()["events"]}
    return rows_by_label(events[event])[label]


def test_clean_q7(tmp_path: Path, corpus_group: Callable[[str], list[Path]]) -> None:
    row = _row(_lake(tmp_path, corpus_group("2026-gacmp-q7")), "2026gacmp", "Q7")
    assert row["match_key"] == "2026gacmp_qm7" and row["robot"] == "2026-comp"
    lights = row["lights"]
    assert (lights["Logs"], lights["Import"], lights["Timing"]) == ("ok", "ok", "ok")
    assert lights["Identity"] == "info"
    assert {c["id"] for c in row["checks"]} == {"no-inventory", "missing-signals"}


def test_empty_hoot_counts_towards_its_match(
    tmp_path: Path, corpus_group: Callable[[str], list[Path]]
) -> None:
    b = WpilogBuilder().start(1, "NT:/FMSInfo/EventName", "string").start(2, "x", "double")
    b.string(1, 10, "GADAL")
    b.double(2, 20, 1.0)
    q11 = b.write(tmp_path / "FRC_20260306_175300_GADAL_Q11.wpilog")
    row = _row(_lake(tmp_path, [*corpus_group("2026-gadal-q11-empty"), q11]), "2026gadal", "Q11")
    assert row["lights"]["Import"] == "problem"
    found = check(row, "quarantined")
    assert "GADAL_Q11_" in found["message"] and "empty-file" in found["message"]


def test_lost_tail_is_info(tmp_path: Path, corpus_group: Callable[[str], list[Path]]) -> None:
    e10 = [p for p in corpus_group("2026-gacmp-e10") if p.name != E10_RIO]
    files = [*e10, *corpus_group("2026-gacmp-e10-truncated")]
    row = _row(_lake(tmp_path, files), "2026gacmp", "E10")
    assert row["lights"]["Import"] == "info"
    messages = " ".join(c["message"] for c in row["checks"] if c["group"] == "Import")
    assert "tail was lost" in messages
