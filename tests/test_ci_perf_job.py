"""The perf job runs on code pull requests, non-blocking (spec: ci-quality-gates, "The required
check covers every blocking job"; issue #173)."""

from pathlib import Path
from typing import Any

import yaml

CI = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "ci.yml"
CODE_CHANGED = "needs.changes.outputs.code == 'true'"


def _ci() -> dict[Any, Any]:
    loaded: dict[Any, Any] = yaml.safe_load(CI.read_text(encoding="utf-8"))
    return loaded


def _perf() -> dict[str, Any]:
    job: dict[str, Any] = _ci()["jobs"]["perf"]
    return job


def test_perf_runs_on_a_code_pull_request() -> None:
    on = _ci()[True]  # YAML 1.1 reads the bare key `on` as True
    assert "pull_request" in on
    condition = str(_perf()["if"])
    assert "pull_request" not in condition, condition
    assert CODE_CHANGED in condition


def test_docs_only_pull_request_skips_perf() -> None:
    perf = _perf()
    assert "changes" in perf["needs"]
    assert CODE_CHANGED in str(perf["if"])


def test_missed_budget_does_not_block() -> None:
    assert _perf()["continue-on-error"] is True
    assert "perf" not in _ci()["jobs"]["ci-ok"]["needs"]
