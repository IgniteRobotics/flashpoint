"""Static History and Anomalies answer as served mode does (spec: match-reports "Static History
and Anomalies", "Same answer as served"; design docs-refresh-full-demo D2).

Each lake is served and exported static. A fixed matrix of `FP.api` calls runs in Chromium,
once over HTTP and once from file://, and the JSON must be equal, floats to 3 significant
figures. The metric list comes from the server's catalogue, so a metric added in Python
without static support fails here.
"""

import json
import math
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from flashpoint import config
from flashpoint.lake.paths import LakePaths
from flashpoint.report.export import export_static
from flashpoint.report.settings import load_report_config
from flashpoint.semantics.robot_config import load_robots
from flashpoint.views.anomalies import AnomalyQueries
from flashpoint.views.queries import HistoryQueries
from flashpoint.web.server import FlashpointServer
from tests.web.test_browser import _open, _stop

pytestmark = pytest.mark.browser

SENSITIVITIES = ("relaxed", "normal", "strict")
TABS = ("open", "resolved", "dismissed")
FILTERS = ("season", "robot", "event", "match_type", "phase", "subsystem", "slot", "unit")
DROPPED = {"lake", "writable"}  # the lake path is served-only; triage is served-only


def _sig(value: Any) -> Any:
    if isinstance(value, float):
        return float(f"{value:.3g}") if math.isfinite(value) else None
    if isinstance(value, dict):
        return {k: _sig(v) for k, v in value.items() if k not in DROPPED}
    if isinstance(value, list):
        return [_sig(v) for v in value]
    return value


CALL = """async (calls) => {
  const out = [];
  for (const [path, params] of calls) {
    try { out.push(await FP.api(path, params)); }
    catch (err) { out.push({ error: String(err.message || err) }); }
  }
  return out;
}"""


def _answers(page: Any, url: str, calls: list[tuple[str, dict[str, str]]]) -> list[Any]:
    _open(page, url, "#view=replay")
    page.wait_for_function("() => typeof FP !== 'undefined' && typeof FP.api === 'function'")
    return [json.loads(json.dumps(a)) for a in page.evaluate(CALL, calls)]


def _history_calls(filters: dict[str, Any]) -> list[tuple[str, Any]]:
    values = filters["values"]
    calls: list[tuple[str, Any]] = [("filters", {}), ("summary", {})]
    for metric in (m["id"] for m in values["metric"]):  # every metric, by unit and by slot
        calls += [
            ("trend", {"metric": metric, "by": "unit"}),
            ("trend", {"metric": metric, "by": "slot"}),
            ("devices", {"metric": metric}),
        ]
    alone = [{key: value} for key in FILTERS for value in values[key]]  # each filter value alone
    together = [{"season": c["season"], "event": c["event"]} for c in filters["combos"]]
    for params in alone + together:
        calls += [
            ("summary", params),
            ("trend", {**params, "metric": "peak_temp", "by": "unit"}),
            ("trend", {**params, "metric": "reboots", "by": "slot"}),
            ("devices", {**params, "metric": "stall_s"}),
        ]
    scopes: list[dict[str, str]] = [{}]
    scopes += [{"season": v} for v in values["season"]] + [{"robot": v} for v in values["robot"]]
    calls += [("unit/" + unit, scope) for unit in values["unit"] for scope in scopes]
    return calls


def _anomaly_calls(filters: dict[str, Any], items: list[dict[str, Any]]) -> list[tuple[str, Any]]:
    values = filters["values"]
    scopes: list[dict[str, str]] = [{}] + [
        {k: v} for k in ("season", "robot", "event") for v in values[k]
    ]
    scopes += [{k: c[k] for k in ("season", "robot", "event")} for c in filters["combos"]]
    calls: list[tuple[str, Any]] = [("anomalies/summary", {})]
    calls += [("anomalies", {"sens": sens, "tab": tab, **scope})
              for sens in SENSITIVITIES for tab in TABS for scope in scopes]  # fmt: skip
    for item in items:
        calls.append(("anomalies/" + item["id"], {}))
        if item["subject_key"]:
            calls.append(("anomalies", {"unit": item["subject_key"]}))
        calls += [("anomalies", {"match": k, "sens": "strict"}) for k in item["flagged_keys"][:1]]
    return calls


def _matrix(filters: dict[str, Any], items: list[dict[str, Any]]) -> list[tuple[str, Any]]:
    return _history_calls(filters) + _anomaly_calls(filters, items)


def _site(lake: LakePaths, config_dir: Path, root: Path) -> dict[str, Any]:
    """Serve `lake` with the configuration the export reads, and export it static."""
    export = root / "export"
    export_static(lake, export, include_raw=False, config_dir=config_dir)
    anomalies = AnomalyQueries(lake, config_dir)
    queries = HistoryQueries(
        lake, load_robots(config_dir / "robots"), load_report_config(config_dir), anomalies
    )
    server = FlashpointServer(("127.0.0.1", 0), lake, queries, anomalies=anomalies)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return {"server": server, "served": f"http://127.0.0.1:{server.server_address[1]}/",
            "static": (export / "index.html").as_uri(), "anomalies": anomalies}  # fmt: skip


def _check(page: Any, site: dict[str, Any]) -> None:
    filters = site["server"].api.handle("filters", {})[1]
    items = site["anomalies"].items()
    calls = _matrix(filters, items)
    served = _answers(page, site["served"], calls)
    static = _answers(page, site["static"], calls)
    assert len(calls) > 50
    mismatched = [
        (path, params, _sig(a), _sig(b))
        for (path, params), a, b in zip(calls, served, static, strict=True)
        if _sig(a) != _sig(b)
    ]
    assert not served[0].get("error") and not served[0]["empty"]
    assert not mismatched, json.dumps(mismatched[:3], indent=1)[:6000]


# --- the lakes -----------------------------------------------------------------------------


@pytest.fixture(scope="module")
def filter_site(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    """Two 2026 events, robots comp and practice, a 2025-only robot, anomalies on both, one
    match never built for Replay (tests/web/anomaly_lake.build_filter_lake)."""
    from tests.web.anomaly_lake import build_filter_lake

    root = tmp_path_factory.mktemp("parity-filters")
    lake, _ = build_filter_lake(root / "lake", replay=True)
    site = _site(lake, config.config_root(), root)
    yield site
    _stop(site["server"])


@pytest.fixture(scope="module")
def season_site(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    """The synthetic season: swaps, a gap, a unit moved between robots, legacy units, CAN
    health and usage, practice sessions with no match key, and 50 anomalies, one triaged."""
    from tests.report.test_export import _index_season, _season_anomalies
    from tests.views.season import build_season

    root = tmp_path_factory.mktemp("parity-season")
    season = build_season(root / "lake")
    _season_anomalies(season.lake, season.match_keys, 50)
    _index_season(season.lake, season.match_keys)
    AnomalyQueries(season.lake, config.config_root()).triage(f"{1:016x}", {"to": "investigating"})
    site = _site(season.lake, config.config_root(), root)
    yield site
    _stop(site["server"])


def test_same_answer_filter_lake(page: Any, filter_site: dict[str, Any]) -> None:
    _check(page, filter_site)


def test_same_answer_season(page: Any, season_site: dict[str, Any]) -> None:
    _check(page, season_site)


@pytest.mark.corpus
def test_same_answer_as_served_corpus(
    page: Any, corpus_group: Any, tmp_path_factory: pytest.TempPathFactory, brownout_config: Path
) -> None:
    """Spec "Same answer as served": a lake from corpus `2026-gacmp-q7` and `2026-gacmp-e10`
    (brownout thresholds above Q7's proxy low, so Anomalies has its HIGH brownout)."""
    import os
    import subprocess
    import sys

    from flashpoint.report.build import ReportBuilder

    root = tmp_path_factory.mktemp("parity-corpus")
    logs = root / "logs"
    logs.mkdir()
    for group in ("2026-gacmp-q7", "2026-gacmp-e10"):
        for path in corpus_group(group):
            (logs / path.name).symlink_to(path)
    lake = LakePaths(root / "lake")
    subprocess.run(  # ingest, derive and detect, as a pit device does
        [sys.executable, "-m", "flashpoint", "ingest", "--lake", str(lake.root), str(logs)],
        check=True, capture_output=True,
        env={**os.environ, config.CONFIG_ENV: str(brownout_config)},
    )  # fmt: skip
    builder = ReportBuilder(lake, brownout_config)
    try:
        builder.build()
    finally:
        builder.close()
    site = _site(lake, brownout_config, root)
    try:
        assert any(i["severity"] == "HIGH" for i in site["anomalies"].items())
        _check(page, site)
    finally:
        _stop(site["server"])
