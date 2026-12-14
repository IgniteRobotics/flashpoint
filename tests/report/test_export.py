import json
import os
from pathlib import Path
from typing import Any

import pytest

from flashpoint import config
from flashpoint.report.build import ReportBuilder
from flashpoint.report.export import MARKER, ExportError, export_static
from tests.report.lake import MatchLake, quiet_rows


@pytest.fixture
def built(tmp_path: Path) -> MatchLake:
    lake = MatchLake(tmp_path / "lake")
    lake.add_match("2026gacmp_qm7", "q7", quiet_rows())
    lake.add_match("2026gacmp_e10", "hoot-e10", None, with_wpilog=False, phases=[])
    builder = ReportBuilder(lake.write_meta(), config.config_root())
    builder.build()
    builder.close()
    return lake


def test_layout_with_static_history_and_anomalies(built: MatchLake, tmp_path: Path) -> None:
    out = tmp_path / "usb" / "flashpoint"
    result = export_static(built.lake, out)
    assert result.matches == 2
    assert (out / MARKER).is_file()
    index = (out / "index.html").read_text()
    assert "views/replay.js" in index
    # Spec match-reports "Served and static modes": History and Anomalies static, Setup and
    # Live CAN absent.
    assert "views/history.js" in index and "views/anomalies.js" in index
    assert "static-api.js" in index
    assert "setup.js" not in index and "live-can.js" not in index
    assert (out / "static/views/history.js").is_file()
    assert not (out / "static/views/setup.js").exists()
    assert (out / "data/history.js").is_file() and (out / "data/anomalies.js").is_file()
    assert (out / "static/views/replay.js").is_file() and (out / "static/shell.js").is_file()
    assert (out / "static/vendor/uplot/uPlot.iife.min.js").is_file()
    assert '"static": true' in (out / "static/mode.js").read_text()
    assert (out / "data/matches.js").is_file() and (out / "data/2026gacmp_qm7.js").is_file()
    assert not (out / "data/site-state.json").exists()


def test_raw_files_linked_with_match_names(built: MatchLake, tmp_path: Path) -> None:
    out = tmp_path / "export"
    result = export_static(built.lake, out)
    names = sorted(p.name for p in (out / "raw").iterdir())
    assert len(names) == result.raw_files == 5  # Q7 wpilog + 2 hoots, E10's 2 hoots
    assert all(n.startswith(("2026gacmp_qm7__", "2026gacmp_e10__")) for n in names)
    wpilog = out / "raw" / "2026gacmp_qm7__wpilog__FRC_q7.wpilog"
    assert wpilog.read_bytes() == b"wpilog q7"
    assert result.raw_linked == 5 and wpilog.stat().st_nlink >= 2  # same filesystem


def test_copy_when_link_fails(
    built: MatchLake, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*_: object) -> None:
        raise OSError(18, "Invalid cross-device link")

    monkeypatch.setattr(os, "link", refuse)
    result = export_static(built.lake, tmp_path / "export")
    assert result.raw_files == 5 and result.raw_linked == 0
    assert (
        tmp_path / "export/raw/2026gacmp_qm7__wpilog__FRC_q7.wpilog"
    ).read_bytes() == b"wpilog q7"


def test_no_raw(built: MatchLake, tmp_path: Path) -> None:
    out = tmp_path / "export"
    result = export_static(built.lake, out, include_raw=False)
    assert result.raw_files == 0 and not (out / "raw").exists()
    assert '"raw": false' in (out / "static/mode.js").read_text()


def test_refuses_foreign_folder_but_replaces_own(built: MatchLake, tmp_path: Path) -> None:
    foreign = tmp_path / "docs"
    foreign.mkdir()
    (foreign / "thesis.docx").write_text("x")
    with pytest.raises(ExportError, match="not empty"):
        export_static(built.lake, foreign)
    assert (foreign / "thesis.docx").exists()
    out = tmp_path / "export"
    export_static(built.lake, out)
    (out / "data" / "stale.js").write_text("old")
    export_static(built.lake, out, include_raw=False)
    assert not (out / "data" / "stale.js").exists() and not (out / "raw").exists()


def _index(path: Path) -> Any:
    text = path.read_text(encoding="utf-8")
    return json.loads(text[text.index("(") + 1 : text.rindex(")")])


@pytest.mark.parametrize("include_raw", [True, False])
def test_export_holds_no_lake_path(built: MatchLake, tmp_path: Path, include_raw: bool) -> None:
    out = tmp_path / "export"
    export_static(built.lake, out, include_raw=include_raw)
    paths = {str(built.root), built.root.as_posix(), json.dumps(str(built.root))[1:-1]}
    texts = [p for p in out.rglob("*") if p.suffix in {".js", ".html", ".css"} or p.name == MARKER]
    assert {"matches.js", "history.js", "anomalies.js"} <= {p.name for p in texts}
    for path in texts:
        text = path.read_text(encoding="utf-8")
        assert not any(lake_path in text for lake_path in paths), path
    exported = _index(out / "data" / "matches.js")
    assert "lake" not in exported
    assert exported["matches"] == _index(built.root / "report" / "data" / "matches.js")["matches"]


def test_lake_index_keeps_lake_path(built: MatchLake, tmp_path: Path) -> None:
    export_static(built.lake, tmp_path / "export")
    assert _index(built.root / "report" / "data" / "matches.js")["lake"] == str(built.root)


def test_nothing_built(tmp_path: Path) -> None:
    lake = MatchLake(tmp_path / "lake")
    with pytest.raises(ExportError, match="flashpoint report"):
        export_static(lake.lake, tmp_path / "out")


def _anomaly(anomaly_id: str, keys: list[str], **extra: object) -> dict[str, object]:
    import json

    from flashpoint.anomaly import detect

    row: dict[str, object] = dict.fromkeys(detect.SCHEMA)
    row.update({
        "id": anomaly_id, "subject": "power", "subject_key": "power:2026-comp",
        "subject_kind": "power", "robot": "2026-comp", "slot_id": "power", "method": "SPEC",
        "metric": "brownouts", "severity": "HIGH", "sensitivity": "relaxed",
        "title": "6 brownouts in Q7 </script>", "onset_match_key": keys[0],
        "last_match_key": keys[-1], "flagged_keys": json.dumps(keys), "evidence": "{}",
        **extra,
    })  # fmt: skip
    return row


def test_anomaly_snapshot(built: MatchLake, tmp_path: Path) -> None:
    import json

    import polars as pl

    from flashpoint.anomaly import detect
    from flashpoint.views.anomalies import AnomalyQueries

    rows = [
        _anomaly("a" * 16, ["2026gacmp_qm6", "2026gacmp_qm7"]),
        _anomaly("b" * 16, ["2026gacmp_qm6"]),  # no exported match
        _anomaly("c" * 16, ["2026gacmp_qm7"]),  # resolved below
    ]
    path = built.root / "gold" / "anomalies" / "anomalies.parquet"
    path.parent.mkdir(parents=True)
    pl.DataFrame(rows, schema=detect.SCHEMA).write_parquet(path)
    queries = AnomalyQueries(built.lake, config.config_root())
    queries.triage("c" * 16, {"to": "investigating"})
    queries.triage("c" * 16, {"to": "resolved", "outcome": "battery swapped"})

    out = tmp_path / "export"
    export_static(built.lake, out)
    text = (out / "data" / "anomalies-snapshot.js").read_text()
    assert text.startswith("FP.anomalySnapshot = ") and text.endswith(";\n")
    assert "</script>" not in text  # escaped like the other data files
    snapshot = json.loads(text.removeprefix("FP.anomalySnapshot = ").removesuffix(";\n"))
    assert [i["id"] for i in snapshot["items"]] == ["a" * 16]
    assert snapshot["items"][0]["flagged_keys"] == ["2026gacmp_qm7"]
    assert snapshot["taken_at"].endswith("+00:00")
    assert "http" not in text


def test_anomaly_snapshot_without_detection(built: MatchLake, tmp_path: Path) -> None:
    out = tmp_path / "export"
    export_static(built.lake, out)
    assert '"items": []' in (out / "data" / "anomalies-snapshot.js").read_text()


# --- Static History and Anomalies (spec: match-reports) ---------------------------------------


def _data(path: Path, call: str) -> Any:
    text = path.read_text(encoding="utf-8")
    assert text.startswith(call + "(") and text.endswith(");\n"), path
    return json.loads(text[len(call) + 1 : -3])


def _index_season(lake: Any, keys: list[str]) -> None:
    """A Replay index naming the season's matches (the export copies it; no payloads needed
    without raw files)."""
    from flashpoint.report.build import to_script
    from flashpoint.report.paths import data_dir

    entries = [{"key": k, "file": f"data/{k}.js"} for k in keys]
    data_dir(lake).mkdir(parents=True, exist_ok=True)
    (data_dir(lake) / "matches.js").write_text(
        to_script("FP.index", {"lake": str(lake.root), "matches": entries}), encoding="utf-8"
    )


def _rows(table: dict[str, Any]) -> list[dict[str, Any]]:
    """Decode a column-wise table: strings are codes into `dict`, other columns plain."""
    columns = table["columns"]
    out = []
    for i in range(table["n"]):
        row = {}
        for name, column in columns.items():
            value = column["codes"][i] if "codes" in column else column["values"][i]
            row[name] = column["dict"][value] if "codes" in column and value is not None else value
        out.append(row)
    return out


def test_static_history_data(tmp_path: Path) -> None:
    from flashpoint.views.queries import HistoryQueries
    from tests.views.season import MATCHES, build_season

    season = build_season(tmp_path / "lake")
    _index_season(season.lake, season.match_keys)
    out = tmp_path / "export"
    export_static(season.lake, out, include_raw=False)
    data = _data(out / "data" / "history.js", "FP.staticHistory")
    queries = HistoryQueries(season.lake, season.robots)
    try:
        served = queries.filter_values()
        combos = queries.filter_combos()
    finally:
        queries.close()
    assert data["filters"]["values"] == served and data["filters"]["combos"] == combos
    assert "lake" not in data["filters"]
    features = _rows(data["tables"]["features"])
    assert len(features) == MATCHES * 3 * 23
    assert {r["unit_id"] for r in features} >= {"ctre:ROLLER-A", "ctre:ROLLER-B"}
    assert data["units"]["ctre:MOVER"]["found"] is True
    assert data["exported"] and len(data["exported"]) == 10  # the export's local date


def test_static_anomalies_without_detection(built: MatchLake, tmp_path: Path) -> None:
    out = tmp_path / "export"
    export_static(built.lake, out)
    data = _data(out / "data" / "anomalies.js", "FP.staticAnomalies")
    assert data["detected"] is False and data["items"] == [] and data["details"] == {}
    assert data["badge"]["open"] == 0


def test_static_anomalies_snapshot(built: MatchLake, tmp_path: Path) -> None:
    import polars as pl

    from flashpoint.anomaly import detect
    from flashpoint.views.anomalies import AnomalyQueries

    rows = [_anomaly("a" * 16, ["2026gacmp_qm7"]), _anomaly("c" * 16, ["2026gacmp_qm7"])]
    path = built.root / "gold" / "anomalies" / "anomalies.parquet"
    path.parent.mkdir(parents=True)
    pl.DataFrame(rows, schema=detect.SCHEMA).write_parquet(path)
    queries = AnomalyQueries(built.lake, config.config_root())
    queries.triage("c" * 16, {"to": "investigating"})
    out = tmp_path / "export"
    export_static(built.lake, out)
    text = (out / "data" / "anomalies.js").read_text()
    assert "</script>" not in text
    data = _data(out / "data" / "anomalies.js", "FP.staticAnomalies")
    assert {i["id"]: i["state"] for i in data["items"]} == {
        "a" * 16: "new",
        "c" * 16: "investigating",
    }
    assert set(data["details"]) == {"a" * 16, "c" * 16}
    assert data["details"]["c" * 16]["history"][0]["to_state"] == "investigating"
    assert data["badge"] == queries.badge()


def test_static_export_leaves_quarantined_file_out(tmp_path: Path) -> None:
    import polars as pl

    from flashpoint.views.queries import Filters, HistoryQueries
    from tests.views.season import build_season

    season = build_season(tmp_path / "lake")
    quarantined = "f" * 64
    files = season.lake.meta / "files.parquet"
    pl.DataFrame([{"sha256": quarantined, "kind": "hoot", "size": 0, "stage": "quarantined"}]
                 ).write_parquet(files)  # fmt: skip
    _index_season(season.lake, season.match_keys)
    out = tmp_path / "export"
    export_static(season.lake, out, include_raw=False)
    for path in (out / "data").iterdir():
        assert quarantined not in path.read_text(encoding="utf-8"), path
    data = _data(out / "data" / "history.js", "FP.staticHistory")
    queries = HistoryQueries(season.lake, season.robots)
    try:
        served_units = {r["unit_id"] for r in queries.devices("peak_temp", Filters())}
        served_matches = {m["match_key"] for m in queries.matches(Filters())}
    finally:
        queries.close()
    features = _rows(data["tables"]["features"])
    assert {r["unit_id"] for r in features} == served_units
    assert {r["match_key"] for r in features} == served_matches


def _season_anomalies(lake: Any, keys: list[str], count: int) -> None:
    """`count` anomalies, each with a full evidence window (40 matches, peer line)."""
    import polars as pl

    from flashpoint.anomaly import detect

    rows = []
    for n in range(count):
        window = keys[max(0, 20 + n % 40 - 39) : 20 + n % 40 + 1]
        evidence = {
            "points": [{"match_key": k, "value": 41.2345, "lo": 38.1234, "hi": 44.5678,
                        "flagged": i == len(window) - 1, "peer": 40.9876}
                       for i, k in enumerate(window)],
            "peer": "flywheel-left",
        }  # fmt: skip
        rows.append(_anomaly(f"{n:016x}", [window[-1]], evidence=json.dumps(evidence),
                             why="Peak temperature is 3.1 sigma above its baseline of 40 matches.",
                             subject="ctre:HOOD-G", subject_key="ctre:HOOD-G",
                             subject_kind="unit", slot_id="hood", method="DRIFT",
                             metric="temp_max_c", severity=("HIGH", "MED", "LOW")[n % 3],
                             last_start="2026-04-10T15:00:00+00:00"))  # fmt: skip
    path = lake.root / "gold" / "anomalies" / "anomalies.parquet"
    path.parent.mkdir(parents=True)
    pl.DataFrame(rows, schema=detect.SCHEMA).write_parquet(path)


def test_static_season_under_budget(tmp_path: Path) -> None:
    from tests.views.season import build_season

    season = build_season(tmp_path / "lake")
    _season_anomalies(season.lake, season.match_keys, 50)
    _index_season(season.lake, season.match_keys)
    out = tmp_path / "export"
    export_static(season.lake, out, include_raw=False)
    data = _data(out / "data" / "anomalies.js", "FP.staticAnomalies")
    assert len(data["details"]) == 50
    size = sum((out / "data" / name).stat().st_size for name in ("history.js", "anomalies.js"))
    assert size <= 5 * 1024 * 1024, size
