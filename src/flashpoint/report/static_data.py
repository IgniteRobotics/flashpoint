"""History and Anomalies data for a static export (ADR-0020): a snapshot of the lake that
`web/static/static-api.js` answers `FP.api` from, in the browser, with no server.

`history.js` holds the rows History's queries read (gold features, CAN health and usage,
joined to their match time and event), column-wise with dictionary-coded strings, plus the
answers that take no filter (filter values, each unit's detail, each match's raw logs).
`anomalies.js` holds every anomaly with its triage state, each one's detail and evidence, and
the detection summary. Reads gold, meta and the ledger's triage only; writes nothing to the lake.
"""

import math
from datetime import datetime
from typing import Any

from flashpoint.anomaly import restarts
from flashpoint.semantics.temperature import NEEDS_PRO, NOT_TRACKED
from flashpoint.views.anomalies import AnomalyQueries
from flashpoint.views.queries import METRICS, HistoryQueries

_MATCH_COLUMNS = ("season", "event", "match_type", "t")
_KEYS = ("match_key", "robot", "slot_id", "unit_id", "subsystem")
TABLES = {
    "features": (*_KEYS, "phase", "role", "alignment", "temp_status", *_MATCH_COLUMNS,
                 *(m.column for m in METRICS.values() if m.view == "features")),
    "can": (*_KEYS, "phase", "role", "alignment", "temp_status", *_MATCH_COLUMNS,
            *(m.column for m in METRICS.values() if m.view == "can")),
    "usage": (*_KEYS, "powered_s", *_MATCH_COLUMNS),
}  # fmt: skip


def clean(value: Any) -> Any:
    """JSON-safe: non-finite floats become null (exports refuse NaN), containers recursed."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {k: clean(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [clean(v) for v in value]
    return value


def columnar(rows: list[dict[str, Any]], columns: tuple[str, ...]) -> dict[str, Any]:
    """One array per column; a column of strings is a dictionary plus a code per row."""
    out: dict[str, Any] = {}
    for name in columns:
        values = [clean(r.get(name)) for r in rows]
        if any(isinstance(v, str) for v in values):
            words: dict[str, int] = {}
            codes = [None if v is None else words.setdefault(v, len(words)) for v in values]
            out[name] = {"dict": list(words), "codes": codes}
        else:
            out[name] = {"values": values}
    return {"n": len(rows), "columns": out}


def _scope_key(season: str | None, robot: str | None) -> str:
    return f"{season or ''}|{robot or ''}"


def history_data(queries: HistoryQueries, built_keys: set[str], exported_on: str) -> dict[str, Any]:
    values = queries.filter_values()
    tables = {name: columnar(queries.table_rows(name, cols), cols) for name, cols in TABLES.items()}
    units: dict[str, Any] = {}
    totals: dict[str, dict[str, Any]] = {}
    scopes = [(s, r) for s in [None, *values["season"]] for r in [None, *values["robot"]]]
    for unit_id in queries.unit_ids():
        units[unit_id] = queries.unit(unit_id)
    for season, robot in scopes:
        if season is None and robot is None:
            continue
        found, blank = queries.unit_totals(season, robot)
        scoped = totals.setdefault(_scope_key(season, robot), {})
        for unit_id, base in units.items():
            row = found.get(unit_id, blank)
            if not row["usage_rows"] and not base.get("lifeline"):
                # served mode: no observation and no usage in scope, so close ids instead
                scoped[unit_id] = {"found": False, "suggestions": queries.closest_units(unit_id)}
            else:
                scoped[unit_id] = {k: v for k, v in row.items() if k != "usage_rows"}
    keys = sorted(built_keys | {k for k in queries.match_keys(None, None, None) if k})
    matches = {
        key: {
            "match_key": key,
            "built": key in built_keys,
            "file": f"data/{key}.js" if key in built_keys else None,
            "build_command": f"flashpoint report --match {key}",
            "sources": queries.sources(key),
        }
        for key in keys
    }
    history: dict[str, Any] = clean({
        "version": 1,
        "exported": exported_on,
        "empty": queries.is_empty(),
        "filters": {"values": values, "combos": queries.filter_combos()},
        "metrics": {
            name: {"column": m.column, "label": m.label, "unit": m.unit, "view": m.view,
                   "reference": queries.reference(m)}
            for name, m in METRICS.items()
        },
        "limits": {"temp_warn_c": queries.report.temp_warn_c,
                   "temp_fault_c": queries.report.temp_fault_c,
                   "needs_pro": NEEDS_PRO, "not_tracked": NOT_TRACKED},
        "open_units": queries.anomalies.open_units() if queries.anomalies else {},
        "tables": tables,
        "units": units,
        "unit_totals": totals,
        "empty_totals": {k: v for k, v in queries.unit_totals(None, None)[1].items()
                         if k != "usage_rows"},  # a unit with no usage in a scope
        "matches": matches,
    })  # fmt: skip
    return history


def anomalies_data(anomalies: AnomalyQueries, exported_on: str) -> dict[str, Any]:
    items = sorted(anomalies.items(), key=lambda i: i["id"])
    details = {i["id"]: anomalies.detail(i["id"]) for i in items}
    summary = anomalies.summary_file()
    data: dict[str, Any] = clean({
        "version": 1,
        "exported": exported_on,
        "items": items,
        "details": {k: {**v, "writable": False} for k, v in details.items() if v is not None},
        "scanned_through": summary.get("scanned_through"),
        "built_at": summary.get("built_at"),
        "building_baseline": summary.get("building_baseline", {}).get("count", 0),
        "detected": bool(summary),
        "restart_pending": restarts.restart_pending(anomalies.lake),
        "badge": anomalies.badge(),
    })  # fmt: skip
    return data


def today() -> str:
    """The export's local date (no time, no zone, no machine path)."""
    return datetime.now().astimezone().date().isoformat()
