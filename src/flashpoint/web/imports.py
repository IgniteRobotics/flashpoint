"""The Imports view's API (import-status; design import-status-view D-g), served mode only:

- `GET /api/imports/activity?offset=&limit=&problems=`: every import in the activity journal,
  newest first, with its steps and files;
- `GET /api/imports/audit?season=&robot=&event=`: the audit (`views.audit`);
- `GET /api/imports/match/<key>`: one match's files, how each arrived, and its checks.

Unknown or repeated parameters are refused (400), like the History API.
"""

from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any

from flashpoint.activity import ActivityReader
from flashpoint.lake.paths import LakePaths
from flashpoint.web.api import ApiError, _single

if TYPE_CHECKING:
    from flashpoint.views.audit import AuditQueries

Response = tuple[int, dict[str, Any]]
PAGE = 50
MAX_PAGE = 500
_FLAGS = {"": False, "0": False, "false": False, "1": True, "true": True}


def _count(values: dict[str, str], name: str, default: int, low: int, high: int) -> int:
    text = values.get(name, "")
    if text == "":
        return default
    if not text.isdigit() or not low <= int(text) <= high:
        raise ApiError(400, f"{name} must be a whole number from {low} to {high}")
    return int(text)


class ImportsApi:
    def __init__(self, lake: LakePaths, config_dir: Callable[[], Path]) -> None:
        self.lake = lake
        self.config_dir = config_dir  # read per request: Setup and tests may change it
        self.reader = ActivityReader(lake.meta, max_imports=None)

    def handle(self, rest: str, params: dict[str, list[str]]) -> Response:
        """`rest` is the path after /api/imports/."""
        name, _, key = rest.partition("/")
        try:
            if name == "activity" and not key:
                return 200, self.activity(params)
            if name == "audit" and not key:
                return 200, self.audit(params)
            if name == "match" and key:
                return self.match(key, params)
        except ApiError as exc:
            return exc.status, {"error": str(exc)}
        return 404, {"error": f"no such endpoint: /api/imports/{rest}"}

    def activity(self, params: dict[str, list[str]]) -> dict[str, Any]:
        values = _single(params, {"offset", "limit", "problems"})
        offset = _count(values, "offset", 0, 0, 10**9)
        limit = _count(values, "limit", PAGE, 1, MAX_PAGE)
        problems = _FLAGS.get(values.get("problems", "").lower())
        if problems is None:
            raise ApiError(400, "problems must be 1 or 0")
        return self.reader.history(offset, limit, problems)

    def _queries(self) -> "AuditQueries":
        # Deferred: DuckDB and Polars load on the first Imports request, not at `serve` start.
        from flashpoint.views.audit import AuditQueries

        return AuditQueries(self.lake, self.config_dir())

    def audit(self, params: dict[str, list[str]]) -> dict[str, Any]:
        values = _single(params, {"season", "robot", "event"})
        season_text = values.get("season", "")
        if season_text and not season_text.isdigit():
            raise ApiError(400, "season must be a year, such as 2026")
        return self._queries().audit(
            season=int(season_text) if season_text else None,
            robot=values.get("robot") or None,
            event=values.get("event") or None,
            with_combos=True,
        )

    def match(self, key: str, params: dict[str, list[str]]) -> Response:
        _single(params, set())
        found = self._queries().match(key)
        if found is None:
            return 404, {"error": f"no logs of {key} in the lake"}
        return 200, found
