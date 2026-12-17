"""The served activity state: imports from the journal, the acquire watch, and the warnings the
import indicator shows (spec: import-activity, "Served activity state"; design:
live-import-updates D-e to D-g).

The app stays read-only: this reads the journal, `acquire-status.json`, the owlet cache and the
lake disk's free space. The machine checks (owlet, disk) are cached for a minute and re-run when
an import ends.
"""

import contextlib
import logging
import shutil
import threading
import time
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from flashpoint import config
from flashpoint.activity import ActivityReader, _utcnow, parse_at
from flashpoint.lake.paths import LakePaths

log = logging.getLogger(__name__)

Registry = Callable[[Path], Any]
MB = 1024**2
GB = 1024**3
DISK_WARNING_BYTES = 5 * GB
DISK_PROBLEM_BYTES = 1 * GB
MACHINE_CHECK_S = 60.0
WATCH_RECENT = timedelta(hours=24)  # a watch that ran since then and stopped is a warning
WATCH_MIN_SILENCE = timedelta(minutes=2)
RECENT = 10
_LEVEL_ORDER = {"problem": 0, "warning": 1}


def _size(n: int) -> str:
    return f"{n / GB:.1f} GB" if n >= GB else f"{n / MB:.0f} MB"


def _clock(when: datetime) -> str:
    return when.astimezone().strftime("%H:%M")


class ActivityService:
    """`snapshot()` is the body of `GET /api/activity`."""

    def __init__(
        self,
        lake: LakePaths,
        config_dir: Path,
        *,
        cache_root: Path | None = None,
        registry: Registry | None = None,
        disk_usage: Callable[[Any], Any] = shutil.disk_usage,
        now: Callable[[], datetime] = _utcnow,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.lake = lake
        self.config_dir = config_dir
        self.reader = ActivityReader(lake.meta, now=now)
        self._cache_root = cache_root
        self._registry = registry
        self._disk_usage = disk_usage
        self._now = now
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._machine: list[dict[str, Any]] | None = None
        self._checked_at = 0.0
        self._seen: tuple[str, str | None] | None = None

    def snapshot(self) -> dict[str, Any]:
        state = self.reader.state(limit=RECENT)
        recent = state["recent"]
        newest = (recent[0]["id"], recent[0]["ended"]) if recent else None
        with self._lock:
            stale = self._monotonic() - self._checked_at >= MACHINE_CHECK_S
            if self._machine is None or stale or newest != self._seen:
                self._machine = self._owlet() + self._disk()
                self._checked_at = self._monotonic()
                self._seen = newest
            machine = list(self._machine)
        status = self._status()
        watch, watch_warnings = self._watch(status, state["current"])
        warnings = machine + self._robot_space(status) + watch_warnings + _last_import(recent)
        warnings.sort(key=lambda w: _LEVEL_ORDER.get(w["level"], 2))
        return {
            "current": state["current"],
            "recent": recent,
            "warnings": warnings,
            "watch": watch,
        }

    # --- machine checks ---

    def _owlet(self) -> list[dict[str, Any]]:
        from flashpoint.readers import hoot
        from flashpoint.setup.checks import CheckContext, owlet_results

        cache_root = self._cache_root if self._cache_root is not None else config.cache_root()
        registry = self._registry if self._registry is not None else hoot.default_registry
        try:
            results = owlet_results(
                CheckContext(self.config_dir, self.lake, cache_root, registry=registry)
            )
        except Exception:  # the indicator must not break on a broken manifest or ledger
            log.warning("owlet check failed", exc_info=True)
            return []
        bad = [r for r in results if r.status in ("warning", "problem")]
        if not bad:
            return []
        level = "problem" if any(r.status == "problem" for r in bad) else "warning"
        message = "; ".join(f"{r.title}: {r.message}" for r in bad)
        action = next((r.fix_action for r in bad if r.fix_action), None)
        fix = (
            {"kind": "setup", "action": action}
            if action
            else {"kind": "docs", "topic": "troubleshooting"}
        )
        return [{"id": "owlet", "level": level, "label": "owlet missing", "message": message,
                 "fix": fix}]  # fmt: skip

    def _disk(self) -> list[dict[str, Any]]:
        path = self.lake.root
        while not path.exists() and path.parent != path:
            path = path.parent
        try:
            free = int(self._disk_usage(path).free)
        except (OSError, AttributeError, TypeError, ValueError):
            return []
        if free >= DISK_WARNING_BYTES:
            return []
        level = "problem" if free < DISK_PROBLEM_BYTES else "warning"
        return [
            {
                "id": "lake-disk",
                "level": level,
                "label": f"Disk {_size(free)} free",
                "message": f"Lake disk: {_size(free)} free",
                "fix": {"kind": "docs", "topic": "troubleshooting"},
            }
        ]

    # --- the acquire watch ---

    def _status(self) -> dict[str, Any] | None:
        from flashpoint.acquire.watch import read_status

        return read_status(self.lake.status)

    def _poll_s(self) -> int:
        from flashpoint.acquire.config import AcquireConfig, AcquireConfigError

        try:
            return AcquireConfig.load(self.config_dir).poll_s
        except (AcquireConfigError, OSError, ValueError):
            return AcquireConfig().poll_s

    def _watch(
        self, status: dict[str, Any] | None, current: list[dict[str, Any]]
    ) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
        if status is None:
            return None, []
        cycle = status.get("last_cycle")
        finished = cycle.get("finished") if isinstance(cycle, dict) else None
        last = parse_at(finished) if isinstance(finished, str) else None
        busy = any(i["step"] == "acquire" for i in current)
        if last is None:
            return {"running": busy, "last_cycle": None}, []
        silence = self._now() - last
        limit = max(timedelta(seconds=3 * self._poll_s()), WATCH_MIN_SILENCE)
        running = busy or silence <= limit
        watch = {"running": running, "last_cycle": finished}
        if running or silence > WATCH_RECENT:
            return watch, []
        warning = {
            "id": "watch-stopped",
            "level": "warning",
            "label": "Auto-import stopped",
            "message": f"Auto-import stopped: last check {_clock(last)}",
            "since": finished,
            "fix": {"kind": "docs", "topic": "auto-import"},
        }
        return watch, [warning]

    @staticmethod
    def _robot_space(status: dict[str, Any] | None) -> list[dict[str, Any]]:
        if status is None:
            return []
        warnings = []
        for w in status.get("warnings") or []:
            if not isinstance(w, dict) or w.get("kind") != "low-space":
                continue
            free = 0
            with contextlib.suppress(TypeError, ValueError):
                free = int(w.get("free_bytes") or 0)
            warnings.append(
                {
                    "id": "robot-space",
                    "level": "warning",
                    "label": "Robot disk low",
                    "message": f"Robot {w.get('host', '?')}: {_size(free)} free on"
                    f" {w.get('root', '?')}",
                    "fix": {"kind": "docs", "topic": "auto-import"},
                }
            )
        return warnings


def _last_import(recent: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The newest finished import's problems, until a newer import replaces it."""
    if not recent:
        return []
    newest = recent[0]
    if newest["outcome"] == "interrupted":
        return []  # the indicator shows it on its own
    if not newest["problems"] and not newest["errors"]:
        return []
    parts = [f"{p['name']}: {p['result']} ({p['reason']})" for p in newest["problems"][:3]]
    parts += [f"{e['step']} failed: {e['error']}" for e in newest["errors"]]
    more = len(newest["problems"]) - 3
    if more > 0:
        parts.append(f"+{more} more")
    return [
        {
            "id": "last-import",
            "level": "warning",
            "label": "Last import: problems",
            "message": "Last import: " + "; ".join(parts),
            "import": newest["id"],
            "fix": {"kind": "docs", "topic": "troubleshooting"},
        }
    ]
