"""The team's qualification schedule from The Blue Alliance, fetched after each derive and kept
in the lake as `meta/schedule-<event>.json` (import-status: "Qualification schedule from The
Blue Alliance"; design import-status-view D-d2). The app only reads the cache."""

import json
import re
import urllib.error
import urllib.request
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import flashpoint
from flashpoint.lake.ledger import Ledger
from flashpoint.lake.paths import LakePaths

TBA_BASE_URL = "https://www.thebluealliance.com/api/v3"
TIMEOUT_S = 5.0
# Names the program only: nothing about the team or the laptop.
USER_AGENT = f"flashpoint/{flashpoint.__version__}"
# An unfinished event's schedule is fetched again once it is this old.
REFETCH_AFTER = timedelta(hours=1)
# Flat files beside the journal: `restore` moves snapshot entries into meta/ with a rename.
SCHEDULE_GLOB = "schedule-*.json"
_EVENT_KEY = re.compile(r"^(\d{4})[a-z0-9]+$")


@dataclass(frozen=True)
class ScheduledMatch:
    match_number: int
    played: bool


@dataclass(frozen=True)
class Schedule:
    event_key: str
    fetched_at: datetime
    matches: tuple[ScheduledMatch, ...]

    @property
    def finished(self) -> bool:
        """Every scheduled match played; an empty schedule (not published yet) is not."""
        return bool(self.matches) and all(m.played for m in self.matches)


class _FetchError(Exception):
    pass


def schedule_path(meta_dir: Path, event_key: str) -> Path:
    return meta_dir / f"schedule-{event_key}.json"


def load_schedule(meta_dir: Path, event_key: str) -> Schedule | None:
    """The cached schedule for an event, or None when there is none or it can't be read."""
    path = schedule_path(meta_dir, event_key)
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return Schedule(
            event_key=str(data["event_key"]),
            fetched_at=datetime.fromisoformat(data["fetched_at"]),
            matches=tuple(
                ScheduledMatch(int(m["match_number"]), bool(m["played"])) for m in data["matches"]
            ),
        )
    except (OSError, ValueError, KeyError, TypeError):
        return None


def write_schedule(
    meta_dir: Path, event_key: str, matches: Iterable[ScheduledMatch], fetched_at: datetime
) -> Path:
    path = schedule_path(meta_dir, event_key)
    data = {
        "event_key": event_key,
        "fetched_at": fetched_at.isoformat(),
        "matches": [{"match_number": m.match_number, "played": m.played} for m in matches],
    }
    tmp = path.with_name(path.name + ".part")
    tmp.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8")
    tmp.replace(path)
    return path


def _season(event_key: str) -> int | None:
    found = _EVENT_KEY.match(event_key)
    return int(found.group(1)) if found else None


def _reason(exc: BaseException) -> str:
    if isinstance(exc, urllib.error.HTTPError):
        if exc.code == 401:
            return "The Blue Alliance refused the read key (HTTP 401): check tba_key"
        if exc.code == 403:
            return "The Blue Alliance's firewall refused the request (HTTP 403)"
        return f"HTTP {exc.code}"
    if isinstance(exc, urllib.error.URLError):
        exc = exc.reason if isinstance(exc.reason, BaseException) else exc
    if isinstance(exc, TimeoutError):
        return f"no answer in {TIMEOUT_S:g} s"
    return str(exc) or type(exc).__name__


def _fetch(team: int, event_key: str, key: str) -> list[ScheduledMatch]:
    """The team's qualification matches at the event. Sends only the team, event and key."""
    url = f"{TBA_BASE_URL}/team/frc{team}/event/{event_key}/matches/simple"
    # Cloudflare in front of The Blue Alliance refuses urllib's default agent (403, error 1010).
    headers = {"X-TBA-Auth-Key": key, "User-Agent": USER_AGENT}
    request = urllib.request.Request(url, headers=headers)  # noqa: S310 - our own URL
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_S) as reply:  # noqa: S310 - our own URL
            body = reply.read()
    except (OSError, ValueError) as exc:  # URLError and timeouts are OSErrors
        raise _FetchError(_reason(exc)) from exc
    try:
        data: Any = json.loads(body)
    except ValueError as exc:
        raise _FetchError("the answer is not a schedule") from exc
    if not isinstance(data, list):
        raise _FetchError("the answer is not a schedule")
    matches = []
    for match in data:
        if not isinstance(match, dict) or not isinstance(match.get("match_number"), int):
            raise _FetchError("the answer is not a schedule")
        if match.get("comp_level") == "qm":
            played = match.get("actual_time") is not None
            matches.append(ScheduledMatch(match["match_number"], played))
    return sorted(matches, key=lambda m: m.match_number)


def refresh_schedules(
    meta_dir: Path,
    event_keys: Iterable[str],
    *,
    team: int | None,
    key: str | None,
    season: int | None,
    now: datetime | None = None,
) -> None:
    """Fetch each current-season event's schedule that is missing, or older than an hour and
    unfinished, at most once per call. A failure prints one line and keeps the old cache;
    with no team or key nothing is fetched and nothing printed."""
    if team is None or not key or season is None:
        return
    now = now or datetime.now(UTC)
    for event_key in dict.fromkeys(event_keys):
        if _season(event_key) != season:
            continue
        cached = load_schedule(meta_dir, event_key)
        if cached is not None and (cached.finished or now - cached.fetched_at < REFETCH_AFTER):
            continue
        try:
            matches = _fetch(team, event_key, key)
            write_schedule(meta_dir, event_key, matches, now)
        except (_FetchError, OSError) as exc:
            print(f"schedule for {event_key} not fetched from The Blue Alliance: {exc}")  # noqa: T201 - derive's one line (import-status)


def lake_events(lake: LakePaths) -> list[str]:
    """Event keys of the lake's match sessions (`2026gacmp_qm7` -> `2026gacmp`)."""
    if not lake.ledger.is_file():
        return []
    ledger = Ledger(lake.ledger)
    try:
        rows = ledger.query(
            "SELECT DISTINCT match_key FROM sessions WHERE match_key IS NOT NULL ORDER BY 1"
        )
    finally:
        ledger.close()
    return list(dict.fromkeys(str(r["match_key"]).split("_", 1)[0] for r in rows))


def refresh_for_lake(lake: LakePaths, config_root: Path) -> None:
    """After a successful derive: refresh the schedules of the lake's current-season events."""
    from flashpoint.acquire.config import AcquireConfig, AcquireConfigError

    try:
        settings = AcquireConfig.load(config_root)
    except AcquireConfigError:
        return  # doctor and Setup name the bad key
    key = settings.tba_read_key()
    if settings.team is None or not key:
        return
    events = lake_events(lake)
    # The current season is the newest the lake has matches for, not the newest season file:
    # the bundled defaults carry next season's file before its first event.
    seasons = [s for s in map(_season, events) if s is not None]
    season = max(seasons) if seasons else None
    refresh_schedules(lake.meta, events, team=settings.team, key=key, season=season)
