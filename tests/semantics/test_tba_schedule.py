"""Derive fetches and caches the team's qualification schedule from The Blue Alliance.

Spec: import-status ("Qualification schedule from The Blue Alliance"). Design: import-status-
view D-d2. A local HTTP server stands in for The Blue Alliance: no test touches the network.
"""

import json
import socket
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from flashpoint.cli import main
from flashpoint.lake.paths import LakePaths
from flashpoint.meta import schedule
from tests.wpilog_builder import WpilogBuilder

KEY = "tba-test-key-0123456789abcdef"
EVENT = "2026gacmp"
NOW = datetime(2026, 3, 8, 18, 0, tzinfo=UTC)
PATH = f"/api/v3/team/frc6829/event/{EVENT}/matches/simple"


def _match(level: str, number: int, played: bool) -> dict[str, Any]:
    return {
        "key": f"{EVENT}_{level}{number}",
        "event_key": EVENT,
        "comp_level": level,
        "set_number": 1,
        "match_number": number,
        "alliances": {"red": {"team_keys": ["frc6829"]}, "blue": {"team_keys": ["frc254"]}},
        "actual_time": 1772990000 + number if played else None,
        "predicted_time": 1772990000 + number,
    }


QUALS = [4, 11, 19, 23, 30, 36, 42, 49, 55, 61, 68, 74]
ANSWER = [_match("qm", n, n < 70) for n in QUALS] + [_match("sf", 2, False)]


class FakeTba:
    """Answers each request with `self.answer` (JSON), `self.raw` bytes, or never."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.answer: Any = ANSWER
        self.raw: bytes | None = None
        self.hang = False
        self.release = threading.Event()
        tba = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802 - http.server's name
                tba.requests.append({"path": self.path, "headers": dict(self.headers)})
                if tba.hang:
                    tba.release.wait(30)
                    return
                body = tba.raw if tba.raw is not None else json.dumps(tba.answer).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/api/v3"

    def close(self) -> None:
        self.release.set()
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def tba(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeTba]:
    fake = FakeTba()
    monkeypatch.setattr(schedule, "TBA_BASE_URL", fake.url)
    yield fake
    fake.close()


@pytest.fixture
def meta(tmp_path: Path) -> Path:
    path = tmp_path / "meta"
    path.mkdir()
    return path


def _refresh(meta: Path, events: list[str] | None = None, **kw: Any) -> None:
    args: dict[str, Any] = {"team": 6829, "key": KEY, "season": 2026, "now": NOW} | kw
    schedule.refresh_schedules(meta, [EVENT] if events is None else events, **args)


def test_fetched_when_online(tba: FakeTba, meta: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _refresh(meta)
    assert (meta / f"schedule-{EVENT}.json").is_file()
    cached = schedule.load_schedule(meta, EVENT)
    assert cached is not None
    assert [m.match_number for m in cached.matches] == QUALS  # qualification only
    assert [m.played for m in cached.matches] == [n < 70 for n in QUALS]
    assert cached.fetched_at == NOW
    assert capsys.readouterr().out == ""


def test_request_sends_only_team_event_and_key(tba: FakeTba, meta: Path) -> None:
    _refresh(meta)
    assert len(tba.requests) == 1
    request = tba.requests[0]
    assert request["path"] == PATH  # no query string
    headers = {name.lower(): value for name, value in request["headers"].items()}
    assert headers["x-tba-auth-key"] == KEY  # header names are case-insensitive
    assert not {"cookie", "authorization"} & set(headers)


def test_timeout_is_five_seconds() -> None:
    assert schedule.TIMEOUT_S == 5.0


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _earlier_cache(meta: Path) -> str:
    path = meta / f"schedule-{EVENT}.json"
    old = NOW - timedelta(hours=3)
    schedule.write_schedule(meta, EVENT, [schedule.ScheduledMatch(4, played=False)], old)
    return path.read_text()


def test_offline_refused(
    meta: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(schedule, "TBA_BASE_URL", f"http://127.0.0.1:{_free_port()}/api/v3")
    before = _earlier_cache(meta)
    _refresh(meta)
    out = capsys.readouterr().out.strip().splitlines()
    assert len(out) == 1 and EVENT in out[0] and "not fetched" in out[0]
    assert (meta / f"schedule-{EVENT}.json").read_text() == before


def test_offline_never_answers(
    tba: FakeTba, meta: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    tba.hang = True
    monkeypatch.setattr(schedule, "TIMEOUT_S", 0.5)  # the 5 s cap, shortened for the test
    before = _earlier_cache(meta)
    started = time.monotonic()
    _refresh(meta)
    assert time.monotonic() - started < 3
    out = capsys.readouterr().out.strip().splitlines()
    assert len(out) == 1 and EVENT in out[0]
    assert (meta / f"schedule-{EVENT}.json").read_text() == before


@pytest.mark.parametrize("raw", [b"<html>captive portal</html>", b'{"not": "a list"}'])
def test_malformed_answer(
    tba: FakeTba, meta: Path, raw: bytes, capsys: pytest.CaptureFixture[str]
) -> None:
    tba.raw = raw
    before = _earlier_cache(meta)
    _refresh(meta)
    out = capsys.readouterr().out.strip().splitlines()
    assert len(out) == 1 and EVENT in out[0]
    assert (meta / f"schedule-{EVENT}.json").read_text() == before


def test_no_key(tba: FakeTba, meta: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _refresh(meta, key=None)
    assert tba.requests == []
    assert capsys.readouterr().out == ""
    assert not list(meta.glob("schedule-*.json"))


def test_no_team(tba: FakeTba, meta: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _refresh(meta, team=None)
    assert tba.requests == []
    assert capsys.readouterr().out == ""


def test_finished_event_is_not_fetched_again(tba: FakeTba, meta: Path) -> None:
    played = [schedule.ScheduledMatch(n, played=True) for n in QUALS]
    schedule.write_schedule(meta, EVENT, played, NOW - timedelta(days=30))
    _refresh(meta)
    assert tba.requests == []


def test_unfinished_event_refetched_after_an_hour(tba: FakeTba, meta: Path) -> None:
    unplayed = [schedule.ScheduledMatch(4, played=True), schedule.ScheduledMatch(80, False)]
    schedule.write_schedule(meta, EVENT, unplayed, NOW - timedelta(minutes=30))
    _refresh(meta)
    assert tba.requests == []  # fresh enough
    _refresh(meta, now=NOW + timedelta(minutes=31))
    assert len(tba.requests) == 1
    cached = schedule.load_schedule(meta, EVENT)
    assert cached is not None and [m.match_number for m in cached.matches] == QUALS


def test_only_current_season_events(tba: FakeTba, meta: Path) -> None:
    _refresh(meta, events=["2025gadal", EVENT])
    assert [r["path"] for r in tba.requests] == [PATH]


def test_each_event_once_per_derive(tba: FakeTba, meta: Path) -> None:
    _refresh(meta, events=[EVENT, EVENT])
    assert len(tba.requests) == 1


def _q7(path: Path) -> Path:
    b = WpilogBuilder().start(1, "NT:/FMSInfo/EventName", "string").start(2, "x", "double")
    b.string(1, 10, "GACMP")
    b.double(2, 20, 1.0)
    return b.write(path)


def test_derive_fetches_and_exits_0(
    tba: FakeTba, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lake = LakePaths(tmp_path / "lake")
    log = _q7(tmp_path / "FRC_20260308_151200_GACMP_Q7.wpilog")
    assert main(["ingest", "--lake", str(lake.root), "--no-derive", str(log)]) == 0
    monkeypatch.setenv("FLASHPOINT_TBA_KEY", KEY)
    assert main(["derive", "--lake", str(lake.root)]) == 0
    cached = schedule.load_schedule(lake.meta, EVENT)
    assert cached is not None and len(cached.matches) == len(QUALS)


def test_derive_offline_still_exits_0(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(schedule, "TBA_BASE_URL", f"http://127.0.0.1:{_free_port()}/api/v3")
    lake = LakePaths(tmp_path / "lake")
    log = _q7(tmp_path / "FRC_20260308_151200_GACMP_Q7.wpilog")
    assert main(["ingest", "--lake", str(lake.root), "--no-derive", str(log)]) == 0
    monkeypatch.setenv("FLASHPOINT_TBA_KEY", KEY)
    capsys.readouterr()
    assert main(["derive", "--lake", str(lake.root)]) == 0
    assert f"schedule for {EVENT} not fetched" in capsys.readouterr().out
