"""Open views pick up new data when an import ends, without a page reload.

Spec: import-notices, "Views refresh in place"; match-reports, "Replay data kept current by the
acquire watch" (modified). The page polls fast here (`__FP_ACTIVITY_POLL__`, test only).
"""

import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity, config
from flashpoint.lake.paths import LakePaths
from flashpoint.report.build import ReportBuilder
from flashpoint.semantics.silver import silver_dir
from flashpoint.views.queries import HistoryQueries
from flashpoint.web.server import FlashpointServer
from tests.report.lake import MatchLake, quiet_rows
from tests.report.silver import points, write_silver
from tests.web.anomaly_lake import build_filter_lake
from tests.web.test_browser import _open, _stop

pytestmark = pytest.mark.browser
playwright = pytest.importorskip("playwright.sync_api")
FAST_POLL = "window.__FP_ACTIVITY_POLL__ = [200, 300];"


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv(activity.PARENT_ENV, raising=False)
    monkeypatch.delenv(activity.TRIGGER_ENV, raising=False)
    monkeypatch.setenv("FLASHPOINT_CACHE", str(tmp_path / "cache"))


def _build(lake: MatchLake) -> None:
    builder = ReportBuilder(lake.write_meta(), config.config_root())
    try:
        builder.build()
    finally:
        builder.close()


def _serve(lake: LakePaths) -> tuple[FlashpointServer, str]:
    server = FlashpointServer(("127.0.0.1", 0), lake, HistoryQueries(lake))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}/"


def _ended_import(meta: Path, matches: list[str], derived: bool = True) -> str:
    root = activity.Run(meta, "ingest", environ={}, alive=False)
    root.start(files=1, skipped=0)
    root.event("file", name="x.wpilog", sha256="a" * 64, type="wpilog", result="success",
               reason=None, warnings=[], match=None)  # fmt: skip
    if derived:
        derive = activity.Run(meta, "derive", environ=root.child_env({}), alive=False)
        derive.start()
        derive.end("ok", sessions=1)
    report = activity.Run(meta, "report", environ=root.child_env({}), alive=False)
    report.start()
    report.end("ok", matches=matches)
    root.end("ok", counts={})
    return root.id


@pytest.fixture
def replay(tmp_path: Path) -> Iterator[dict[str, Any]]:
    lake = MatchLake(tmp_path / "lake")
    lake.add_match("2026gacmp_qm7", "q7", quiet_rows())
    _build(lake)
    server, url = _serve(lake.lake)
    yield {"lake": lake, "url": url}
    _stop(server)


def _open_replay(page: Any, url: str, extra: str = "") -> Any:
    page.add_init_script(FAST_POLL)
    watch = _open(page, url, "#view=replay&m=2026gacmp_qm7" + extra)
    page.wait_for_selector("#readout tr")
    page.wait_for_function("() => FP.replay.charts().length === 4")
    page.wait_for_selector("#import-indicator[data-state]")
    return watch


def test_new_match_while_replay_is_open(page: Any, replay: dict[str, Any]) -> None:
    lake: MatchLake = replay["lake"]
    watch = _open_replay(page, replay["url"], "&t=42")
    assert page.inner_text("#scrub-label") == "T+42.00 s"
    lake.add_match("2026gacmp_qm12", "q12", quiet_rows(), start_utc="2026-04-10T15:00:00+00:00")
    _build(lake)
    _ended_import(lake.lake.meta, ["2026gacmp_qm12"])
    page.wait_for_selector("a.match-btn[data-match='2026gacmp_qm12'] .match-new")
    assert page.locator("a.match-btn[data-match='2026gacmp_qm7'][aria-current='page']").count()
    assert page.inner_text("#scrub-label") == "T+42.00 s"
    assert "m=2026gacmp_qm7" in page.url
    page.click("a.match-btn[data-match='2026gacmp_qm12']")
    page.wait_for_selector("a.match-btn[data-match='2026gacmp_qm12'][aria-current='page']")
    page.wait_for_selector("#readout tr")
    assert page.locator("a.match-btn[data-match='2026gacmp_qm12'] .match-new").count() == 0
    assert watch.clean(), watch


def test_open_match_rebuilt_in_place(page: Any, replay: dict[str, Any]) -> None:
    lake: MatchLake = replay["lake"]
    watch = _open_replay(page, replay["url"], "&t=90")
    page.click("#zoom-in")
    view = page.evaluate("() => FP.replay.view()")
    loads: list[str] = []
    page.on("request", lambda r: loads.append(r.url) if "/data/" in r.url else None)
    target = silver_dir(lake.lake) / "season=2026" / "session_id=q7"
    write_silver(target, quiet_rows() + points("hood", "temp_c", [(118.0, 66.0)]), "q7")
    lake.set_fingerprint("q7", "fp-2")
    _build(lake)
    _ended_import(lake.lake.meta, ["2026gacmp_qm7"])
    page.wait_for_selector("#replay-rebuilt")
    assert "Q7 was rebuilt with new data" in page.inner_text("#replay-rebuilt")
    assert [u for u in loads if "qm7" in u]
    page.wait_for_function("() => FP.replay.charts().length === 4")
    assert page.evaluate("() => FP.replay.view()") == view
    assert page.inner_text("#scrub-label") == "T+90.00 s"
    page.click("#replay-rebuilt button")
    page.wait_for_selector("#replay-rebuilt", state="detached")
    assert watch.clean(), watch


def test_list_filter_and_scroll_kept(page: Any, replay: dict[str, Any]) -> None:
    lake: MatchLake = replay["lake"]
    for n in range(20, 40):
        lake.add_match(f"2026gadal_qm{n}", f"d{n}", quiet_rows(),
                       start_utc=f"2026-03-07T{(n % 10) + 10}:00:00+00:00")  # fmt: skip
    _build(lake)
    _open_replay(page, replay["url"])
    page.select_option("#f-event", "2026gacmp")
    page.wait_for_function("() => document.querySelectorAll('a.match-btn').length === 1")
    page.evaluate("() => { const r = document.querySelector('nav.rail-l'); r.scrollTop = 0; }")
    lake.add_match("2026gacmp_qm12", "q12", quiet_rows(), start_utc="2026-04-10T15:00:00+00:00")
    _build(lake)
    _ended_import(lake.lake.meta, ["2026gacmp_qm12"])
    page.wait_for_selector("a.match-btn[data-match='2026gacmp_qm12']")
    assert page.input_value("#f-event") == "2026gacmp"
    assert page.locator("a.match-btn").count() == 2


# --- other views ----------------------------------------------------------------------------


@pytest.fixture
def views(tmp_path: Path) -> Iterator[dict[str, Any]]:
    lake, _found = build_filter_lake(tmp_path / "lake", replay=True)
    server, url = _serve(lake)
    yield {"lake": lake, "url": url}
    _stop(server)


def _api_calls(page: Any) -> list[str]:
    calls: list[str] = []
    page.on("request", lambda r: calls.append(r.url) if "/api/" in r.url else None)
    return calls


def _count(calls: list[str], needle: str) -> int:
    return len([c for c in calls if needle in c])


def _wait_more(page: Any, calls: list[str], needle: str, before: int) -> None:
    for _ in range(60):
        if _count(calls, needle) > before:
            return
        page.wait_for_timeout(100)
    raise AssertionError(f"no new request for {needle}")


def test_anomalies_refresh_after_a_derive(page: Any, views: dict[str, Any]) -> None:
    page.add_init_script(FAST_POLL)
    calls = _api_calls(page)
    _open(page, views["url"], "#view=anomalies&robot=practice")
    page.wait_for_selector("#import-indicator[data-state]")
    page.wait_for_function("() => document.querySelector('#f-robot')?.value === 'practice'")
    page.wait_for_timeout(500)
    before = _count(calls, "/api/anomalies?")
    badge_before = _count(calls, "/api/anomalies/summary")
    _ended_import(views["lake"].meta, [])
    _wait_more(page, calls, "/api/anomalies?", before)
    after = [c for c in calls if "/api/anomalies?" in c][before:]
    assert after and all("robot=practice" in c for c in after)
    _wait_more(page, calls, "/api/anomalies/summary", badge_before)
    assert page.input_value("#f-robot") == "practice"


def test_history_refreshes_after_a_derive(page: Any, views: dict[str, Any]) -> None:
    page.add_init_script(FAST_POLL)
    calls = _api_calls(page)
    _open(page, views["url"], "#view=history&event=2026gadal")
    page.wait_for_selector("#import-indicator[data-state]")
    page.wait_for_timeout(500)
    before = _count(calls, "/api/trend?")
    _ended_import(views["lake"].meta, [])
    _wait_more(page, calls, "/api/trend?", before)
    after = [c for c in calls if "/api/trend?" in c][before:]
    assert after and all("event=2026gadal" in c for c in after)
    assert page.input_value("#f-event") == "2026gadal"


def test_no_refresh_without_a_derive(page: Any, views: dict[str, Any]) -> None:
    page.add_init_script(FAST_POLL)
    calls = _api_calls(page)
    _open(page, views["url"], "#view=history")
    page.wait_for_selector("#import-indicator[data-state]")
    page.wait_for_timeout(500)
    before = _count(calls, "/api/trend?")
    _ended_import(views["lake"].meta, [], derived=False)
    page.wait_for_timeout(1500)
    assert _count(calls, "/api/trend?") == before


def test_setup_rechecks_after_a_derive(page: Any, views: dict[str, Any]) -> None:
    page.add_init_script(FAST_POLL)
    calls = _api_calls(page)
    _open(page, views["url"], "#view=setup")
    page.wait_for_selector("#checks")
    page.wait_for_timeout(500)
    before = _count(calls, "/api/setup/checks")
    _ended_import(views["lake"].meta, [])
    _wait_more(page, calls, "/api/setup/checks", before)
