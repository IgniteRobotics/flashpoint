"""The Imports view in Chromium: activity, audit, groups, the panel's links, refresh in place.

Spec: import-status ("Imports view", "Activity list", "Audit table", "Files and sessions
outside the audit"), import-notices ("Import panel": "From the indicator"). Design:
import-status-view D-h. The page polls fast here (`__FP_ACTIVITY_POLL__`, test only).
"""

import shutil
import threading
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity, config
from flashpoint.lake.paths import LakePaths
from flashpoint.report.build import ReportBuilder
from flashpoint.report.export import export_static
from flashpoint.views.queries import HistoryQueries
from flashpoint.web.server import FlashpointServer
from tests.report.lake import MatchLake, quiet_rows
from tests.views.audit_lake import CANIVORE, AuditLake, sha
from tests.web.test_browser import Watch, _open, _stop

pytestmark = pytest.mark.browser
playwright = pytest.importorskip("playwright.sync_api")
FAST_POLL = "window.__FP_ACTIVITY_POLL__ = [200, 300];"
TBA_KEY = "tba-test-key-0123456789abcdef"


@dataclass
class Site:
    url: str
    lake: LakePaths
    newest: str  # the newest import's id: the GADAL Q11 quarantine


def _import(meta: Path, files: dict[str, str], outcome: str = "ok") -> str:
    """One manual ingest with its derive and Replay build; `files`: name -> result."""
    root = activity.Run(meta, "ingest", environ={}, alive=False)
    root.start(files=len(files), skipped=0)
    for name, result in files.items():
        reason = "empty-file" if result == "quarantined" else None
        match = "2026gacmp_qm7" if "GACMP_Q7" in name else None
        root.event("file", name=name, sha256=sha(name), type="hoot", result=result,
                   reason=reason, warnings=[], match=match)  # fmt: skip
    for step in ("derive", "report"):
        child = activity.Run(meta, step, environ=root.child_env({}), alive=False)
        child.start()
        child.end("ok", **({"matches": ["2026gacmp_qm7"]} if step == "report" else {}))
    root.end(outcome, counts={})
    return root.id


def _build(tmp_path: Path) -> tuple[LakePaths, str]:
    build = AuditLake(tmp_path / "lake")
    build.match("2025gadal_qm30", start="2025-03-07T21:37:00+00:00")
    build.match("2026gadal_qm11", start="2026-03-06T17:53:00+00:00")
    build.quarantined("GADAL_Q11_6E9415C3394C485320202050101C18FF_2026-03-06_17-52-51.hoot")
    build.match("2026gacmp_qm7", start="2026-04-09T21:51:00+00:00",
                unmapped=((CANIVORE, "TalonFX", 42),))  # fmt: skip
    build.match("2026gacmp_qm12", start="2026-04-09T23:00:00+00:00", inventory="absent")
    build.schedule("2026gacmp", [7, 9, 12])
    build.match("", start="2026-02-20T18:30:00+00:00")
    build.quarantined("bench-test.hoot")
    lake = build.done()
    for i in range(3):
        _import(lake.meta, {f"clean-{i}.hoot": "success"})
    newest = _import(
        lake.meta,
        {"GADAL_Q11_6E9415C3394C485320202050101C18FF_2026-03-06_17-52-51.hoot": "quarantined",
         "FRC_20260409_215113_GACMP_Q7.wpilog": "success"},
        outcome="problems",
    )  # fmt: skip
    return lake, newest


@pytest.fixture
def site(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Site]:
    monkeypatch.delenv(activity.PARENT_ENV, raising=False)
    monkeypatch.delenv(activity.TRIGGER_ENV, raising=False)
    lake, newest = _build(tmp_path)
    config_dir = tmp_path / "cfg"
    shutil.copytree(config.config_root(), config_dir)
    path = config_dir / "acquire.toml"
    path.write_text(path.read_text() + f'tba_key = "{TBA_KEY}"\n')
    monkeypatch.delenv("FLASHPOINT_TBA_KEY", raising=False)
    server = FlashpointServer(("127.0.0.1", 0), lake, HistoryQueries(lake))
    server.config_dir = config_dir
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield Site(f"http://127.0.0.1:{server.server_address[1]}/", lake, newest)
    _stop(server)


def _imports(page: Any, url: str, fragment: str = "#view=imports") -> Watch:
    page.add_init_script(FAST_POLL)
    watch = _open(page, url, fragment)
    page.wait_for_selector("#imports-audit [data-event]")
    page.wait_for_selector("#imports-activity [data-import], #imports-activity .empty")
    return watch


def _light(page: Any, key: str, group: str) -> Any:
    return page.locator(f"tr[data-match='{key}'] [data-light='{group}']")


# --- the view ------------------------------------------------------------------------------


def test_in_the_navigation(page: Any, site: Site) -> None:
    watch = _imports(page, site.url)
    tab = page.locator("nav.tabs a[data-view='imports']")
    assert tab.inner_text() == "IMPORTS"
    assert tab.get_attribute("aria-current") == "page"
    assert watch.clean(), watch


def test_not_in_a_static_export(page: Any, tmp_path: Path) -> None:
    lake = MatchLake(tmp_path / "lake")
    lake.add_match("2026gacmp_qm7", "q7", quiet_rows())
    builder = ReportBuilder(lake.write_meta(), config.config_root())
    try:
        builder.build()
    finally:
        builder.close()
    out = tmp_path / "export"
    export_static(lake.lake, out)
    page.goto((out / "index.html").as_uri())
    page.wait_for_selector(".app-header")
    assert page.locator("nav.tabs a[data-view='imports']").count() == 0
    assert page.locator("nav.tabs a[data-view='replay']").count() == 1


def test_audit_table(page: Any, site: Site) -> None:
    watch = _imports(page, site.url)
    events = page.eval_on_selector_all(
        "#imports-audit [data-event]", "s => s.map(e => e.dataset.event)"
    )
    assert events == ["2026gacmp", "2026gadal", "2025gadal"]  # newest first
    gacmp = page.locator("[data-event='2026gacmp']")
    assert gacmp.get_attribute("data-open") == "true"  # the newest is expanded
    assert page.locator("[data-event='2026gadal']").get_attribute("data-open") == "false"
    rows = page.eval_on_selector_all(
        "[data-event='2026gacmp'] tr[data-match]", "rs => rs.map(r => r.dataset.match)"
    )
    assert rows == ["2026gacmp_qm7", "2026gacmp_qm9", "2026gacmp_qm12"]
    missing = page.locator("tr[data-match='2026gacmp_qm9']")
    assert missing.get_attribute("data-missing") == "true"
    assert _light(page, "2026gacmp_qm7", "Identity").get_attribute("data-level") == "info"
    assert _light(page, "2026gacmp_qm9", "Logs").get_attribute("data-level") == "warning"
    warning = gacmp.locator(".audit-warning")
    assert "2026-comp" in warning.inner_text() and "1 device" in warning.inner_text()
    assert "The Blue Alliance" in gacmp.locator(".audit-schedule").inner_text()
    counts = gacmp.locator(".audit-counts").inner_text()
    assert "1 warning" in counts and "2 info" in counts
    replay = page.locator("tr[data-match='2026gacmp_qm7'] a[data-replay]")
    assert replay.get_attribute("href").endswith("view=replay&m=2026gacmp_qm7")
    assert watch.clean(), watch


def test_row_expands_to_its_checks(page: Any, site: Site) -> None:
    watch = _imports(page, site.url)
    page.click("[data-event='2026gadal'] .audit-event__toggle")
    page.click("tr[data-match='2026gadal_qm11'] button[data-expand-match]")
    detail = page.locator("tr.audit-detail[data-for='2026gadal_qm11']")
    assert detail.is_visible()
    text = detail.inner_text()
    assert "empty-file" in text and "0 bytes" in text
    button = page.locator("tr[data-match='2026gadal_qm11'] button[data-expand-match]")
    assert button.get_attribute("aria-expanded") == "true"
    assert watch.clean(), watch


def test_event_filter(page: Any, site: Site) -> None:
    watch = _imports(page, site.url)
    page.select_option("#f-event", "2026gacmp")
    page.wait_for_function(
        "() => [...document.querySelectorAll('#imports-audit [data-event]')]"
        ".map(e => e.dataset.event).join() === '2026gacmp'"
    )
    history = page.locator("nav.tabs a[data-view='history']").get_attribute("href")
    assert "event=2026gacmp" in history
    page.click("nav.tabs a[data-view='history']")
    page.wait_for_selector("#f-event")
    assert page.input_value("#f-event") == "2026gacmp"
    assert watch.clean(), watch


def test_groups_outside_the_audit(page: Any, site: Site) -> None:
    watch = _imports(page, site.url)
    outside = page.locator("#imports-outside")
    assert "1" in outside.locator("summary").inner_text()
    assert outside.get_attribute("open") is None  # collapsed by default
    outside.locator("summary").click()
    assert "bench-test.hoot" in outside.inner_text()
    sessions = page.locator("#imports-sessions")
    sessions.locator("summary").click()
    assert "2026-02-20" in sessions.inner_text()
    assert watch.clean(), watch


# --- activity ------------------------------------------------------------------------------


def test_quarantine_in_the_list(page: Any, site: Site) -> None:
    watch = _imports(page, site.url)
    items = page.eval_on_selector_all("[data-import]", "is => is.map(i => i.dataset.import)")
    assert items[0] == site.newest and len(items) == 4
    item = page.locator(f"[data-import='{site.newest}']")
    assert "PROBLEMS" in item.inner_text().upper()
    item.locator("button[data-expand-import]").click()
    detail = item.locator(".import-detail")
    text = detail.inner_text()
    assert "GADAL_Q11_" in text and "empty-file" in text and "quarantined" in text.lower()
    for step in ("ingest", "derive", "report"):
        assert step in text.lower()
    assert watch.clean(), watch


def test_problems_only(page: Any, site: Site) -> None:
    watch = _imports(page, site.url)
    page.check("#imports-problems")
    page.wait_for_function("() => document.querySelectorAll('[data-import]').length === 1")
    assert page.locator(f"[data-import='{site.newest}']").count() == 1
    assert "imports-problems" not in (page.evaluate("location.hash") or "")  # this view only
    assert watch.clean(), watch


def test_old_lake(page: Any, tmp_path: Path) -> None:
    build = AuditLake(tmp_path / "lake")
    build.match("2026gacmp_qm7")
    lake = build.done()
    server = FlashpointServer(("127.0.0.1", 0), lake, HistoryQueries(lake))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}/"
        watch = _imports(page, url)
        assert "No imports recorded yet" in page.inner_text("#imports-activity")
        assert page.locator("tr[data-match='2026gacmp_qm7']").count() == 1
        assert watch.clean(), watch
    finally:
        _stop(server)


def test_from_the_indicator(page: Any, site: Site) -> None:
    page.add_init_script(FAST_POLL)
    watch = _open(page, site.url, "#view=history")
    page.click("#import-indicator")
    page.wait_for_selector("#import-panel a#import-panel-imports")
    page.click(f"#import-panel a[data-import-link='{site.newest}']")
    page.wait_for_selector(f"[data-import='{site.newest}'] .import-detail")
    assert page.locator("nav.tabs a[data-view='imports']").get_attribute("aria-current") == "page"
    button = page.locator(f"[data-import='{site.newest}'] button[data-expand-import]")
    assert button.get_attribute("aria-expanded") == "true"
    assert watch.clean(), watch


def test_link_to_a_match_row(page: Any, site: Site) -> None:
    watch = _imports(page, site.url, "#view=imports&event=2026gadal&match=2026gadal_qm11")
    page.wait_for_selector("tr.audit-detail[data-for='2026gadal_qm11']")
    assert page.locator("[data-event='2026gadal']").get_attribute("data-open") == "true"
    assert watch.clean(), watch


def test_keyboard_and_screen_reader(page: Any, site: Site) -> None:
    watch = _imports(page, site.url)
    light = _light(page, "2026gacmp_qm7", "Identity")
    assert light.get_attribute("aria-label") == "Identity: info"
    assert light.get_attribute("title") == "Identity: info"
    expand = page.locator("tr[data-match='2026gacmp_qm7'] button[data-expand-match]")
    expand.focus()
    page.keyboard.press("Tab")
    focused = page.evaluate("document.activeElement.dataset.replay !== undefined")
    assert focused, "the Replay link follows the row's expand control"
    expand.focus()
    page.keyboard.press("Enter")
    assert expand.get_attribute("aria-expanded") == "true"
    assert watch.clean(), watch


def test_refresh_after_a_derive(page: Any, site: Site) -> None:
    watch = _imports(page, site.url)
    assert page.locator("tr[data-match='2026gacmp_qm12']").count() == 1
    build = AuditLake(site.lake.root)  # the same lake: add a match, export again
    build.match("2026gacmp_qm40", start="2026-04-10T15:00:00+00:00")
    build.done()
    newer = _import(site.lake.meta, {"GACMP_Q40_rio_2026-04-10_15-00-00.hoot": "success"})
    page.wait_for_selector("tr[data-match='2026gacmp_qm40']", timeout=5000)
    page.wait_for_selector(f"[data-import='{newer}']", timeout=5000)
    assert watch.clean(), watch
