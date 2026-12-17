"""The import indicator, its panel, finish notices and desktop notifications in Chromium.

Spec: import-notices ("Import indicator", "Import panel", "Finish notices", "Desktop
notifications"). The page polls fast here (`__FP_ACTIVITY_POLL__`, test only).
"""

import threading
from collections import namedtuple
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from flashpoint import activity, config
from flashpoint.lake.ledger import Ledger
from flashpoint.lake.paths import LakePaths
from flashpoint.report.build import ReportBuilder
from flashpoint.report.export import export_static
from flashpoint.views.queries import HistoryQueries
from flashpoint.web.activity import ActivityService
from flashpoint.web.server import FlashpointServer
from tests.report.lake import MatchLake, quiet_rows
from tests.setup.test_fixes import fake_registry
from tests.web.test_browser import Watch, _open, _stop, _watch

pytestmark = pytest.mark.browser
playwright = pytest.importorskip("playwright.sync_api")
GB = 1024**3
FAST_POLL = "window.__FP_ACTIVITY_POLL__ = [200, 300];"
HIDE = """
window.__setHidden = (hidden) => {
  Object.defineProperty(document, 'visibilityState',
    { configurable: true, get: () => (hidden ? 'hidden' : 'visible') });
  Object.defineProperty(document, 'hidden', { configurable: true, get: () => hidden });
  document.dispatchEvent(new Event('visibilitychange'));
};
"""
NOTIFICATIONS = """
window.__notes = [];
class FakeNotification {
  constructor(title, options) {
    this.title = title;
    this.options = options || {};
    this.onclick = null;
    window.__notes.push({ title, body: this.options.body || '', tag: this.options.tag || '' });
    window.__lastNote = this;
  }
  close() {}
}
FakeNotification.permission = 'granted';
FakeNotification.requestPermission = async () => 'granted';
window.Notification = FakeNotification;
"""


DiskUsage = namedtuple("DiskUsage", "total used free")


class Usage:
    def __init__(self, free: int) -> None:
        self.free = free

    def __call__(self, _path: Any) -> DiskUsage:
        return DiskUsage(500 * GB, 500 * GB - self.free, self.free)


@dataclass
class Site:
    url: str
    lake: LakePaths
    server: FlashpointServer
    tmp: Path
    disk: Usage

    def owlet_missing(self) -> None:
        """The lake holds C19 hoots and no owlet is downloaded."""
        ledger = Ledger(self.lake.ledger)
        try:
            ledger.execute(
                "INSERT OR REPLACE INTO hoot_logs (log_id, bus, compliancy) VALUES (?, ?, ?)",
                ("h" * 64, "rio", 19),
            )
        finally:
            ledger.close()
        self.server.activity = ActivityService(
            self.lake, self.tmp / "cfg", cache_root=self.tmp / "empty-cache",
            registry=fake_registry(self.tmp), disk_usage=self.disk,
        )  # fmt: skip


def _site(tmp_path: Path, free: int = 100 * GB) -> Site:
    lake = MatchLake(tmp_path / "lake")
    lake.add_match("2026gacmp_qm7", "q7", quiet_rows())
    builder = ReportBuilder(lake.write_meta(), config.config_root())
    try:
        builder.build()
    finally:
        builder.close()
    registry = fake_registry(tmp_path)
    registry(tmp_path / "cache").binary_for(19, download=True)
    server = FlashpointServer(("127.0.0.1", 0), lake.lake, HistoryQueries(lake.lake))
    disk = Usage(free)
    server.activity = ActivityService(
        lake.lake, config.config_root(), cache_root=tmp_path / "cache", registry=registry,
        disk_usage=disk,
    )  # fmt: skip
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return Site(f"http://127.0.0.1:{server.server_address[1]}/", lake.lake, server, tmp_path, disk)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv(activity.PARENT_ENV, raising=False)
    monkeypatch.delenv(activity.TRIGGER_ENV, raising=False)
    monkeypatch.setenv("FLASHPOINT_CACHE", str(tmp_path / "setup-cache"))


@pytest.fixture
def site(tmp_path: Path) -> Iterator[Site]:
    s = _site(tmp_path)
    yield s
    _stop(s.server)


def _page(page: Any, site: Site, fragment: str = "#view=replay&m=2026gacmp_qm7",
          *scripts: str) -> Watch:  # fmt: skip
    page.add_init_script(FAST_POLL)
    page.add_init_script(HIDE)
    for script in scripts:
        page.add_init_script(script)
    watch = _open(page, site.url, fragment)
    page.wait_for_selector("#import-indicator[data-state]")
    return watch


# --- journal helpers ------------------------------------------------------------------------


def _run(lake: LakePaths, step: str, parent: activity.Run | None = None,
         now: Callable[[], datetime] | None = None) -> activity.Run:  # fmt: skip
    environ = parent.child_env({}) if parent else {}
    kwargs: dict[str, Any] = {"now": now} if now else {}
    return activity.Run(lake.meta, step, environ=environ, alive=False, **kwargs)


def _file(run: activity.Run, name: str, result: str = "success", reason: str | None = None,
          ) -> None:  # fmt: skip
    run.event("file", name=name, sha256="a" * 64, type="wpilog", result=result, reason=reason,
              warnings=[], match=None)  # fmt: skip


def _import(lake: LakePaths, matches: list[str] | None = None, problem: bool = False,
            derive_error: str | None = None) -> activity.Run:  # fmt: skip
    root = _run(lake, "ingest")
    root.start(files=2 if problem else 1, skipped=0)
    _file(root, "FRC_20260409_215113_GACMP_Q7.wpilog")
    if problem:
        _file(root, "GADAL_Q11_rio.hoot", "quarantined", "empty-file")
    derive = _run(lake, "derive", root)
    derive.start()
    if derive_error:
        derive.end("failed", error=derive_error)
        root.end("failed", counts={})
        return root
    derive.end("ok", sessions=1)
    report = _run(lake, "report", root)
    report.start()
    report.end("ok", matches=matches if matches is not None else ["2026gacmp_qm7"])
    root.end("problems" if problem else "ok", counts={})
    return root


def _state(page: Any) -> str:
    return str(page.get_attribute("#import-indicator", "data-state"))


# --- indicator ------------------------------------------------------------------------------


def test_busy_while_importing(page: Any, site: Site) -> None:
    watch = _page(page, site)
    assert _state(page) == "idle" and "No imports yet" in page.inner_text("#import-indicator")
    root = _run(site.lake, "ingest")
    root.start(files=3, skipped=0)
    _file(root, "a.wpilog")
    page.wait_for_selector("#import-indicator[data-state='busy']")
    page.wait_for_function(
        "() => document.querySelector('#import-indicator').textContent.includes('1 of 3')"
    )
    assert "Importing" in page.inner_text("#import-indicator")
    report = _run(site.lake, "report", root)
    report.start()
    page.wait_for_function(
        "() => document.querySelector('#import-indicator').textContent.includes('Building Replay')"
    )
    report.end("ok", matches=["2026gacmp_qm7"])
    root.end("ok", counts={})
    page.wait_for_selector("#import-indicator[data-state='idle']")
    assert page.inner_text("#import-indicator").startswith("Last import")
    assert watch.clean(), watch


def test_setup_rebuild_is_named(page: Any, site: Site) -> None:
    _page(page, site)
    run = activity.Run(site.lake.meta, "derive", environ={activity.TRIGGER_ENV: "setup"},
                       alive=False)  # fmt: skip
    run.start()
    page.wait_for_selector("#import-indicator[data-state='busy']")
    page.wait_for_function(
        "() => document.querySelector('#import-indicator').textContent"
        ".includes('Deriving (robot file saved)')"
    )
    run.end("ok", sessions=1)


def test_problem_beats_idle(page: Any, site: Site) -> None:
    site.owlet_missing()
    watch = _page(page, site)
    page.wait_for_selector("#import-indicator[data-state='problem']")
    assert "owlet" in page.inner_text("#import-indicator").lower()
    assert watch.clean(), watch


def test_busy_beats_a_warning(page: Any, site: Site) -> None:
    site.disk.free = 3 * GB
    _page(page, site)
    page.wait_for_selector("#import-indicator[data-state='warning']")
    assert "3.0 GB" in page.inner_text("#import-indicator")
    root = _run(site.lake, "ingest")
    root.start(files=1, skipped=0)
    page.wait_for_selector("#import-indicator[data-state='busy']")
    root.end("ok", counts={})
    page.wait_for_selector("#import-indicator[data-state='warning']")


def test_interrupted_import_is_a_warning(page: Any, site: Site) -> None:
    then = datetime.now(UTC) - timedelta(minutes=3)
    run = _run(site.lake, "ingest", now=lambda: then)
    run.start(files=3, skipped=0)
    _page(page, site)
    page.wait_for_selector("#import-indicator[data-state='warning']")
    assert "Import interrupted" in page.inner_text("#import-indicator")


def test_static_export_has_no_indicator(page: Any, site: Site, tmp_path: Path) -> None:
    out = tmp_path / "export"
    export_static(site.lake, out)
    requests: list[str] = []
    page.on("request", lambda r: requests.append(r.url))
    page.add_init_script(FAST_POLL)
    watch = _watch(page)
    page.goto((out / "index.html").as_uri() + "#view=replay")
    page.wait_for_selector(".app-header")
    page.wait_for_timeout(1000)
    assert page.locator("#import-indicator").count() == 0
    assert not [u for u in requests if "activity" in u]
    assert watch.clean(), watch


# --- panel ----------------------------------------------------------------------------------


def _open_panel(page: Any) -> None:
    page.click("#import-indicator")
    page.wait_for_selector("#import-panel:not([hidden])")


def test_quarantine_in_the_panel(page: Any, site: Site) -> None:
    root = _import(site.lake, problem=True)
    watch = _page(page, site, "#view=setup")
    _open_panel(page)
    item = page.locator(f".import-item[data-id='{root.id}']")
    text = item.inner_text()
    assert "GADAL_Q11_rio.hoot" in text and "empty-file" in text
    link = item.locator("a.import-match")
    assert link.inner_text() == "Q7" and "m=2026gacmp_qm7" in (link.get_attribute("href") or "")
    link.click()
    page.wait_for_function("() => location.hash.includes('view=replay')")
    page.wait_for_selector("a.match-btn[data-match='2026gacmp_qm7'][aria-current='page']")
    assert watch.clean(), watch


def test_owlet_fix_opens_setup(page: Any, site: Site) -> None:
    site.owlet_missing()
    _page(page, site)
    page.wait_for_selector("#import-indicator[data-state='problem']")
    _open_panel(page)
    page.click(".import-warning[data-id='owlet'] a.import-fix")
    page.wait_for_function("() => location.hash.includes('view=setup')")
    check = page.locator("[data-check^='owlet:']").first
    check.wait_for()
    box = check.bounding_box()
    height = page.evaluate("() => window.innerHeight")
    assert box is not None and 0 <= box["y"] < height


def test_panel_keyboard(page: Any, site: Site) -> None:
    _import(site.lake)
    _page(page, site)
    page.focus("#import-indicator")
    page.keyboard.press("Enter")
    page.wait_for_selector("#import-panel:not([hidden])")
    assert page.get_attribute("#import-indicator", "aria-expanded") == "true"
    page.keyboard.press("Escape")
    page.wait_for_selector("#import-panel", state="hidden")
    assert page.evaluate("() => document.activeElement.id") == "import-indicator"
    _open_panel(page)
    page.mouse.click(5, 400)  # outside
    page.wait_for_selector("#import-panel", state="hidden")


def test_panel_lists_ten_imports(page: Any, site: Site) -> None:
    for _ in range(12):
        _import(site.lake)
    _page(page, site)
    _open_panel(page)
    assert page.locator(".import-item").count() == 10


# --- notices --------------------------------------------------------------------------------


def test_clean_import_notice_fades(page: Any, site: Site) -> None:
    watch = _page(page, site)
    _import(site.lake)
    notice = page.wait_for_selector(".import-notice")
    assert notice.get_attribute("data-level") == "ok"
    assert "Q7" in notice.inner_text() and "1 file" in notice.inner_text()
    assert "m=2026gacmp_qm7" in (page.get_attribute(".import-notice a", "href") or "")
    page.mouse.move(5, 5)
    page.wait_for_selector(".import-notice", state="detached", timeout=14_000)
    assert watch.clean(), watch


def test_problem_notice_stays(page: Any, site: Site) -> None:
    _page(page, site)
    _import(site.lake, problem=True)
    notice = page.wait_for_selector(".import-notice")
    assert notice.get_attribute("data-level") == "warn"
    assert "GADAL_Q11_rio.hoot" in notice.inner_text() and "empty-file" in notice.inner_text()
    page.wait_for_timeout(11_000)
    assert page.locator(".import-notice").count() == 1
    page.click(".import-notice .import-notice__dismiss")
    page.wait_for_selector(".import-notice", state="detached")


def test_failed_derive_notice(page: Any, site: Site) -> None:
    _page(page, site)
    _import(site.lake, derive_error="robot configuration error: bogus_key")
    notice = page.wait_for_selector(".import-notice")
    assert notice.get_attribute("data-level") == "fault"
    text = notice.inner_text()
    assert "derive failed" in text.lower() and "flashpoint derive --report" in text


def test_only_skipped_files_make_no_notice(page: Any, site: Site) -> None:
    _page(page, site)
    run = _run(site.lake, "ingest")
    run.start(files=0, skipped=3)
    run.end("ok", counts={"skipped": 3})
    page.wait_for_selector("#import-indicator[data-state='idle']")
    page.wait_for_timeout(1500)
    assert page.locator(".import-notice").count() == 0


def test_imports_before_the_page_opened_make_no_notice(page: Any, site: Site) -> None:
    root = _import(site.lake, problem=True)
    _page(page, site)
    page.wait_for_timeout(1500)
    assert page.locator(".import-notice").count() == 0
    _open_panel(page)
    assert page.locator(f".import-item[data-id='{root.id}']").count() == 1


def test_at_most_three_notices(page: Any, site: Site) -> None:
    _page(page, site)
    for _ in range(5):
        _import(site.lake, problem=True)
    page.wait_for_function("() => document.querySelectorAll('.import-notice').length === 3")
    page.wait_for_timeout(1000)
    assert page.locator(".import-notice").count() == 3


def test_hovered_notice_stays(page: Any, site: Site) -> None:
    _page(page, site)
    _import(site.lake)
    page.wait_for_selector(".import-notice")
    page.hover(".import-notice")
    page.wait_for_timeout(11_000)
    assert page.locator(".import-notice").count() == 1
    page.mouse.move(5, 5)
    page.wait_for_selector(".import-notice", state="detached", timeout=14_000)


# --- desktop notifications ------------------------------------------------------------------


def _enable_notifications(page: Any) -> None:
    _open_panel(page)
    page.check("#import-notify")
    page.keyboard.press("Escape")


def test_hidden_tab_gets_one_notification(page: Any, site: Site) -> None:
    _page(page, site, "#view=setup", NOTIFICATIONS)
    _enable_notifications(page)
    page.evaluate("() => __setHidden(true)")
    root = _import(site.lake)
    page.wait_for_function("() => window.__notes.length === 1")
    (note,) = page.evaluate("() => window.__notes")
    assert note["tag"] == root.id and "Q7" in (note["title"] + note["body"])
    page.wait_for_timeout(1000)
    assert page.evaluate("() => window.__notes.length") == 1
    page.evaluate("() => { __setHidden(false); window.__lastNote.onclick(); }")
    page.wait_for_function("() => location.hash.includes('m=2026gacmp_qm7')")


def test_visible_page_sends_none(page: Any, site: Site) -> None:
    _page(page, site, "#view=replay&m=2026gacmp_qm7", NOTIFICATIONS)
    _enable_notifications(page)
    _import(site.lake)
    page.wait_for_selector(".import-notice")
    assert page.evaluate("() => window.__notes.length") == 0


def test_setting_is_remembered(page: Any, site: Site) -> None:
    _page(page, site, "#view=replay&m=2026gacmp_qm7", NOTIFICATIONS)
    _open_panel(page)
    assert not page.is_checked("#import-notify")
    page.check("#import-notify")
    page.reload()
    page.wait_for_selector("#import-indicator[data-state]")
    _open_panel(page)
    assert page.is_checked("#import-notify")


def test_not_offered_on_the_pit_network(page: Any, site: Site) -> None:
    insecure = "Object.defineProperty(window, 'isSecureContext', { get: () => false });"
    _page(page, site, "#view=replay&m=2026gacmp_qm7", NOTIFICATIONS, insecure)
    _open_panel(page)
    assert page.is_disabled("#import-notify")
    assert "laptop running" in page.inner_text("#import-notify-reason")


def test_storage_that_throws(page: Any, site: Site) -> None:
    broken = (
        "Object.defineProperty(window, 'localStorage', { get: () => {"
        " throw new Error('blocked'); } });"
    )
    watch = _page(page, site, "#view=replay&m=2026gacmp_qm7", NOTIFICATIONS, broken)
    _open_panel(page)
    assert not page.is_checked("#import-notify")
    _import(site.lake)
    page.wait_for_selector(".import-notice")
    assert watch.clean(), watch


def test_two_hidden_tabs_send_one(page: Any, site: Site) -> None:
    other = page.context.new_page()
    try:
        for p in (page, other):
            _page(p, site, "#view=setup", NOTIFICATIONS)
        _enable_notifications(page)
        other.reload()
        other.wait_for_selector("#import-indicator[data-state]")
        for p in (page, other):
            p.evaluate("() => __setHidden(true)")
        _import(site.lake)
        page.wait_for_timeout(2500)
        sent = page.evaluate("() => window.__notes.length") + other.evaluate(
            "() => window.__notes.length"
        )
        assert sent == 1
    finally:
        other.close()
