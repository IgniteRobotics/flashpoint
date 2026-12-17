"""The Setup view in Chromium (specs: team-setup, config-editor)."""

import dataclasses
import platform
import shutil
import threading
import tomllib
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from flashpoint import config
from flashpoint.lake.paths import LakePaths
from flashpoint.semantics.robot_config import load_config_seasons, load_robot
from flashpoint.setup.checks import CheckContext, run_checks
from flashpoint.views.queries import HistoryQueries
from flashpoint.web.server import FlashpointServer
from tests.setup.test_fixes import fake_registry
from tests.web.test_browser import NetworkServer, Watch, _open, _stop

pytestmark = pytest.mark.browser
ROBOT = "robots/2026-comp.toml"


def _site(
    tmp_path: Path, lake: LakePaths, server_class: type[FlashpointServer] = FlashpointServer
) -> tuple[FlashpointServer, Path]:
    root = tmp_path / "cfg"
    shutil.copytree(config.config_root(), root)
    server = server_class(("127.0.0.1", 0), lake, HistoryQueries(lake))
    server.config_dir = root
    server.check_context = lambda: CheckContext(
        root, lake, tmp_path / "cache", system="Darwin", season=2026,
        registry=fake_registry(tmp_path),
        find_advantagescope=lambda r: (None, "not found"),
    )  # fmt: skip
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, root


@pytest.fixture
def site(tmp_path: Path) -> Iterator[dict[str, Any]]:
    server, root = _site(tmp_path, LakePaths(tmp_path / "lake"))
    yield {"url": f"http://127.0.0.1:{server.server_address[1]}/", "root": root}
    _stop(server)


@pytest.fixture
def shared(tmp_path: Path) -> Iterator[dict[str, Any]]:
    server, root = _site(tmp_path, LakePaths(tmp_path / "lake"), NetworkServer)
    yield {"url": f"http://127.0.0.1:{server.server_address[1]}/", "root": root}
    _stop(server)


def _setup(page: Any, url: str, tab: str = "checks") -> Watch:
    watch = _open(page, url, f"#view=setup&tab={tab}")
    ready = {"checks": "#checks .check", "config": "[data-robot='2026-comp']",
             "draft": "#draft-session, #draft-none"}  # fmt: skip
    page.wait_for_selector(ready[tab])
    return watch


def _slot_input(page: Any, slot: str, field: str) -> Any:
    return page.locator(f"#robot-2026-comp-slots tr[data-row='{slot}'] input[data-field='{field}']")


def test_missing_owlet_fix(page: Any, site: dict[str, Any]) -> None:
    watch = _setup(page, site["url"])
    row = page.locator("[data-check='owlet:C19']")
    assert row.get_attribute("data-status") == "warning"
    row.locator("[data-fix='owlet']").click()
    page.wait_for_selector("[data-check='owlet:C19'][data-status='ok']")
    assert "downloaded and verified" in page.inner_text("#msg-checks")
    assert page.locator("#writable").is_visible()
    assert watch.clean(), watch


def test_read_only_when_shared(page: Any, shared: dict[str, Any]) -> None:
    watch = _setup(page, shared["url"])
    assert page.locator("#read-only").is_visible()
    assert page.locator("[data-fix]").count() == 0
    assert page.locator("code[data-command='owlet:C19']").is_visible()
    page.click("#setup-tab-config")
    page.wait_for_selector("[data-robot='2026-comp']")
    assert page.locator("[id^='save-']").count() == 0
    assert page.locator("#robot-2026-comp-slots input").count() == 0  # values shown as text
    assert "drive-fl" in page.inner_text("#robot-2026-comp-slots")
    assert watch.clean(), watch


def test_valid_slot_edit(page: Any, site: dict[str, Any]) -> None:
    before = (site["root"] / ROBOT).read_text()
    watch = _setup(page, site["url"], "config")
    _slot_input(page, "drive-fl", "can_id").fill("19")
    page.click("#save-robot-2026-comp")
    page.wait_for_selector("#msg-robot-2026-comp[role='status']")
    message = page.inner_text("#msg-robot-2026-comp")
    assert "Saved robots/2026-comp.toml" in message and "flashpoint derive" in message
    after = (site["root"] / ROBOT).read_text()
    assert after == before.replace("can_id = 11\n", "can_id = 19\n", 1)
    assert len(list((site["root"] / ".backups" / ROBOT).iterdir())) == 1
    assert _slot_input(page, "drive-fl", "can_id").input_value() == "19"  # reloaded
    assert watch.clean(), watch


def test_duplicate_slot_refused(page: Any, site: dict[str, Any]) -> None:
    before = (site["root"] / ROBOT).read_bytes()
    watch = _setup(page, site["url"], "config")
    _slot_input(page, "steer-fl", "can_id").fill("11")
    page.click("#save-robot-2026-comp")
    page.wait_for_selector("#msg-robot-2026-comp[role='alert']")
    message = page.inner_text("#msg-robot-2026-comp")
    assert "drive-fl" in message and "steer-fl" in message and "Not saved" in message
    assert (site["root"] / ROBOT).read_bytes() == before
    assert _slot_input(page, "steer-fl", "can_id").input_value() == "11"  # the edit is kept
    # Chromium logs the refused request (400) itself; nothing else may appear.
    assert not watch.dialogs and not watch.remote
    assert all("status of 400" in e for e in watch.errors), watch


def test_keyboard_reaches_the_save(page: Any, site: dict[str, Any]) -> None:
    watch = _setup(page, site["url"], "config")
    page.focus("#setup-tab-config")
    for _ in range(600):  # past 2025-comp's tables, which come first
        page.keyboard.press("Tab")
        if page.evaluate("() => document.activeElement.id") == "save-robot-2026-comp":
            break
    else:
        pytest.fail("Tab never reached the robot's SAVE button")
    page.keyboard.press("Shift+Tab")
    page.keyboard.press("Tab")
    page.keyboard.press("Enter")  # saving unchanged content is allowed and kept as a backup
    page.wait_for_selector("#msg-robot-2026-comp[role='status']")
    assert watch.clean(), watch


def test_threshold_edit_names_its_command(page: Any, site: dict[str, Any]) -> None:
    watch = _setup(page, site["url"], "config")
    page.fill("[data-file='report.toml'] input[data-key='thresholds.temp_warn_c']", "60")
    page.click("#save-thr-report")
    page.wait_for_selector("#msg-thr-report[role='status']")
    assert "flashpoint report" in page.inner_text("#msg-thr-report")
    with (site["root"] / "report.toml").open("rb") as f:
        assert tomllib.load(f)["thresholds"]["temp_warn_c"] == 60
    assert watch.clean(), watch


@pytest.mark.corpus
def test_draft_from_q7_and_save(
    page: Any, derived_corpus_lake: LakePaths, tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:  # fmt: skip
    server, root = _site(tmp_path, derived_corpus_lake)
    url = f"http://127.0.0.1:{server.server_address[1]}/"
    try:
        watch = _setup(page, url, "draft")
        q7 = page.locator("#draft-session option", has_text="2026gacmp_qm7").get_attribute("value")
        page.select_option("#draft-session", q7)
        page.click("#draft-go")
        page.wait_for_selector("#draft-slots tbody tr")
        assert "22 devices" in page.inner_text("#draft-summary")
        assert page.input_value("#draft-id") == "2026-practice"  # 2026-comp is taken
        page.click("#draft-slots tbody tr:first-child button[aria-label^='Remove']")
        assert page.locator("#draft-slots tbody tr").count() == 21
        # Subsystem and role may stay empty: such slots are marked unnamed, and the draft saves.
        assert page.locator("#draft-slots tbody tr[data-unnamed]").count() == 21
        assert "UNNAMED" in page.inner_text("#draft-slots tbody tr:first-child")
        page.click("#draft-save")
        page.wait_for_selector("#msg-draft[role='status']")
        assert "robots/2026-practice.toml" in page.inner_text("#msg-draft")
        assert watch.clean(), watch
    finally:
        _stop(server)
    robot = load_robot(root / "robots" / "2026-practice.toml", load_config_seasons(root))
    assert len(robot.slots) == 21 and robot.project == "Robot-2026"
    ctx = CheckContext(root, derived_corpus_lake, tmp_path / "cache", season=2026)
    check = next(r for r in run_checks(ctx) if r.id == "file:robots/2026-practice.toml")
    assert check.status == "ok"  # doctor loads it


def test_refused_threshold_keeps_the_edit(page: Any, site: dict[str, Any]) -> None:
    watch = _setup(page, site["url"], "config")
    field = "[data-file='report.toml'] input[data-key='thresholds.dropout_warn_s']"
    page.fill(field, "0.01")
    page.click("#save-thr-report")
    page.wait_for_selector("#msg-thr-report[role='alert']")
    assert "dropout_warn_s" in page.inner_text("#msg-thr-report")
    assert page.input_value(field) == "0.01"
    assert not (site["root"] / "report.toml").exists()  # still the bundled default
    assert not watch.dialogs and not watch.remote
    assert all("status of 400" in e for e in watch.errors), watch


# --- backup overdue badge (spec: backup-status) ---------------------------------------------


def _backup_site(tmp_path: Path, log_seen: str) -> Iterator[str]:
    from flashpoint.lake.ledger import Ledger

    lake = LakePaths(tmp_path / "lake")
    lake.ensure()
    ledger = Ledger(lake.ledger)
    try:
        ledger.register("c" * 64, "wpilog", 1, lake.raw / "c")
        ledger.execute("UPDATE files SET first_seen = ?", (log_seen,))
    finally:
        ledger.close()
    server, root = _site(tmp_path, lake)
    acquire = root / "acquire.toml"
    acquire.write_text(
        acquire.read_text(encoding="utf-8") + '\n[backup]\nremote = "gdrive:flashpoint"\n',
        encoding="utf-8",
    )
    # rclone is installed (backup-status: without it a configured backup is a warning).
    context = server.check_context
    server.check_context = lambda: dataclasses.replace(context(), which=lambda n: f"/bin/{n}")
    yield f"http://127.0.0.1:{server.server_address[1]}/"
    _stop(server)


@pytest.fixture
def overdue_site(tmp_path: Path) -> Iterator[str]:
    yield from _backup_site(tmp_path, "2026-01-01T00:00:00+00:00")  # never backed up since


@pytest.fixture
def fresh_site(tmp_path: Path) -> Iterator[str]:
    import datetime as dt

    yield from _backup_site(tmp_path, dt.datetime.now(dt.UTC).isoformat(timespec="seconds"))


def test_overdue_backup_badge_on_every_view(page: Any, overdue_site: str) -> None:
    for view in ("setup", "history", "anomalies", "replay"):
        _open(page, overdue_site, f"#view={view}")
        page.wait_for_selector("[data-badge='setup']:not([hidden])")
        badge = page.locator("[data-badge='setup']")
        assert badge.inner_text() == "!"
        assert "tab__badge--hot" in str(badge.get_attribute("class"))
        label = str(badge.get_attribute("aria-label"))
        assert label.startswith("Backup overdue:") and "not backed up for" in label


def test_no_badge_when_nothing_is_overdue(page: Any, fresh_site: str) -> None:
    watch = _setup(page, fresh_site)
    page.wait_for_function("() => document.querySelector('[data-check=backup]') !== null")
    assert page.locator("[data-badge='setup']").is_hidden()
    assert page.locator("[data-check='backup']").get_attribute("data-status") == "ok"
    assert watch.clean(), watch


# --- Draft robot on an empty lake (config-editor "Empty lake", "Only quarantined files") ----


def test_draft_robot_on_an_empty_lake(page: Any, site: dict[str, Any]) -> None:
    from flashpoint.setup.draft import import_command

    watch = _setup(page, site["url"], "draft")
    page.wait_for_selector("#draft-none")
    text = page.inner_text("#draft-none")
    lake = str(Path(site["root"]).parent / "lake")
    assert page.inner_text("#draft-import") == import_command(lake, platform.system())
    assert ".wpilog" in text and ".hoot" in text and "reload" in text.lower()
    href = page.locator("#draft-guide").get_attribute("href") or ""
    assert href.startswith("https://igniterobotics.github.io/flashpoint/")
    assert href.endswith("#import-logs-by-hand")
    assert "quarantined" not in text
    assert watch.clean(), watch


def test_draft_robot_with_only_quarantined_files(page: Any, tmp_path: Path) -> None:
    from flashpoint.lake.ledger import Ledger

    lake = LakePaths(tmp_path / "lake")
    lake.ensure()
    ledger = Ledger(lake.ledger)
    try:
        ledger.register("e" * 64, "hoot", 0, lake.raw / "e")
        ledger.quarantine("e" * 64, "empty-file", config.PIPELINE_VERSION)
    finally:
        ledger.close()
    server, _ = _site(tmp_path, lake)
    try:
        watch = _setup(page, f"http://127.0.0.1:{server.server_address[1]}/", "draft")
        page.wait_for_selector("#draft-none")
        text = page.inner_text("#draft-none")
        assert "1 file was quarantined" in text and "flashpoint doctor" in text
        assert page.locator("#draft-import").count() == 1
        assert watch.clean(), watch
    finally:
        _stop(server)


def test_unnamed_slots_are_marked(page: Any, site: dict[str, Any]) -> None:
    """config-editor: the Setup view marks slots with no subsystem as unnamed."""
    robot = site["root"] / ROBOT
    text = robot.read_text(encoding="utf-8")
    first = text.index('subsystem = "')
    end = text.index('"', first + len('subsystem = "'))
    robot.write_text(text[:first] + 'subsystem = ""' + text[end + 1 :], encoding="utf-8")
    watch = _setup(page, site["url"], "config")
    unnamed = page.locator("#robot-2026-comp-slots tbody tr[data-unnamed]")
    assert unnamed.count() == 1 and "UNNAMED" in unnamed.inner_text()
    named = page.locator("#robot-2026-comp-slots tbody tr:not([data-unnamed])")
    assert named.count() > 0 and "UNNAMED" not in named.first.inner_text()
    assert watch.clean(), watch


# --- a draft save rebuilds the lake (config-editor "Save starts a rebuild") -----------------


def _draft_and_save(page: Any, url: str) -> str:
    _setup(page, url, "draft")
    page.click("#draft-go")
    page.wait_for_selector("#draft-slots tbody tr")
    page.click("#draft-save")
    page.wait_for_selector("#msg-draft[role='status']")
    return str(page.inner_text("#msg-draft"))


def _synthetic_site(tmp_path: Path) -> tuple[FlashpointServer, Path, list[list[str]]]:
    from tests.setup.test_draft import _synthetic

    lake = _synthetic(tmp_path)
    server, root = _site(tmp_path, lake)
    spawned: list[list[str]] = []
    server.spawner = spawned.append
    return server, root, spawned


def test_draft_save_starts_a_rebuild(page: Any, tmp_path: Path) -> None:
    server, _root, spawned = _synthetic_site(tmp_path)
    try:
        text = _draft_and_save(page, f"http://127.0.0.1:{server.server_address[1]}/")
    finally:
        _stop(server)
    # import-notices "Views refresh in place": the message points at the import indicator.
    assert "rebuilding" in text.lower() and "import indicator" in text
    assert "reload" not in text.lower()
    (argv,) = spawned
    assert argv[1:] == ["-m", "flashpoint", "derive", "--lake", str(tmp_path / "lake"), "--report"]


def test_draft_save_while_a_rebuild_is_running(page: Any, tmp_path: Path) -> None:
    from flashpoint.acquire.watch import AcquireLock

    server, root, spawned = _synthetic_site(tmp_path)
    try:
        with AcquireLock(tmp_path / "lake" / "meta" / "report.lock"):  # `flashpoint report`
            text = _draft_and_save(page, f"http://127.0.0.1:{server.server_address[1]}/")
    finally:
        _stop(server)
    assert "already running" in text
    assert spawned == []
    assert list((root / "robots").glob("2026-practice.toml"))  # the robot file is saved


@pytest.mark.corpus
def test_draft_save_rebuilds_q7(
    page: Any,
    tmp_path: Path,
    corpus_group: Callable[[str], list[Path]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End to end: Q7 imported with no robot shows no aligned samples; saving the draft in
    Setup rebuilds in the background, after which Q7's Replay data is ok."""
    import json
    import time

    from flashpoint.cli import main
    from flashpoint.report.paths import data_dir
    from flashpoint.setup.init import init_config

    root = tmp_path / "cfg"
    lake = LakePaths(tmp_path / "lake")
    init_config(root, team=254, lake=lake.root)
    monkeypatch.setenv("FLASHPOINT_CONFIG", str(root))
    q7 = [str(p) for p in corpus_group("2026-gacmp-q7")]
    assert main(["ingest", "--no-robot-draft", "--lake", str(lake.root), *q7]) == 0

    def status() -> str:
        text = (data_dir(lake) / "matches.js").read_text("utf-8")
        index = json.loads(text[text.index("(") + 1 : text.rindex(")")])
        return str({m["key"]: m for m in index["matches"]}["2026gacmp_qm7"]["status"])

    assert status() == "no-aligned-samples"
    server = FlashpointServer(("127.0.0.1", 0), lake, HistoryQueries(lake))
    server.config_dir = root
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        text = _draft_and_save(page, f"http://127.0.0.1:{server.server_address[1]}/")
        assert "rebuilding" in text.lower()
        deadline = time.monotonic() + 300
        while status() != "ok" and time.monotonic() < deadline:
            time.sleep(2)
    finally:
        _stop(server)
    assert status() == "ok"


# --- Phoenix Pro coverage (team-setup "Phoenix Pro coverage check": "Shown in the Setup view") ----


def test_pro_coverage_shown_in_the_setup_view(page: Any, tmp_path: Path) -> None:
    from tests.setup.test_pro_coverage import mixed_lake

    lake = mixed_lake(tmp_path / "lake")
    server, _ = _site(tmp_path, lake)
    try:
        watch = _setup(page, f"http://127.0.0.1:{server.server_address[1]}/")
        row = page.locator("[data-check='pro-coverage']")
        assert row.get_attribute("data-status") == "ok"
        expected = server.check_context()
        from flashpoint.setup.checks import run_checks

        results = {r.id: r for r in run_checks(expected)}
        assert results["pro-coverage"].message in row.inner_text()
        assert row.locator("button").count() == 0  # no fix
        # The count names only the other checks' warnings: this one never adds to it.
        warnings = sum(1 for r in results.values() if r.status == "warning")
        summary = page.inner_text("#checks-summary")
        assert (f"{warnings} warning" in summary) if warnings else ("warning" not in summary)
        assert watch.clean(), watch
    finally:
        _stop(server)
