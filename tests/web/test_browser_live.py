"""The Live CAN view in Chromium against the fake robot (spec: live-can-health)."""

import re
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from flashpoint.docs_links import docs_url
from flashpoint.lake.paths import LakePaths
from flashpoint.live.fake_robot import FakeRobot, SetDevice, SetEnabled, SetVersion
from flashpoint.live.service import LiveCanService
from flashpoint.live.slots import load_resolver
from flashpoint.views.queries import HistoryQueries
from flashpoint.web.server import FlashpointServer
from tests.conftest import REPO_CONFIG
from tests.live.test_fake_robot import DEVICES, free_port
from tests.web.test_browser import Watch, _open, _stop

pytestmark = pytest.mark.browser
PUBLISHED = "https://igniterobotics.github.io/flashpoint/"
GUIDE_TITLE = "Live CAN health guide, \u201cAdding it to robot code\u201d"


def _serve(tmp_path: Path, port: int, clock: Callable[[], float] = time.time) -> FlashpointServer:
    lake = LakePaths(tmp_path / "lake")
    live = LiveCanService(
        ["127.0.0.1"], port=port, resolver=load_resolver(REPO_CONFIG), linger_s=0.5, clock=clock
    )
    server = FlashpointServer(("127.0.0.1", 0), lake, HistoryQueries(lake), live=live)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


@pytest.fixture
def robot() -> Iterator[FakeRobot]:
    with FakeRobot(DEVICES, port=free_port()) as fake:
        yield fake


@pytest.fixture
def site(tmp_path: Path, robot: FakeRobot) -> Iterator[str]:
    server = _serve(tmp_path, robot.port)
    yield f"http://127.0.0.1:{server.server_address[1]}/"
    _stop(server)


def _live(page: Any, url: str) -> Watch:
    watch = _open(page, url, "#view=live")
    page.wait_for_selector("#live-connection[data-connection='connected'][data-status='ok']")
    page.wait_for_selector("[data-bus] .mech")
    return watch


def _devices(page: Any) -> list[str]:
    return [
        str(d)
        for d in page.eval_on_selector_all(
            ".mech:not([data-state='missing'])", "els => els.map(e => e.dataset.device)"
        )
    ]


def test_contract_accepted(page: Any, site: str) -> None:
    watch = _live(page, site)
    assert page.inner_text("#live-connection") == "CONNECTED"
    assert page.inner_text("#live-enabled") == "DISABLED"
    buses = page.eval_on_selector_all("[data-bus]", "els => els.map(e => e.dataset.bus)")
    assert buses == ["DriveTrain", "rio"]
    assert sorted(_devices(page)) == sorted(n for names in DEVICES.values() for n in names)
    card = page.locator(".mech[data-device='TalonFX-11']")
    assert card.get_attribute("data-slot") == "drive-fl"
    assert card.get_attribute("data-state") == "ok"
    assert "12.40 V" in card.inner_text()
    # Every other 2026 slot is configured but not reported.
    assert page.locator(".mech[data-slot='steer-fr'][data-state='missing']").count() == 1
    assert page.locator("[data-bus='rio'] [data-utilization]").inner_text() == "35%"
    assert watch.clean(), watch


def test_shake_test_dropout_shows_within_a_second(page: Any, site: str, robot: FakeRobot) -> None:
    watch = _live(page, site)
    sent = time.monotonic()
    robot.apply(SetDevice("DriveTrain", "TalonFX-11", Dropouts=2, MaxAgeMs=48.0))
    page.wait_for_selector("#live-log [data-event='dropout'][data-slot='drive-fl']", timeout=2000)
    assert time.monotonic() - sent < 1.0
    line = page.inner_text("#live-log [data-event='dropout']")
    assert "DISABLED" in line and "drive-fl (TalonFX-11)" in line and "×2 · 48 ms" in line
    page.wait_for_selector(".mech[data-device='TalonFX-11'][data-state='dropped']")
    assert page.inner_text(".mech[data-device='TalonFX-11'] [data-total='dropouts']") == "2"
    assert watch.clean(), watch


def test_marked_shake_test(page: Any, site: str, robot: FakeRobot) -> None:
    watch = _live(page, site)
    page.fill("#live-mark-input", "FL module")
    page.click("#live-mark-set")
    assert page.inner_text("#live-mark-current") == "marking: FL module"
    robot.apply(SetDevice("DriveTrain", "TalonFX-11", Dropouts=2, MaxAgeMs=48.0))
    line = page.wait_for_selector("#live-log [data-event='dropout']")
    assert line.query_selector("[data-mark='FL module']") is not None
    # Clearing stops marking later events.
    page.click("#live-mark-clear")
    robot.apply(SetDevice("rio", "TalonFX-2", Dropouts=1))
    later = page.wait_for_selector("#live-log [data-event='dropout'][data-device='TalonFX-2']")
    assert later.query_selector("[data-mark]") is None
    assert watch.clean(), watch


def test_event_log_newest_first_with_enabled_tags(page: Any, site: str, robot: FakeRobot) -> None:
    watch = _live(page, site)
    robot.apply(SetDevice("rio", "TalonFX-8", Dropouts=1))
    page.wait_for_selector("#live-log [data-event='dropout']")
    robot.apply(SetEnabled(True))
    page.wait_for_selector("#live-enabled[data-enabled='true']")
    robot.apply(SetDevice("rio", "TalonFX-2", Resets=1, Faults=0b10))
    page.wait_for_selector("#live-log [data-event='fault']")
    kinds = page.eval_on_selector_all(
        "#live-log [data-event]", "els => els.map(e => e.dataset.event)"
    )
    assert kinds[-1] == "dropout" and set(kinds[:2]) == {"reboot", "fault"}
    tags = page.eval_on_selector_all(
        "#live-log [data-event] [data-enabled]", "els => els.map(e => e.textContent)"
    )
    assert tags == ["ENABLED", "ENABLED", "DISABLED"]
    assert watch.clean(), watch


def test_bus_wide_event_names_its_devices(page: Any, site: str, robot: FakeRobot) -> None:
    watch = _live(page, site)
    robot.run(
        [
            SetDevice("DriveTrain", "TalonFX-11", Dropouts=1, MaxAgeMs=48.0),
            SetDevice("DriveTrain", "TalonFX-12", Dropouts=1, MaxAgeMs=48.0),
        ]
    )
    line = page.wait_for_selector("#live-log [data-event='bus-dropout']")
    assert "DriveTrain: TalonFX-11, TalonFX-12" in line.inner_text()
    assert page.locator("#live-log [data-event='dropout']").count() == 0
    assert watch.clean(), watch


def test_reload_drops_marks(page: Any, site: str, robot: FakeRobot) -> None:
    watch = _live(page, site)
    page.fill("#live-mark-input", "FL module")
    page.press("#live-mark-input", "Enter")
    robot.apply(SetDevice("DriveTrain", "TalonFX-11", Dropouts=2, MaxAgeMs=48.0))
    page.wait_for_selector("#live-log [data-event='dropout']")
    page.reload()
    page.wait_for_selector("[data-bus] .mech[data-device='TalonFX-11']")
    assert page.locator("#live-log [data-event]").count() == 0
    assert page.inner_text("#live-mark-current") == "no mark"
    assert page.input_value("#live-mark-input") == ""
    # Totals come from the server, which kept its robot connection.
    assert page.inner_text(".mech[data-device='TalonFX-11'] [data-total='dropouts']") == "2"
    assert watch.clean(), watch


def test_unknown_contract_version(page: Any, site: str, robot: FakeRobot) -> None:
    watch = _live(page, site)
    robot.apply(SetVersion(2))
    page.wait_for_selector("#live-unsupported")
    text = page.inner_text("#live-unsupported")
    assert "version 2" in text and "supports version 1" in text
    assert page.inner_text("#live-connection") == "UNSUPPORTED VERSION"
    assert page.locator(".mech").count() == 0
    robot.apply(SetDevice("DriveTrain", "TalonFX-11", Dropouts=5))
    time.sleep(0.6)
    assert page.locator("#live-log [data-event]").count() == 0
    assert watch.clean(), watch


def test_robot_code_without_the_publisher(page: Any, tmp_path: Path) -> None:
    with FakeRobot(DEVICES, port=free_port(), publish=False) as fake:
        server = _serve(tmp_path, fake.port)
        try:
            watch = _open(page, f"http://127.0.0.1:{server.server_address[1]}/", "#view=live")
            page.wait_for_selector("#live-not-publishing", timeout=5000)
            assert page.inner_text("#live-connection") == "NOT PUBLISHING"
            guide = page.locator("#live-guide")
            href = guide.get_attribute("href") or ""
            assert href.startswith(PUBLISHED) and href.endswith("#adding-it-to-robot-code")
            assert page.locator(".mech").count() == 0
            assert watch.clean(), watch
        finally:
            _stop(server)


def test_without_the_docs_api_the_guide_is_named(page: Any, tmp_path: Path) -> None:
    """Live CAN guide reference: with no docs addresses (as in a static export), the view
    names the guide page and section by title and requests no address."""
    with FakeRobot(DEVICES, port=free_port(), publish=False) as fake:
        server = _serve(tmp_path, fake.port)
        try:
            page.route("**/api/docs", lambda route: route.fulfill(status=404, body="{}"))
            remote: list[str] = []
            page.on(
                "request",
                lambda r: (
                    remote.append(r.url) if not r.url.startswith("http://127.0.0.1") else None
                ),
            )
            # page.goto, not _open: _open's catch-all route would take precedence over this one.
            page.goto(f"http://127.0.0.1:{server.server_address[1]}/#view=live")
            page.wait_for_selector("#live-not-publishing", timeout=5000)
            guide = page.locator("#live-guide")
            assert guide.inner_text() == GUIDE_TITLE
            assert guide.get_attribute("href") is None
            assert remote == []
        finally:
            _stop(server)


def test_no_robot(page: Any, tmp_path: Path) -> None:
    server = _serve(tmp_path, free_port())
    try:
        watch = _open(page, f"http://127.0.0.1:{server.server_address[1]}/", "#view=live")
        page.wait_for_selector("#live-connecting")
        assert page.inner_text("#live-connection") == "CONNECTING"
        page.click("nav.tabs a[data-view='history']")
        page.wait_for_selector("#view")
        assert watch.clean(), watch
    finally:
        _stop(server)


def test_keyboard_reaches_mark_and_log(page: Any, site: str, robot: FakeRobot) -> None:
    watch = _live(page, site)
    robot.apply(SetDevice("rio", "TalonFX-8", Dropouts=1))
    page.wait_for_selector("#live-log [data-event='dropout']")
    page.focus("nav.tabs a[data-view='live']")
    seen: list[str] = []
    for _ in range(12):
        page.keyboard.press("Tab")
        seen.append(str(page.evaluate("document.activeElement.id")))
        if seen[-1] == "live-log":
            break
    assert {"live-mark-input", "live-mark-set", "live-mark-clear", "live-log"} <= set(seen)
    page.focus("#live-mark-input")
    page.keyboard.type("BR module")
    page.keyboard.press("Enter")
    assert page.inner_text("#live-mark-current") == "marking: BR module"
    assert watch.clean(), watch


def _experimental_label(page: Any) -> None:
    """The view's title carries the Experimental label and its one line (spec: live-can-health,
    "Live CAN is marked experimental")."""
    page.wait_for_selector("#live-experimental-guide[href]")
    assert page.inner_text("#live-experimental-tag") == "EXPERIMENTAL"
    title = page.locator(".band .group").first
    assert title.locator("#live-experimental-tag").count() == 1  # next to the title
    note = page.inner_text("#live-experimental-note")
    assert "robot code that publishes CAN health" in note
    assert "false dropouts on fast buses" in note
    assert page.get_attribute("#live-experimental-guide", "href") == docs_url("live-can-health")


def test_experimental_label_in_the_view(page: Any, site: str) -> None:
    """Label in the view: served, against the fake robot."""
    watch = _live(page, site)
    _experimental_label(page)
    assert watch.clean(), watch


def test_experimental_label_when_the_robot_publishes_nothing(page: Any, tmp_path: Path) -> None:
    """Robot publishes nothing: the label and the "not publishing" message both show."""
    with FakeRobot(DEVICES, port=free_port(), publish=False) as fake:
        server = _serve(tmp_path, fake.port)
        try:
            watch = _open(page, f"http://127.0.0.1:{server.server_address[1]}/", "#view=live")
            page.wait_for_selector("#live-not-publishing", timeout=5000)
            _experimental_label(page)
            assert page.is_visible("#live-not-publishing")
            assert watch.clean(), watch
        finally:
            _stop(server)


def test_experimental_label_with_no_robot(page: Any, tmp_path: Path) -> None:
    """The label shows whether or not a robot is connected."""
    server = _serve(tmp_path, free_port())
    try:
        watch = _open(page, f"http://127.0.0.1:{server.server_address[1]}/", "#view=live")
        page.wait_for_selector("#live-connecting")
        _experimental_label(page)
        assert watch.clean(), watch
    finally:
        _stop(server)


# --- live-can-dropout-episodes: episodes on the cards and in the log --------------------------


class Clock:
    """The service's clock, which a test can move forward (server receive time)."""

    def __init__(self) -> None:
        self.offset = 0.0

    def __call__(self) -> float:
        return time.time() + self.offset


@pytest.fixture
def clocked(tmp_path: Path, robot: FakeRobot) -> Iterator[tuple[str, Clock]]:
    clock = Clock()
    server = _serve(tmp_path, robot.port, clock)
    yield f"http://127.0.0.1:{server.server_address[1]}/", clock
    _stop(server)


FL = ".mech[data-device='TalonFX-11']"


def _drops(robot: FakeRobot, first: int, last: int, age_ms: float) -> None:
    """drive-fl's dropout total rises once per update, about 150 ms apart."""
    robot.run(
        [
            SetDevice("DriveTrain", "TalonFX-11", Dropouts=n, MaxAgeMs=age_ms)
            for n in range(first, last + 1)
        ],
        interval_s=0.15,
    )


def _percent(text: str) -> int:
    match = re.search(r"(\d+)%", text)
    assert match, text
    return int(match.group(1))


def test_sustained_device_highlighted(
    page: Any, clocked: tuple[str, Clock], robot: FakeRobot
) -> None:
    """Spec live-can-health, "Sustained device highlighted"."""
    url, clock = clocked
    watch = _live(page, url)
    clock.offset += 10  # watched for longer than the window
    _drops(robot, 1, 10, 1000.0)  # each silent for the whole ~150 ms since the last update
    page.wait_for_selector(FL + "[data-state='sustained']", timeout=3000)
    card = page.locator(FL)
    assert "mech--episode" in (card.get_attribute("class") or "")
    status = card.locator(".status")
    assert status.inner_text() == "SUSTAINED"
    assert "status--fault" in (status.get_attribute("class") or "")
    assert _percent(card.locator("[data-stat='share-window']").inner_text()) >= 20
    assert watch.clean(), watch


def test_lone_dropout_is_a_warning(page: Any, site: str, robot: FakeRobot) -> None:
    """Spec live-can-health, "Lone dropout is a warning"."""
    watch = _live(page, site)
    robot.apply(SetDevice("DriveTrain", "TalonFX-11", Dropouts=1, MaxAgeMs=48.0))
    page.wait_for_selector(FL + "[data-state='dropped']")
    card = page.locator(FL)
    status = card.locator(".status")
    assert status.inner_text() == "DROPPED"
    assert "status--warn" in (status.get_attribute("class") or "")
    assert "mech--episode" not in (card.get_attribute("class") or "")
    assert watch.clean(), watch


def test_earlier_dropout_stays_marked(
    page: Any, clocked: tuple[str, Clock], robot: FakeRobot
) -> None:
    """Spec live-can-health, "Earlier dropout stays marked"."""
    url, clock = clocked
    watch = _live(page, url)
    assert page.get_attribute(FL, "data-dropped-since") is None
    robot.apply(SetDevice("DriveTrain", "TalonFX-11", Dropouts=1, MaxAgeMs=48.0))
    page.wait_for_selector(FL + "[data-state='dropped']")
    clock.offset += 30
    page.wait_for_selector(FL + "[data-state='ok']", timeout=3000)
    card = page.locator(FL)
    assert card.get_attribute("data-dropped-since") is not None
    assert "hot" in (card.locator("[data-total='dropouts']").get_attribute("class") or "")
    assert card.locator("[data-stat='worst-age']").inner_text().endswith("48 ms")
    assert re.search(r"\b3[01] s ago$", card.locator("[data-stat='last-dropout']").inner_text())
    assert watch.clean(), watch


def test_episode_lines_in_the_log(page: Any, clocked: tuple[str, Clock], robot: FakeRobot) -> None:
    """Spec live-can-health, "Episode lines in the log"."""
    url, clock = clocked
    watch = _live(page, url)
    clock.offset += 10
    _drops(robot, 1, 3, 100.0)  # 3 updates, ~0.3 s of 5: intermittent
    page.wait_for_selector("#live-log [data-event='episode-start'][data-slot='drive-fl']")
    _drops(robot, 4, 12, 1000.0)  # ~150 ms each: past 20 %
    page.wait_for_selector("#live-log [data-event='episode-escalate'][data-slot='drive-fl']")
    clock.offset += 6  # a quiet window later; the next update ends the episode
    robot.apply(SetDevice("DriveTrain", "TalonFX-11", MinSupplyV=12.3))
    end = page.wait_for_selector("#live-log [data-event='episode-end'][data-slot='drive-fl']")
    text = end.inner_text()
    assert "sustained" in text.lower()
    assert re.search(r"\d+\.\d s\b", text), text
    assert re.search(r"\b12 dropout updates\b", text), text
    assert re.search(r"\d+% dropped", text), text
    assert re.search(r"\b1000 ms\b", text), text
    kinds = page.eval_on_selector_all(
        "#live-log [data-event]", "els => els.map(e => e.dataset.event)"
    )
    assert kinds[:3] == ["episode-end", "episode-escalate", "episode-start"]
    assert kinds[3:] == ["dropout", "dropout"]
    assert watch.clean(), watch
