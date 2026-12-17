"""The Live CAN view reference matches the view (spec live-can-health, "Reference matches the
view"; live-can-dropout-episodes task 6.5): every device state, bus pill and event label the
view renders is named on the page, and the guide's episode defaults are the code's."""

import re
from pathlib import Path

import pytest

from flashpoint.semantics.robot_config import (
    DEFAULT_EPISODE_WINDOW_S,
    DEFAULT_INTERMITTENT_DROPOUTS,
    DEFAULT_SUSTAINED_PERCENT,
)

REPO = Path(__file__).resolve().parents[1]
VIEW = REPO / "src" / "flashpoint" / "web" / "static" / "views" / "live-can.js"
GUIDE = REPO / "docs" / "guide"
REFERENCE = GUIDE / "reference" / "views" / "live-can.md"
ROBOTS = GUIDE / "reference" / "config" / "robots.md"
EPISODE_KINDS = ("episode-start", "episode-escalate", "episode-end")


def _block(name: str) -> str:
    """The body of `const NAME = { ... };` in live-can.js."""
    match = re.search(rf"const {name} = \{{(.*?)\n  \}};", VIEW.read_text(encoding="utf-8"), re.S)
    assert match, f"no const {name} in live-can.js"
    return match.group(1)


def _words(name: str) -> list[str]:
    """The upper-case labels in a constant block ('SUSTAINED', 'BUS DROP', ...)."""
    return re.findall(r"'([A-Z][A-Z ]+[A-Z])'", _block(name))


def _keys(name: str) -> list[str]:
    return re.findall(r"^\s*'?([a-z][a-z-]*)'?:", _block(name), re.M)


@pytest.mark.parametrize("block", ["STATES", "BUS_PILLS", "VERBS"])
def test_every_label_is_in_the_reference(block: str) -> None:
    page = REFERENCE.read_text(encoding="utf-8")
    words = _words(block)
    assert words, block
    missing = [w for w in words if not re.search(rf"\b{re.escape(w)}\b", page)]
    assert missing == [], f"{REFERENCE.name} doesn't name {missing}"


def test_episode_states_and_kinds_are_in_the_view() -> None:
    assert {"sustained", "intermittent", "dropped"} <= set(_keys("STATES"))
    assert set(EPISODE_KINDS) <= set(_keys("VERBS"))


def test_reference_shows_the_episode_screenshot() -> None:
    assert "assets/media/live-can-episode.png" in REFERENCE.read_text(encoding="utf-8")


def test_dropped_is_no_longer_the_fault_colour() -> None:
    page = REFERENCE.read_text(encoding="utf-8")
    assert not re.search(r"DISCONNECTED, DROPPED and REBOOTED use the FAULT", page)


def test_reference_states_the_default_thresholds() -> None:
    page = REFERENCE.read_text(encoding="utf-8")
    assert f"{DEFAULT_EPISODE_WINDOW_S:g} seconds" in page
    assert f"{DEFAULT_INTERMITTENT_DROPOUTS} dropout updates" in page
    assert f"{DEFAULT_SUSTAINED_PERCENT:g} %" in page


@pytest.mark.parametrize(
    ("key", "default"),
    [
        ("episode_window_s", f"{DEFAULT_EPISODE_WINDOW_S:g}"),
        ("intermittent_dropouts", f"{DEFAULT_INTERMITTENT_DROPOUTS}"),
        ("sustained_percent", f"{DEFAULT_SUSTAINED_PERCENT:g}"),
    ],
)
def test_robot_file_reference_states_each_default(key: str, default: str) -> None:
    rows = [
        line
        for line in ROBOTS.read_text(encoding="utf-8").splitlines()
        if line.startswith(f"| `{key}` |")
    ]
    assert len(rows) == 1, key
    assert re.search(rf"\b{default} when absent\b", rows[0]), rows[0]


def test_no_page_says_to_restart_serve_for_a_robot_file_edit() -> None:
    """Design D-h: robot files are read when Live CAN's connection opens."""
    found = [
        str(path.relative_to(GUIDE))
        for path in GUIDE.rglob("*.md")
        if re.search(r"restart `serve` after an edit", path.read_text(encoding="utf-8"), re.I)
    ]
    assert found == []


EMPTY_LOG = "No events on this bus yet."


def _section(page: str, heading: str) -> str:
    match = re.search(rf"^## {heading}\n(.*?)(?=^## )", page, re.S | re.M)
    assert match, f"no ## {heading}"
    return match.group(1)


def test_reference_gives_each_bus_its_own_log() -> None:
    """live-can-bus-logs: the reference says each bus has its own log, and where it sits."""
    page = REFERENCE.read_text(encoding="utf-8")
    layout = _section(page, "Layout")
    assert "The event log, newest first" not in layout
    assert re.search(r"its own event log", layout), layout
    events = _section(page, "EVENTS")
    assert re.search(r"\beach bus has its own\b", events, re.I), events
    assert re.search(r"\bbeside\b", events) and re.search(r"\babove\b", events), events
    assert re.search(r"\bnarrow\b", events), events
    assert re.search(r"500 per bus", events), events
    assert re.search(r"\bRESTART\b[^\n]*\bevery bus", events), events
    assert EMPTY_LOG in events
    assert EMPTY_LOG in VIEW.read_text(encoding="utf-8")
