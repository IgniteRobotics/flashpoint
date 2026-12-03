"""Dropout episodes in the live detector (spec live-can-health, "Dropout episodes"; design D-a
to D-i). Every update takes an explicit `at`, 100 ms apart, so timings are exact."""

import time
from pathlib import Path
from typing import Any

import pytest

from flashpoint.live import contract
from flashpoint.live.detector import Detector, Event
from flashpoint.live.slots import load_resolver
from tests.conftest import REPO_CONFIG
from tests.live.snapshots import Robot
from tests.live.test_slots import edited_config

STEP_S = 0.1
START = 100.0
DEVICES = {
    "DriveTrain": ["TalonFX-11", "TalonFX-12", "CANcoder-13"],
    "rio": ["TalonFX-2", "TalonFX-8"],
}
EIGHT = {"DriveTrain": [f"TalonFX-{i}" for i in (11, 12, 21, 22, 31, 32, 41, 42)]}
FIVE = ["TalonFX-11", "TalonFX-12", "TalonFX-21", "TalonFX-22", "TalonFX-31"]
EPISODE_KINDS = {"episode-start", "episode-escalate", "episode-end"}


class Run:
    """A fake robot updating every 100 ms, fed to a detector over the repo's robot files
    (DriveTrain has a 35 ms dropout window; `drive-fl` is DriveTrain/TalonFX-11)."""

    def __init__(
        self,
        devices: dict[str, list[str]] = DEVICES,
        config: Path = REPO_CONFIG,
        quiet_s: float = 10.0,
    ) -> None:
        self.robot = Robot(devices)
        self.detector = Detector(load_resolver(config))
        self.n = 0
        assert self.detector.update(self.robot.snapshot(), self.now) == []
        self.idle(quiet_s)

    @property
    def now(self) -> float:
        return START + self.n * STEP_S

    def step(self) -> list[Event]:
        """The next update, 100 ms after the last."""
        self.n += 1
        return self.detector.update(self.robot.snapshot(), self.now)

    def idle(self, seconds: float) -> list[Event]:
        events: list[Event] = []
        for _ in range(round(seconds / STEP_S)):
            events += self.step()
        return events

    def raise_dropouts(
        self, device: str, by: int = 1, age: float | None = 48.0, bus: str = "DriveTrain"
    ) -> None:
        total = self.robot.values[contract.ROOT + f"{bus}/{device}/Dropouts"][1]
        self.robot.device(bus, device, Dropouts=total + by)
        if age is None:
            self.robot.set(f"{bus}/{device}/MaxAgeMs", "old", "string")
        else:
            self.robot.device(bus, device, MaxAgeMs=age)

    def drop(
        self,
        device: str = "TalonFX-11",
        by: int = 1,
        age: float | None = 48.0,
        bus: str = "DriveTrain",
    ) -> list[Event]:
        """The next update, in which `device` drops out."""
        self.raise_dropouts(device, by, age, bus)
        return self.step()

    def drop_together(self, devices: list[str], age: float = 48.0) -> list[Event]:
        for device in devices:
            self.raise_dropouts(device, age=age)
        return self.step()

    def view_device(self, name: str = "TalonFX-11", now: float | None = None) -> dict[str, Any]:
        view = self.detector.view(self.now if now is None else now)
        return next(d for bus in view["buses"] for d in bus["devices"] if d["name"] == name)

    def view_bus(self, name: str = "DriveTrain", now: float | None = None) -> dict[str, Any]:
        view = self.detector.view(self.now if now is None else now)
        return next(b for b in view["buses"] if b["name"] == name)


def kinds(events: list[Event]) -> list[str]:
    return [e.kind for e in events]


def episodes(events: list[Event]) -> list[Event]:
    return [e for e in events if e.kind in EPISODE_KINDS]


def at_0_1_2(run: Run, **kw: Any) -> list[list[Event]]:
    """Dropouts at 0 s, 1 s and 2 s; the events of each of those three updates."""
    out = [run.drop(**kw)]
    for _ in range(2):
        run.idle(0.9)
        out.append(run.drop(**kw))
    return out


# --- "Dropout episodes" scenarios -----------------------------------------------------------


def test_lone_dropout_stays_a_dropout() -> None:
    run = Run()
    events = run.drop() + run.idle(10)
    assert kinds(events) == ["dropout"]
    assert events[0].slot == "drive-fl"


def test_intermittent_device() -> None:
    run = Run()
    first, second, third = at_0_1_2(run)
    assert kinds(first) == ["dropout"] and kinds(second) == ["dropout"]
    (start,) = third
    assert (start.kind, start.level, start.slot, start.bus, start.device) == (
        "episode-start",
        "intermittent",
        "drive-fl",
        "DriveTrain",
        "TalonFX-11",
    )
    assert start.dropout_updates == 3
    assert start.share is not None and start.share < 0.2
    assert start.share == pytest.approx(3 * 0.048 / 5)
    assert start.max_age_ms == 48.0


def run_sustained() -> tuple[Run, list[list[Event]]]:
    """10 s quiet, then `drive-fl` drops in every update for 1.5 s at 100 ms."""
    run = Run()
    return run, [run.drop(age=100.0) for _ in range(15)]


def test_intermittent_becomes_sustained() -> None:
    _, updates = run_sustained()
    assert kinds(updates[0]) == ["dropout"] and kinds(updates[1]) == ["dropout"]
    (start,) = updates[2]
    assert (start.kind, start.level, start.dropout_updates) == ("episode-start", "intermittent", 3)
    assert all(u == [] for u in updates[3:9])
    (escalate,) = updates[9]
    assert (escalate.kind, escalate.level, escalate.slot) == (
        "episode-escalate",
        "sustained",
        "drive-fl",
    )
    assert escalate.dropout_updates == 10
    assert escalate.share == pytest.approx(0.2)
    assert escalate.max_age_ms == 100.0
    assert all(u == [] for u in updates[10:])
    assert "dropout" not in kinds([e for u in updates[2:] for e in u])


def test_episode_ends() -> None:
    run, _ = run_sustained()
    last = run.now
    assert run.idle(4.9) == []
    (end,) = run.step()
    assert run.now == pytest.approx(last + 5.0)
    assert (end.kind, end.level, end.slot) == ("episode-end", "sustained", "drive-fl")
    assert end.duration_s == pytest.approx(1.4)
    assert end.dropout_updates == 15
    assert end.max_age_ms == 100.0
    assert end.share is not None and 0.2 <= end.share <= 1.0
    assert run.idle(10) == []


def test_bus_thresholds_from_the_robot_file(tmp_path: Path) -> None:
    run = Run(config=edited_config(tmp_path, "intermittent_dropouts = 5"))
    updates = at_0_1_2(run)
    assert [kinds(u) for u in updates] == [["dropout"]] * 3


def test_jitter_under_the_dropout_window_opens_no_episode() -> None:
    run = Run()
    events: list[Event] = []
    for _ in range(10):
        events += run.drop(age=15.0)
        run.step()
    assert events == []
    assert run.view_device()["episode"] is None


def test_just_connected_and_already_dropping() -> None:
    run = Run(quiet_s=0)
    updates = [run.drop(age=100.0) for _ in range(3)]
    assert kinds(updates[0]) == ["dropout"] and kinds(updates[1]) == ["dropout"]
    (start,) = updates[2]
    assert (start.kind, start.level) == ("episode-start", "sustained")
    assert start.share == pytest.approx(1.0)


def test_whole_bus_jitter_opens_no_bus_episode() -> None:
    run = Run(EIGHT)
    events: list[Event] = []
    for _ in range(3):
        events += run.drop_together(FIVE, age=15.0)
        events += run.idle(0.9)
    assert events == []
    bus = run.view_bus()
    assert bus["episode"] is None and bus["bus_dropouts"] == 0
    assert all(d["episode"] is None for d in bus["devices"])


def test_missing_age_still_counts() -> None:
    run = Run()
    *_, third = at_0_1_2(run, age=None)
    (start,) = third
    assert (start.kind, start.level, start.dropout_updates) == ("episode-start", "intermittent", 3)
    assert start.share == 0.0
    assert start.max_age_ms is None


def test_bus_episode() -> None:
    run = Run(EIGHT)
    updates = []
    for i in range(3):
        if i:
            run.idle(0.9)
        updates.append(run.drop_together(FIVE))
    assert kinds(updates[0]) == ["bus-dropout"] and kinds(updates[1]) == ["bus-dropout"]
    (start,) = updates[2]
    assert (start.kind, start.level, start.bus, start.device, start.slot) == (
        "episode-start",
        "intermittent",
        "DriveTrain",
        None,
        None,
    )
    assert start.dropout_updates == 3 and start.max_age_ms == 48.0
    bus = run.view_bus()
    assert bus["episode"] == "intermittent"
    assert bus["bus_dropouts"] == 3
    assert all(d["episode"] is None and d["dropouts"] == 0 for d in bus["devices"])


def test_bus_episode_ends() -> None:
    run = Run(EIGHT)
    for i in range(3):
        if i:
            run.idle(0.9)
        run.drop_together(FIVE)
    assert run.idle(4.9) == []
    (end,) = run.step()
    assert (end.kind, end.bus, end.device, end.level) == (
        "episode-end",
        "DriveTrain",
        None,
        "intermittent",
    )
    assert end.duration_s == pytest.approx(2.0) and end.dropout_updates == 3


def test_restart_during_an_episode() -> None:
    run = Run()
    at_0_1_2(run)
    last = run.now
    run.idle(0.5)
    for bus, names in DEVICES.items():
        for name in names:
            run.robot.device(bus, name, Dropouts=0)
    assert kinds(run.step()) == ["restart"]
    assert run.view_device()["episode"] == "intermittent"
    events = run.idle(round(last + 5.0 - run.now, 6) - STEP_S)
    assert events == []
    (end,) = run.step()
    assert end.kind == "episode-end"
    assert run.now == pytest.approx(last + 5.0)


# --- "Live events": dropouts fold into an open episode --------------------------------------


def test_dropouts_fold_into_an_open_episode() -> None:
    run = Run()
    at_0_1_2(run)
    before = run.view_device()["dropouts"]
    assert run.drop(by=2) == []
    assert run.view_device()["dropouts"] == before + 2


def test_bus_dropouts_fold_into_an_open_bus_episode() -> None:
    run = Run(EIGHT)
    for i in range(3):
        if i:
            run.idle(0.9)
        run.drop_together(FIVE)
    assert run.drop_together(FIVE) == []
    assert run.view_bus()["bus_dropouts"] == 4


def test_bus_wide_dropouts_do_not_count_towards_a_device_episode() -> None:
    """Design D-e: a device's episode counts its isolated dropouts only."""
    run = Run(EIGHT)
    run.drop()
    run.idle(0.4)
    run.drop()
    run.idle(0.4)
    assert kinds(run.drop_together(FIVE)) == ["bus-dropout"]
    assert run.view_device()["episode"] is None


def test_sustained_stays_sustained_until_it_ends() -> None:
    run, _ = run_sustained()
    run.idle(4.5)
    device = run.view_device()
    assert device["share_window"] < 0.2
    assert (device["episode"], device["state"]) == ("sustained", "sustained")


def test_a_new_dropout_after_the_end_is_a_plain_dropout() -> None:
    run, _ = run_sustained()
    run.idle(5.0)
    assert kinds(run.drop()) == ["dropout"]


def test_episode_event_json() -> None:
    run, _ = run_sustained()
    (end,) = run.idle(5.0)
    out = end.to_json()
    assert out["kind"] == "episode-end"
    assert {"level", "dropout_updates", "share", "max_age_ms", "duration_s"} <= set(out)
    assert {"bus", "device", "slot", "at", "enabled"} <= set(out)


# --- view stats (design D-i) ----------------------------------------------------------------


def test_view_of_a_quiet_device() -> None:
    run = Run()
    device = run.view_device()
    assert device["state"] == "ok"
    assert device["episode"] is None
    assert device["dropped_since_connect"] is False
    assert device["worst_age_ms"] is None and device["last_dropout_s"] is None
    assert device["share_window"] == 0.0 and device["share_total"] == 0.0
    bus = run.view_bus()
    assert bus["episode"] is None and bus["share_window"] == 0.0


def test_lone_dropout_reads_dropped() -> None:
    run = Run()
    run.drop()
    run.idle(2.0)
    device = run.view_device()
    assert (device["state"], device["episode"]) == ("dropped", None)
    assert device["dropped_since_connect"] is True
    assert device["share_window"] == pytest.approx(0.048 / 5)


def test_earlier_dropout_stays_marked() -> None:
    run = Run()
    run.drop()
    dropped_at = run.now
    run.idle(30.0)
    device = run.view_device()
    assert device["state"] == "ok"
    assert device["dropped_since_connect"] is True
    assert device["worst_age_ms"] == 48.0
    assert device["last_dropout_s"] == pytest.approx(30.0, abs=0.1)
    assert device["share_window"] == 0.0
    assert device["share_total"] == pytest.approx(0.048 / (dropped_at + 30.0 - START))


def test_intermittent_and_sustained_states() -> None:
    run = Run()
    at_0_1_2(run)
    assert run.view_device()["state"] == "intermittent"
    run2, _ = run_sustained()
    device = run2.view_device()
    assert (device["state"], device["episode"]) == ("sustained", "sustained")
    assert device["share_window"] >= 0.2
    assert device["worst_age_ms"] == 100.0


def test_disconnected_beats_sustained() -> None:
    run, _ = run_sustained()
    run.robot.device("DriveTrain", "TalonFX-11", Connected=False)
    run.step()
    assert run.view_device()["state"] == "disconnected"


def test_sustained_beats_rebooted() -> None:
    run, _ = run_sustained()
    run.robot.device("DriveTrain", "TalonFX-11", Resets=1)
    run.step()
    assert run.view_device()["state"] == "sustained"


def test_view_shows_no_episode_once_its_window_has_passed() -> None:
    """With no update to close it, the view still doesn't show an episode a window old."""
    run, _ = run_sustained()
    assert run.view_device(now=run.now + 5.0)["episode"] is None


def test_bus_view_share_and_episode() -> None:
    run = Run(EIGHT)
    for i in range(3):
        if i:
            run.idle(0.9)
        run.drop_together(FIVE, age=100.0)
    bus = run.view_bus()
    assert bus["episode"] == "intermittent"
    assert bus["share_window"] == pytest.approx(0.3 / 5)


# The 40-device worst case's budget (test_detector.py): 1 ms measured 1.44 ms on a CI runner,
# about 3x slower than a laptop (post-freeze edit, approved by Josh 2026-12-03).
UPDATE_BUDGET_S = 0.005


def test_thirty_device_update_is_fast() -> None:
    thirty = {
        "DriveTrain": [f"TalonFX-{i}" for i in range(1, 16)],
        "rio": [f"TalonFX-{i}" for i in range(16, 31)],
    }
    robot = Robot(thirty)
    detector = Detector()
    detector.update(robot.snapshot(), 0.0)
    best = float("inf")
    for step in range(1, 60):
        # Three devices drop in every update, so episodes are open and windows full.
        for name in ("TalonFX-1", "TalonFX-2", "TalonFX-16"):
            bus = "DriveTrain" if name != "TalonFX-16" else "rio"
            robot.device(bus, name, Dropouts=step, MaxAgeMs=60.0)
        robot.device("rio", "TalonFX-20", MinSupplyV=12 - step / 100)
        snapshot = robot.snapshot()
        start = time.perf_counter()
        detector.update(snapshot, step * 0.1)
        best = min(best, time.perf_counter() - start)
    assert best < UPDATE_BUDGET_S, f"{best * 1000:.3f} ms"
