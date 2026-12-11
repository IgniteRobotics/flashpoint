"""Shared helpers for the end-to-end and budget tests of the acquisition service."""

import hashlib
import os
import posixpath
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from flashpoint.lake.ledger import Ledger
from tests.acquire.fake_robot import FakeRobot
from tests.wpilog_builder import WpilogBuilder

S = 10**9
INTERNAL_DEV = 1  # the fake device number of everything outside a fake mount


def synthetic_wpilog(records: int = 2) -> bytes:
    """A small valid wpilog: an event name and `records` samples of one double."""
    b = (
        WpilogBuilder()
        .start(1, "NT:/FMSInfo/EventName", "string")
        .start(2, "motor/current", "double")
    )
    b.string(1, 10, "GACMP")
    for i in range(records):
        b.double(2, 20 + i, float(i % 50))
    return b.raw_bytes()


def put_robot_file(root: Path, relpath: str, data: bytes | Path, mtime_s: int) -> Path:
    """Create a file under the fake robot's root with a fixed mtime (seconds)."""
    target = root / relpath.lstrip("/")
    target.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(data, Path):
        target.write_bytes(data.read_bytes())
    else:
        target.write_bytes(data)
    os.utime(target, ns=(mtime_s * S, mtime_s * S))
    return target


def set_dir_mtime(path: Path, mtime_s: int) -> None:
    os.utime(path, ns=(mtime_s * S, mtime_s * S))


def tree(root: Path) -> dict[str, tuple[int, int, str]]:
    """Every file under `root` with its size, mtime and hash."""
    return {
        p.relative_to(root).as_posix(): (
            p.stat().st_size,
            p.stat().st_mtime_ns,
            hashlib.sha256(p.read_bytes()).hexdigest(),
        )
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def ledger_rows(db: Path, sql: str) -> list[dict[str, object]]:
    ledger = Ledger(db)
    try:
        return ledger.query(sql)
    finally:
        ledger.close()


def fake_devices(*mounts: tuple[Path, int]) -> Callable[[Path], int]:
    """A stand-in for `os.stat(path).st_dev`: a path is on the device of the deepest mount it
    is under, else on the internal disk. Paths are compared as given (not resolved), and a
    missing path raises, as `os.stat` does.
    """
    # Each mount as given and resolved (a Windows temp path may be an 8.3 short name).
    table = [(m, dev) for mount, dev in mounts for m in {mount, mount.resolve()}]

    def dev_of(path: Path) -> int:
        if not path.exists():
            raise FileNotFoundError(2, "No such file or directory", str(path))
        under = [(m, d) for m, d in table if path == m or m in path.parents]
        return max(under, key=lambda md: len(md[0].parts))[1] if under else INTERNAL_DEV

    return dev_of


# --- a clock-reset session (#152, the listing seen on 2026-12-09) ----------------------------

CLOCK_RESET_DIR = "2026-04-05_16-47-47"  # every boot since the reset writes its hoots here
CANIVORE = "6E94C1B2"  # the CANivore's hoot name prefix


def _hoot(bus: str, started: str) -> str:
    return f"{CLOCK_RESET_DIR}/{bus}_2026-04-05_{started}.hoot"


@dataclass(frozen=True)
class ClockReset:
    """Relative paths under `root`. Seconds-of-day mtimes, as the reset clock wrote them."""

    root: str
    earlier_boots: tuple[str, ...]  # finished hoots; one has a later mtime than the open ones
    open_hoots: tuple[str, ...]  # the current boot's rio and CANivore hoots
    tbd: str  # the current boot's wpilog, still FRC_TBD_ (open)
    closed_wpilog: str  # an older, finished wpilog

    @property
    def open_relpaths(self) -> tuple[str, ...]:
        return (*self.open_hoots, self.tbd)

    def remote(self, relpath: str) -> str:
        return posixpath.join(self.root, relpath)


def clock_reset_session(
    robot: FakeRobot, root: str = "/home/lvuser/logs", *, held_open: bool = True
) -> ClockReset:
    """One hoot folder holding two earlier boots' finished hoots and the current boot's open
    rio and CANivore hoots, plus an open `FRC_TBD_` wpilog next to an older closed `FRC_` one.

    `held_open` puts the current boot's files in `robot.open_files` (robot code running);
    without it nothing is open (robot code stopped).
    """
    session = ClockReset(
        root=root,
        earlier_boots=(
            _hoot(CANIVORE, "16-48-02"), _hoot("rio", "16-48-03"),  # tonight's 40-min session
            _hoot(CANIVORE, "16-48-07"), _hoot("rio", "16-48-07"),
        ),
        open_hoots=(_hoot(CANIVORE, "16-48-08"), _hoot("rio", "16-48-08")),
        tbd="FRC_TBD_fe4731cded486e3e.wpilog",
        closed_wpilog="FRC_20261209_231512.wpilog",
    )  # fmt: skip
    mtimes = {  # 17:28:07 for the first boot: later than the open hoots' 16:52:16
        session.earlier_boots[0]: 62887, session.earlier_boots[1]: 62887,
        session.earlier_boots[2]: 61887, session.earlier_boots[3]: 61889,
        session.open_hoots[0]: 60736, session.open_hoots[1]: 60736,
        session.tbd: 60736, session.closed_wpilog: 50000,
    }  # fmt: skip
    base = robot.root / root.lstrip("/")
    for index, (relpath, mtime) in enumerate(mtimes.items()):
        put_robot_file(base, relpath, f"{relpath}:{index}".encode() * (index + 1), mtime)
    set_dir_mtime(base / CLOCK_RESET_DIR, 60488)  # 16:48:08, the newest hoot folder
    current = {session.remote(r) for r in session.open_relpaths} if held_open else set()
    robot.open_files = (robot.open_files or set()) | current
    return session
