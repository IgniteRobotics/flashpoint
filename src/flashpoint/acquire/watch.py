"""The acquire loop: one lock per lake, signals as a stop flag, cycles, and the status file.

`run_acquire` takes `<lake>/meta/acquire.lock` (released by the OS when the holder dies, which
is the stale-lock takeover), runs one cycle or repeats them every `poll_s` measured start to
start, and writes `<lake>/meta/acquire-status.json` atomically after every cycle. A dry run
takes no lock and writes nothing under the lake: it reads a copy of the pull ledger, taken
with SQLite's backup API, and exits 1 when a source errored (as a one-shot cycle does).
"""

import contextlib
import json
import logging
import os
import posixpath
import signal
import socket
import sqlite3
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from types import FrameType, TracebackType
from typing import Any, Self, TextIO, TypeVar

from flashpoint.acquire import volumes
from flashpoint.acquire.backup import BackupSchedule, last_ok
from flashpoint.acquire.config import AcquireConfig
from flashpoint.acquire.cycle import (
    REPORT_LOCKED,
    Connect,
    CycleResult,
    InboxOutcome,
    SourceStatus,
    run_cycle,
)
from flashpoint.acquire.pulls import BUSY_TIMEOUT_MS, PullLedger
from flashpoint.acquire.removable import SKIP_REASON_TEXT, RemovableMedia
from flashpoint.acquire.robot import RobotClient
from flashpoint.acquire.transfer import TBD_ADVICE, TransferStatus, sweep_parts
from flashpoint.lake.paths import LakePaths

log = logging.getLogger(__name__)

LOCK_FILE = "acquire.lock"
STATUS_VERSION = 1
EXIT_ERRORS = 1  # a one-shot cycle had a step or source error
EXIT_LOCKED = 3
EXIT_INTERRUPTED = 130
DERIVE_ERROR_CHARS = 2000
TBD_LOST_MAX = 10  # losses kept in the status, newest first
_WINDOWS_LOCK_OFFSET = 1 << 20  # lock a byte past the holder text so others can still read it

Cycle = Callable[..., CycleResult]
_Status = TypeVar("_Status", bound=StrEnum)


def _connect(config: AcquireConfig) -> RobotClient | None:
    return RobotClient.connect(config)


# --- lock ------------------------------------------------------------------------------------


class LockHeldError(RuntimeError):
    """Another acquire holds the lake's lock; the message names it."""


class AcquireLock:
    """An exclusive, non-blocking lock on `<lake>/meta/acquire.lock`.

    The file holds the holder's pid, host and start time for the error message. The OS drops
    the lock when the holder exits or is killed; no pid liveness check is made.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self._fd: int | None = None

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            _lock(fd)
        except OSError:
            os.close(fd)
            raise LockHeldError(
                f"another acquire is running on this lake ({self._holder()}); lock: {self.path}"
            ) from None
        holder = {
            "pid": os.getpid(),
            "host": socket.gethostname(),
            "started": datetime.now(UTC).isoformat(timespec="seconds"),
        }
        os.ftruncate(fd, 0)
        os.lseek(fd, 0, os.SEEK_SET)
        os.write(fd, json.dumps(holder).encode())
        self._fd = fd

    def release(self) -> None:
        if self._fd is None:
            return
        with contextlib.suppress(OSError):
            _unlock(self._fd)
        os.close(self._fd)
        self._fd = None

    def _holder(self) -> str:
        try:
            info = json.loads(self.path.read_text(encoding="utf-8"))
            return f"pid {info['pid']} on {info['host']} since {info['started']}"
        except (OSError, ValueError, KeyError, TypeError):
            return "holder unknown"

    def __enter__(self) -> Self:
        self.acquire()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.release()


if sys.platform == "win32":
    import msvcrt

    def _lock(fd: int) -> None:
        os.lseek(fd, _WINDOWS_LOCK_OFFSET, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)

    def _unlock(fd: int) -> None:
        os.lseek(fd, _WINDOWS_LOCK_OFFSET, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)

else:
    import fcntl

    def _lock(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _unlock(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_UN)


# --- signals ---------------------------------------------------------------------------------


@contextlib.contextmanager
def stop_on_signals(stop: threading.Event) -> Iterator[None]:
    """SIGINT, SIGTERM (and SIGBREAK on Windows) set `stop`; later ones are only logged.

    Ingest and derive run in their own process groups, so a terminal's Ctrl-C reaches only
    this process; the cycle ends them when it sees the flag. Main thread only.
    """
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    def handler(signum: int, _frame: FrameType | None) -> None:
        name = signal.Signals(signum).name
        if stop.is_set():
            log.info("received %s: already stopping", name)
            return
        log.info("received %s: stopping", name)
        stop.set()

    signums = [signal.SIGINT, signal.SIGTERM]
    if hasattr(signal, "SIGBREAK"):
        signums.append(signal.SIGBREAK)
    previous = {signum: signal.signal(signum, handler) for signum in signums}
    try:
        yield
    finally:
        for signum, old in previous.items():
            signal.signal(signum, old)


# --- status ----------------------------------------------------------------------------------


class StatusTracker:
    """Builds `acquire-status.json` from each cycle and writes it atomically.

    A low-space warning stays active until a later reading of the same root recovers, also
    across restarts (it is read back from the previous file), as does the backup slot.
    `backup` is filled by the backup step: `{"last_time": iso | None, "result": str | None,
    "pending": bool, "last_ok": iso | None, "config_sha": str | None}` (the last attempt, its
    outcome, whether a backup is still owed, and the time and configuration hash of the last
    successful backup).

    It also remembers, for this process only, the robot's open `FRC_TBD_` wpilogs: each is
    warned about once, and one that vanishes from a later listing without having been pulled
    (`pulled`, by remote path) or renamed is reported once as deleted by robot code.
    """

    def __init__(self, path: Path, pulled: Callable[[str], bool] | None = None) -> None:
        self.path = path
        self._pulled = pulled or (lambda _path: False)
        self._tbd_seen: dict[str, dict[str, Any]] = {}  # path -> host, size, seen
        self._tbd_lost: list[dict[str, Any]] = []
        self._last_wpilogs: set[str] = set()
        self._low_space: list[dict[str, Any]] = []
        self.backup: dict[str, Any] = {
            "last_time": None, "result": None, "pending": False, "last_ok": None,
            "config_sha": None,
        }  # fmt: skip
        self._derive_error: str | None = None
        self.derive_pending = False  # owed by an earlier run
        self._report_error: str | None = None
        self.report_pending = False  # a Replay build owed by an earlier run
        previous = read_status(path)
        if previous is not None and previous.get("version") == STATUS_VERSION:
            try:
                self._restore(previous)
            except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
                log.warning("ignoring malformed acquire status %s", path)
        self.status: dict[str, Any] = {}

    def _restore(self, previous: dict[str, Any]) -> None:
        low_space = [
            {"kind": "low-space", "host": str(w["host"]), "root": str(w["root"]),
             "free_bytes": int(w["free_bytes"])}
            for w in previous.get("warnings") or []
            if w.get("kind") == "low-space"
        ]  # fmt: skip
        backup = previous.get("backup") or {}
        derive = previous.get("derive") or {}
        error = derive.get("error")
        report = previous.get("report") or {}  # absent before the watch built Replay data
        report_error = report.get("error")
        self._low_space = low_space
        self.backup = {
            "last_time": backup.get("last_time"),
            "result": backup.get("result"),
            "pending": bool(backup.get("pending")),
            "last_ok": last_ok(backup),
            "config_sha": None if backup.get("config_sha") is None else str(backup["config_sha"]),
        }
        self._derive_error = None if error is None else str(error)
        self.derive_pending = bool(derive.get("pending"))
        self._report_error = None if report_error is None else str(report_error)
        self.report_pending = bool(report.get("pending"))

    def _track_tbd(self, result: CycleResult) -> None:
        for s in result.sources:
            if s.kind != "robot" or s.listed_wpilogs is None:  # unreachable: changes nothing
                continue
            listed, active = s.listed_wpilogs, set(s.tbd_active)
            for path, seen in list(self._tbd_seen.items()):
                if path in active:
                    seen["size"] = listed.get(path, seen["size"])
                    continue
                del self._tbd_seen[path]  # still listed but closed: robot code stopped
                if path in listed or self._pulled(path) or self._renamed(path, seen, listed):
                    continue
                log.warning(
                    "robot %s: %s was deleted by robot code before it could be pulled", s.id, path
                )
                self._tbd_lost.insert(0, {"host": s.id, "path": path, "seen": seen["seen"]})
            for path in s.tbd_active:
                if path not in self._tbd_seen:
                    log.warning("robot %s: %s is still named FRC_TBD_; %s", s.id, path, TBD_ADVICE)
                    self._tbd_seen[path] = {
                        "host": s.id, "size": listed.get(path, 0), "seen": result.started,
                    }  # fmt: skip
            self._last_wpilogs = set(listed)
        del self._tbd_lost[TBD_LOST_MAX:]

    def _renamed(self, path: str, seen: dict[str, Any], listed: dict[str, int]) -> bool:
        """A new wpilog in the same folder, at least as large: the DS connected and WPILib
        renamed the log (a new path), not a deletion."""
        folder = posixpath.dirname(path)
        return any(
            posixpath.dirname(p) == folder and p not in self._last_wpilogs and size >= seen["size"]
            for p, size in listed.items()
        )

    def record(self, result: CycleResult) -> dict[str, Any]:
        self._track_tbd(result)
        # A warning clears only when that root got a fresh reading. One robot answers on several
        # addresses, so it is keyed by root; `host` is the last address that reported it.
        read = {r.root for r in result.space_readings} | {w.root for w in result.low_space}
        self._low_space = [w for w in self._low_space if w["root"] not in read] + [
            {"kind": "low-space", "host": w.host, "root": w.root, "free_bytes": w.free_bytes}
            for w in result.low_space
        ]
        derive = result.derive
        if derive is not None and derive.returncode is not None:
            self._derive_error = (
                None
                if derive.returncode == 0
                else f"exit {derive.returncode}: {derive.output[-DERIVE_ERROR_CHARS:]}"
            )
        elif not result.derive_pending:
            self._derive_error = None
        report = result.report
        if report is not None and report.returncode == 0:
            self._report_error = None
        elif report is not None and report.returncode not in (None, REPORT_LOCKED):
            self._report_error = f"exit {report.returncode}: {report.output[-DERIVE_ERROR_CHARS:]}"
        elif not result.report_pending:
            self._report_error = None
        ingest = result.ingest
        self.status = {
            "version": STATUS_VERSION,
            "last_cycle": {
                "started": result.started,
                "finished": result.finished,
                "stopped": result.stopped,
            },
            "sources": [
                {
                    "kind": s.kind,
                    "id": s.id,
                    "label": s.label,
                    "status": s.status.value,
                    "error": s.error,
                    "transfers": _count(t.status.value for t in s.transfers),
                    "unstable": s.unstable,
                    "skipped_active": s.skipped_active,
                }
                for s in result.sources
            ],
            "skipped_volumes": [
                {"id": v.volume.id, "label": v.volume.label, "reason": v.reason.value}
                for v in result.skipped_volumes
            ],
            "warnings": self._low_space
            + [{"kind": "size-verified", "host": h} for h in result.size_verified_hosts]
            + [
                {"kind": "tbd-active", "host": seen["host"], "path": path}
                for path, seen in self._tbd_seen.items()
            ],
            "tbd_lost": [dict(lost) for lost in self._tbd_lost],
            "failed_files": [
                {
                    "source_kind": row["source_kind"],
                    "source": row["source_id"],
                    "path": row["remote_path"],
                    "reason": row["reason"],
                    "attempts": row["attempts"],
                }
                for row in result.failed_pulls
            ],
            "inbox": _count(f.outcome.value for f in result.inbox),
            "ingest": None
            if ingest is None
            else {
                "returncode": ingest.returncode,
                "crashed": ingest.crashed,
                "stopped": ingest.stopped,
            },
            "derive": {"pending": result.derive_pending, "error": self._derive_error},
            "report": {"pending": result.report_pending, "error": self._report_error},
            "errors": list(result.errors),
            "backup": self.backup,
        }
        return self.status

    def write(self) -> bool:
        """Write the status atomically; an unwritable file is logged, never raised."""
        try:
            write_json_atomic(self.path, self.status)
        except OSError as exc:
            log.error("cannot write acquire status %s: %s", self.path, exc)
            return False
        return True


def _count(values: Iterable[str]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for value in values:
        counts[value] = counts.get(value, 0) + 1
    return counts


def write_json_atomic(path: Path, data: dict[str, Any]) -> None:
    """A temp file in the same directory, then `os.replace` (atomic on all three OSes)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        tmp.replace(path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def record_backup(path: Path, backup: dict[str, Any]) -> None:
    """Set the backup slot of the status file (a manual `flashpoint backup`); hold the lock."""
    status = read_status(path)
    if status is None or status.get("version") != STATUS_VERSION:
        status = {"version": STATUS_VERSION}
    status["backup"] = backup
    write_json_atomic(path, status)


def read_status(path: Path) -> dict[str, Any] | None:
    """The last written status; None when there is none or it cannot be read."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def _source_name(kind: str, name: str | None) -> str:
    # An unreachable robot or a failed volume detection has no name.
    return f"{kind} {name}" if name else kind


def _skipped_line(label: str | None, volume_id: str | None, reason: str) -> str:
    """`volume DataVault: not scanned (holds the lake)`, for the dry run and `doctor`."""
    text = {r.value: t for r, t in SKIP_REASON_TEXT.items()}.get(reason, reason)
    return f"{_source_name('volume', label or volume_id)}: not scanned ({text})"


class StatusFormatError(ValueError):
    """The status file is from another version or not in the expected shape."""


def _dicts(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list) or not all(isinstance(v, dict) for v in value):
        raise StatusFormatError(f"expected a list of objects, got {value!r:.60}")
    return value


def _dict(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise StatusFormatError(f"expected an object, got {value!r:.60}")
    return value


def _warning_line(w: dict[str, Any]) -> str:
    if w.get("kind") == "low-space":
        free = w.get("free_bytes", "?")
        return f"low-space {w.get('host', '?')} {w.get('root', '?')}: {free} bytes free"
    if w.get("kind") == "tbd-active":
        where = f"{w.get('host', '?')} {w.get('path', '?')}"
        return f"tbd-active {where}: still named FRC_TBD_; {TBD_ADVICE}"
    return f"{w.get('kind', '?')} {w.get('host', '')}".rstrip()


def describe_status(status: dict[str, Any]) -> list[str]:
    """Lines for `flashpoint doctor`; `StatusFormatError` for an unknown or malformed file."""
    if status.get("version") != STATUS_VERSION:
        raise StatusFormatError(
            f"status version {status.get('version')!r}, expected {STATUS_VERSION}"
        )
    cycle = _dict(status.get("last_cycle"))
    stopped = " (stopped)" if cycle.get("stopped") else ""
    lines = [f"last cycle {cycle.get('finished') or cycle.get('started') or '?'}{stopped}"]
    for s in _dicts(status.get("sources", [])):
        name = _source_name(str(s.get("kind", "?")), s.get("label") or s.get("id"))
        error = f" ({s['error']})" if s.get("error") else ""
        moved = ", ".join(f"{n} {k}" for k, n in sorted(_dict(s.get("transfers")).items()))
        lines.append(f"{name}: {s.get('status', '?')}{error}{f'; {moved}' if moved else ''}")
    lines += [  # absent before acquire-volume-exclusions
        _skipped_line(v.get("label"), v.get("id"), str(v.get("reason", "?")))
        for v in _dicts(status.get("skipped_volumes", []))
    ]
    lines += [_warning_line(w) for w in _dicts(status.get("warnings", []))]
    for f in _dicts(status.get("failed_files", [])):
        where = f"{f.get('source_kind', '?')} {f.get('source', '?')} {f.get('path', '?')}"
        lines.append(f"failed {where}: {f.get('reason')}")
    for x in _dicts(status.get("tbd_lost", [])):  # absent before acquire-robot-active-logs
        where = f"{x.get('host', '?')} {x.get('path', '?')}"
        seen = f" (seen {x['seen']})" if x.get("seen") else ""
        lines.append(f"lost {where}: deleted by robot code before it could be pulled{seen}")
    derive = _dict(status.get("derive"))
    if derive.get("error"):
        lines.append(f"derive error: {derive['error']}")
    elif derive.get("pending"):
        lines.append("derive pending")
    report = _dict(status.get("report"))
    if report.get("error"):
        lines.append(f"Replay build error: {report['error']}")
    if report.get("pending"):
        lines.append("Replay build pending")
    errors = status.get("errors", [])
    lines += [f"error: {e}" for e in (errors if isinstance(errors, list) else [errors])]
    backup = _dict(status.get("backup"))
    if backup.get("last_time"):
        lines.append(f"last backup {backup['last_time']}: {backup.get('result')}")
    else:
        lines.append("last backup never")
    return lines


# --- the loop --------------------------------------------------------------------------------


def run_acquire(
    config: AcquireConfig,
    lake: LakePaths,
    *,
    watch: bool = False,
    include_active: bool = False,
    dry_run: bool = False,
    stop: threading.Event | None = None,
    cycle: Cycle = run_cycle,
    connect: Connect = _connect,
    detect: Callable[[], list[volumes.Volume]] = volumes.detect,
    out: TextIO | None = None,
    config_root: Path | None = None,
) -> int:
    """`flashpoint acquire`: one cycle, a watch until stopped, or a dry run; the exit code.

    The watch's backup also covers the configuration files under `config_root`, when given.

    Without `stop`, SIGINT/SIGTERM set an internal one. One-shot returns 0 for a normal cycle
    (also with no robot in range), `EXIT_ERRORS` when a step or source failed, and
    `EXIT_INTERRUPTED` when stopped; the watch returns 0 when stopped.
    """
    own_stop = stop is None
    stop = stop or threading.Event()
    with stop_on_signals(stop) if own_stop else contextlib.nullcontext():
        if dry_run:
            return _dry_run(
                config, lake, stop, include_active, cycle, connect, detect, out, config_root
            )
        lock = AcquireLock(lake.meta / LOCK_FILE)
        try:
            lock.acquire()
        except LockHeldError as exc:
            print(exc, file=sys.stderr)  # noqa: T201 - the watch command's own terminal output
            return EXIT_LOCKED
        try:
            return _loop(
                config, lake, stop, watch, include_active, cycle, connect, detect, config_root
            )
        finally:
            lock.release()


def _loop(
    config: AcquireConfig,
    lake: LakePaths,
    stop: threading.Event,
    watch: bool,
    include_active: bool,
    cycle: Cycle,
    connect: Connect,
    detect: Callable[[], list[volumes.Volume]],
    config_root: Path | None,
) -> int:
    def sleep(seconds: float) -> None:  # settle waits end early on a stop
        stop.wait(seconds)

    sweep_parts(lake.inbox)  # under the lock: no other acquire is writing one
    pulls = PullLedger(lake.ledger)
    media = RemovableMedia.from_config(
        config, pulls, lake.inbox, sleep=sleep, detect=detect, lake_root=lake.root,
        config_root=config_root,
    )  # fmt: skip
    tracker = StatusTracker(lake.status, pulled=pulls.was_pulled)
    derive_pending, report_pending = tracker.derive_pending, tracker.report_pending
    # Backup belongs to the watch; a one-shot acquire leaves it to `flashpoint backup`.
    backup = (
        BackupSchedule(config.backup, lake, tracker, stop, config_root=config_root)
        if watch
        else None
    )
    try:
        while True:
            started = time.monotonic()
            result = cycle(
                config, lake, pulls, media, stop=stop, include_active=include_active,
                sleep=sleep, connect=connect, derive_pending=derive_pending, backup=backup,
                report_pending=report_pending,
            )  # fmt: skip
            derive_pending, report_pending = result.derive_pending, result.report_pending
            tracker.record(result)
            tracker.write()
            _log_summary(result)
            if not watch or stop.is_set():
                break
            # Start to start: a long cycle (a big pull) is followed by the next one at once.
            stop.wait(max(0.0, started + config.poll_s - time.monotonic()))
            if stop.is_set():
                break
    finally:
        pulls.close()
    if watch:
        return 0
    if result.stopped:
        return EXIT_INTERRUPTED
    failed = result.errors or any(s.status == SourceStatus.ERROR for s in result.sources)
    return EXIT_ERRORS if failed or (result.ingest and result.ingest.crashed) else 0


def _log_summary(result: CycleResult) -> None:
    moved = _counts(TransferStatus, (t.status for s in result.sources for t in s.transfers))
    inbox = _counts(InboxOutcome, (f.outcome for f in result.inbox))
    sources = ", ".join(
        f"{_source_name(s.kind, s.label or s.id)} {s.status.value}" for s in result.sources
    )
    log.info(
        "cycle done%s: %s; transfers %s; inbox %s",
        " (stopped)" if result.stopped else "",
        sources or "no sources",
        moved or "none",
        inbox or "empty",
    )


def _counts(kinds: type[_Status], values: Iterable[_Status]) -> str:
    """`<n> <status>` pairs joined by `, `, in the enum's definition order; "" when none."""
    counts = _count(values)
    return ", ".join(f"{counts[kind]} {kind}" for kind in kinds if kind in counts)


def _dry_run(
    config: AcquireConfig,
    lake: LakePaths,
    stop: threading.Event,
    include_active: bool,
    cycle: Cycle,
    connect: Connect,
    detect: Callable[[], list[volumes.Volume]],
    out: TextIO | None,
    config_root: Path | None,
) -> int:
    """List what would be pulled; nothing under the lake is created or modified.

    The pull ledger is read from a copy, because opening it in place would create the file on
    a fresh lake (or the pulls table on an old one) and touch SQLite's shared-memory file.
    """
    out = out or sys.stdout

    def sleep(seconds: float) -> None:
        stop.wait(seconds)

    with tempfile.TemporaryDirectory(prefix="flashpoint-dry-run-") as scratch:
        copy = Path(scratch) / lake.ledger.name
        if lake.ledger.is_file():
            _copy_ledger(lake.ledger, copy)
        pulls = PullLedger(copy)
        try:
            media = RemovableMedia.from_config(
                config, pulls, lake.inbox, sleep=sleep, detect=detect, lake_root=lake.root,
                config_root=config_root,
            )  # fmt: skip
            result = cycle(
                config, lake, pulls, media, stop=stop, include_active=include_active,
                dry_run=True, sleep=sleep, connect=connect,
            )  # fmt: skip
        finally:
            pulls.close()
    total = 0
    for s in result.sources:
        name = _source_name(s.kind, s.label or s.id)
        error = f" ({s.error})" if s.error else ""
        print(f"{name}: {s.status.value}{error}, {len(s.planned)} to copy", file=out)
        for planned in s.planned:
            print(f"  {planned.source}  {planned.path}  {planned.size} bytes", file=out)
            total += planned.size
        for path in s.tbd_active:
            print(f"  WARNING {path}: still named FRC_TBD_; {TBD_ADVICE}.", file=out)
    for v in result.skipped_volumes:
        print(_skipped_line(v.volume.label, v.volume.id, v.reason.value), file=out)
    count = sum(len(s.planned) for s in result.sources)
    print(f"dry run: {count} file(s), {total} bytes would be copied; nothing changed", file=out)
    if result.stopped:
        return EXIT_INTERRUPTED
    failed = result.errors or any(s.status == SourceStatus.ERROR for s in result.sources)
    return EXIT_ERRORS if failed else 0


def _copy_ledger(ledger: Path, copy: Path) -> None:
    """A consistent copy through SQLite's backup API, from a read-only connection.

    An empty or missing `-wal` file means every commit is in the main file and nothing is
    writing: `immutable=1` then reads it without creating or touching `-wal` and `-shm`. A
    non-empty one holds commits (a running watch owns it): a plain read-only connection reads
    them too, sharing the `-shm` index the writer already maintains.
    """
    wal = ledger.with_name(ledger.name + "-wal")
    try:
        live = wal.stat().st_size > 0
    except FileNotFoundError:
        live = False
    query = "mode=ro" if live else "mode=ro&immutable=1"
    source = sqlite3.connect(
        f"{ledger.resolve().as_uri()}?{query}", uri=True, timeout=BUSY_TIMEOUT_MS / 1000
    )
    try:
        target = sqlite3.connect(copy)
        try:
            source.backup(target)
        finally:
            target.close()
    finally:
        source.close()
