"""One acquisition cycle: robot -> volumes -> ingest -> clear the inbox -> derive -> Replay build
-> backup.

A failure in one source never stops the others; every outcome lands in the `CycleResult`,
which the watch loop writes as the status. Ingest (`--no-derive`) and derive run as separate
subprocesses, each in its own process group, so the watch process stays small and a stop ends
everything they started. Derive is retried on later cycles until it succeeds
(`derive_pending`), so an inbox file can be cleared once ingested: raw storage holds it. The
Replay build (`flashpoint report`) follows a successful derive and is retried the same way
(`report_pending`). The backup step is a hook called last.
"""

import contextlib
import dataclasses
import logging
import os
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum, StrEnum
from pathlib import Path, PurePosixPath
from typing import Any

from flashpoint import config as flashpoint_config
from flashpoint.acquire.config import AcquireConfig
from flashpoint.acquire.pulls import PullLedger, PullStatus
from flashpoint.acquire.removable import (
    RemovableMedia,
    SkippedVolume,
    VolumeSelection,
    volume_source,
)
from flashpoint.acquire.robot import (
    LowSpaceWarning,
    RobotClient,
    SpaceReading,
    low_space_warnings,
)
from flashpoint.acquire.transfer import (
    ROBOT_ERRORS,
    WPILOG_SUFFIX,
    TransferResult,
    TransferStatus,
    pull_robot,
    select_robot_files,
    settle,
)
from flashpoint.activity import Run
from flashpoint.anomaly.restarts import restart_pending
from flashpoint.lake.ledger import INCOMPLETE_READ, Ledger, Stage
from flashpoint.lake.paths import LakePaths
from flashpoint.lake.raw import file_sha256

log = logging.getLogger(__name__)

_PULL_RESULT = {
    TransferStatus.VERIFIED: "verified",
    TransferStatus.SIZE_VERIFIED: "verified",
    TransferStatus.RETRY: "retry",
    TransferStatus.FAILED: "failed",
}


class _Activity:
    """The cycle's run in the lake's activity journal (import-activity). It starts on the first
    sign of work, so an idle cycle or a dry run writes nothing, and it is the parent of the
    ingest, derive and Replay build the cycle starts."""

    def __init__(self, lake: LakePaths, enabled: bool) -> None:
        self._meta = lake.meta
        self._enabled = enabled
        self.run: Run | None = None

    def ensure(self) -> None:
        if self._enabled and self.run is None:
            self.run = Run(self._meta, "acquire", trigger="acquire", environ={}, signals=False)
            self.run.start()

    def env(self) -> dict[str, str] | None:
        return None if self.run is None else self.run.child_env()

    def pull_start(self, source: str, label: str, files: int) -> None:
        self.ensure()
        if self.run is not None:
            self.run.event("pull-start", source=source, label=label, files=files)

    def pull_file(self, label: str, result: TransferResult) -> None:
        status = _PULL_RESULT.get(result.status)
        if self.run is not None and status is not None:
            name = PurePosixPath(result.source_path).name
            self.run.event("pull-file", label=label, name=name, result=status,
                           reason=result.reason)  # fmt: skip

    def pull_end(self, label: str, results: Sequence[TransferResult]) -> None:
        if self.run is not None:
            counts = Counter(_PULL_RESULT[r.status] for r in results if r.status in _PULL_RESULT)
            self.run.event("pull-end", label=label, counts=dict(counts))

    def eject(self, label: str) -> None:
        if self.run is not None:
            self.run.event("eject-ok", label=label)

    def end(self, result: "CycleResult", stopped: bool) -> None:
        if self.run is None:
            return
        problems = (
            result.errors
            or any(i.outcome == InboxOutcome.QUARANTINED for i in result.inbox)
            # A retry is tried again next cycle; only a pull that gave up needs someone.
            or any(t.status == TransferStatus.FAILED for s in result.sources for t in s.transfers)
            or (result.ingest is not None and result.ingest.returncode not in (0, None))
        )  # fmt: skip
        self.run.end("stopped" if stopped else ("problems" if problems else "ok"))


LOG_SUFFIXES = (".wpilog", ".hoot")  # what `flashpoint ingest` picks up (`.part` never matches)
INGEST_BATCH = 200  # explicit paths per ingest run
INGEST_ARGV_CHARS = 24_000  # per ingest command line; Windows stops at 32 KiB
_BYTES_PER_MB = 1024 * 1024
STOP_POLL_S = 0.2
TERMINATE_GRACE_S = 5.0
OUTPUT_TAIL_CHARS = 4000
_DONE_STAGES = (Stage.SUCCESS, Stage.QUARANTINED)
_LEDGER_UNTOUCHED = (TransferStatus.SKIPPED, TransferStatus.STOPPED)


class SourceStatus(StrEnum):
    OK = "ok"
    UNREACHABLE = "unreachable"  # no robot answered
    ERROR = "error"  # the step raised; `error` says what
    STOPPED = "stopped"


class InboxOutcome(StrEnum):
    SUCCESS = "success"  # ingested this cycle; removed
    QUARANTINED = "quarantined"  # quarantined this cycle; removed
    SKIPPED = "skipped"  # already in the ledger; removed
    KEPT = "kept"  # ingest crashed or left it unfinished; retried next cycle
    UNSTABLE = "unstable"  # a manual drop still changing; not ingested


@dataclass(frozen=True)
class PlannedFile:
    """A dry-run entry: what would be pulled or copied."""

    source: str  # robot host, or `usb-<label>`
    path: str  # remote path, or the path relative to the volume root
    size: int


@dataclass
class SourceOutcome:
    kind: str  # "robot" or "volume"
    id: str  # robot host, or volume UUID ("" when volume detection itself failed)
    label: str  # robot host, or volume label
    status: SourceStatus = SourceStatus.OK
    error: str | None = None
    transfers: list[TransferResult] = field(default_factory=list)
    planned: list[PlannedFile] = field(default_factory=list)  # dry run only
    unstable: int = 0  # changed during the settle wait; next cycle
    skipped_active: int = 0  # robot files still being written (no --include-active)
    tbd_active: list[str] = field(default_factory=list)  # active wpilogs still named FRC_TBD_
    # Every wpilog the robot listed (remote path -> size); None when it wasn't listed.
    listed_wpilogs: dict[str, int] | None = None


@dataclass(frozen=True)
class InboxFile:
    path: Path
    sha256: str
    origin: str  # "pull" (its hash is a recorded pull) or "manual" (dropped by hand)
    outcome: InboxOutcome


@dataclass
class IngestOutcome:
    returncode: int | None  # None when it could not start or was stopped
    crashed: bool  # non-zero exit with no ledger change: everything kept
    stopped: bool
    ledger_changed: bool
    output: str  # the tail of ingest's output


@dataclass
class DeriveOutcome:
    returncode: int | None  # None when it could not start or was stopped
    output: str  # the tail of derive's output


@dataclass
class CycleResult:
    started: str
    finished: str = ""
    dry_run: bool = False
    stopped: bool = False
    sources: list[SourceOutcome] = field(default_factory=list)
    # Detected but not scanned (the lake's or configuration's drive, exclude_volumes).
    skipped_volumes: list[SkippedVolume] = field(default_factory=list)
    low_space: list[LowSpaceWarning] = field(default_factory=list)
    space_readings: list[SpaceReading] = field(default_factory=list)  # roots whose df was read
    size_verified_hosts: list[str] = field(default_factory=list)
    inbox: list[InboxFile] = field(default_factory=list)
    ingest: IngestOutcome | None = None  # None: nothing to ingest, stopped, or dry run
    derive: DeriveOutcome | None = None  # None: no derive owed, stopped, or dry run
    derive_pending: bool = False  # derive still owed: pass it to the next run_cycle
    detect: DeriveOutcome | None = None  # None: no baseline restart pending (derive detects)
    report: DeriveOutcome | None = None  # None: no Replay build owed, derive failed, or stopped
    report_pending: bool = False  # Replay build still owed: pass it to the next run_cycle
    failed_pulls: list[dict[str, Any]] = field(default_factory=list)
    raw_changed: bool = False  # new files reached raw storage (for backup)
    ledger_changed: bool = False  # pulls, files or warnings changed (for backup)
    errors: list[str] = field(default_factory=list)  # non-source steps that raised

    def as_dict(self) -> dict[str, Any]:
        """JSON-ready: paths as strings, enums as their values."""
        converted = _jsonable(dataclasses.asdict(self))
        assert isinstance(converted, dict)
        return converted


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _jsonable(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_jsonable(v) for v in value]
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, Enum):
        return value.value
    return value


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _describe(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}"


def ingest_command(paths: Sequence[Path], lake: LakePaths) -> list[str]:
    return [
        sys.executable, "-m", "flashpoint", "ingest", *map(str, paths), "--lake", str(lake.root),
        "--no-derive",
    ]  # fmt: skip


def derive_command(lake: LakePaths) -> list[str]:
    return [sys.executable, "-m", "flashpoint", "derive", "--lake", str(lake.root)]


DETECT_LOCKED = 3  # `flashpoint detect`'s exit code when its lock is held (watch.EXIT_LOCKED)
REPORT_LOCKED = 3  # `flashpoint report`'s, likewise


def detect_command(lake: LakePaths) -> list[str]:
    return [sys.executable, "-m", "flashpoint", "detect", "--lake", str(lake.root)]


def report_command(lake: LakePaths) -> list[str]:
    return [sys.executable, "-m", "flashpoint", "report", "--lake", str(lake.root)]


IngestCommand = Callable[[Sequence[Path], LakePaths], list[str]]
DeriveCommand = Callable[[LakePaths], list[str]]
Connect = Callable[[AcquireConfig], RobotClient | None]


def _connect(config: AcquireConfig) -> RobotClient | None:
    return RobotClient.connect(config)


def run_cycle(
    config: AcquireConfig,
    lake: LakePaths,
    pulls: PullLedger,
    media: RemovableMedia,
    *,
    stop: threading.Event,
    include_active: bool = False,
    dry_run: bool = False,
    sleep: Callable[[float], None] = time.sleep,
    connect: Connect = _connect,
    ingest_command: IngestCommand = ingest_command,
    derive_command: DeriveCommand = derive_command,
    derive_pending: bool = False,
    backup: Callable[["CycleResult"], None] | None = None,
    detect_command: DeriveCommand = detect_command,
    report_command: DeriveCommand = report_command,
    report_pending: bool = False,
) -> CycleResult:
    """Run one cycle. A set `stop` skips every remaining step.

    `dry_run` connects and lists, then reports `planned` files per source; it transfers,
    ingests, clears, derives and backs up nothing. `derive_pending` is the previous cycle's
    `result.derive_pending`: derive runs when it is set or when ingest changed the ledger, and
    stays pending until it exits 0. `backup` is called last with the result (not on a dry run
    or a stop); g7 wires the rclone backup in here. Detection runs when a triage baseline
    restart is still pending (derive detects on its own; this catches a restart whose detect
    lost the lock to the watch's derive). `report_pending` is the previous cycle's
    `result.report_pending`: the Replay build runs after detection when it is set or when derive
    succeeded in this cycle, never in a cycle whose derive failed, and stays pending until it
    exits 0.
    """
    result = CycleResult(
        started=_now(),
        dry_run=dry_run,
        derive_pending=derive_pending,
        report_pending=report_pending,
    )
    activity = _Activity(lake, enabled=not dry_run)
    try:
        return _cycle(
            config, lake, pulls, media, result, activity, stop=stop,
            include_active=include_active, dry_run=dry_run, sleep=sleep, connect=connect,
            ingest_command=ingest_command, derive_command=derive_command, backup=backup,
            detect_command=detect_command, report_command=report_command,
        )  # fmt: skip
    finally:
        if activity.run is not None and not activity.run.ended:
            activity.end(result, stopped=True)


def _cycle(
    config: AcquireConfig,
    lake: LakePaths,
    pulls: PullLedger,
    media: RemovableMedia,
    result: CycleResult,
    activity: _Activity,
    *,
    stop: threading.Event,
    include_active: bool,
    dry_run: bool,
    sleep: Callable[[float], None],
    connect: Connect,
    ingest_command: IngestCommand,
    derive_command: DeriveCommand,
    backup: Callable[["CycleResult"], None] | None,
    detect_command: DeriveCommand,
    report_command: DeriveCommand,
) -> CycleResult:
    result.sources.append(
        _robot_step(
            config, pulls, lake, result, stop, include_active, dry_run, sleep, connect, activity
        )
    )
    if not stop.is_set():
        result.sources += _volume_step(media, result, stop, dry_run, activity)
    if not dry_run:
        _lake_steps(
            config, lake, pulls, result, activity, stop=stop, sleep=sleep,
            ingest_command=ingest_command, derive_command=derive_command,
            detect_command=detect_command, report_command=report_command,
        )  # fmt: skip
    activity.end(result, stopped=stop.is_set())
    if not dry_run:
        result.failed_pulls = pulls.failed()
        result.ledger_changed = result.ledger_changed or any(
            t.status not in _LEDGER_UNTOUCHED for s in result.sources for t in s.transfers
        )
    if backup is not None and not dry_run and not stop.is_set():
        try:
            backup(result)
        except Exception as exc:
            log.exception("backup step failed")
            result.errors.append(f"backup: {_describe(exc)}")
    result.stopped = stop.is_set()
    result.finished = _now()
    return result


def _lake_steps(
    config: AcquireConfig,
    lake: LakePaths,
    pulls: PullLedger,
    result: CycleResult,
    activity: _Activity,
    *,
    stop: threading.Event,
    sleep: Callable[[float], None],
    ingest_command: IngestCommand,
    derive_command: DeriveCommand,
    detect_command: DeriveCommand,
    report_command: DeriveCommand,
) -> None:
    """Inbox ingest, derive, detection and the Replay build: each step's failure is recorded
    in the result and never stops the steps after it."""
    if not stop.is_set():
        try:
            _inbox_step(config, lake, pulls, result, stop, sleep, ingest_command, activity)
        except Exception as exc:  # the cycle must still report
            log.exception("inbox ingest failed")
            result.errors.append(f"inbox: {_describe(exc)}")
    if result.derive_pending and not stop.is_set():
        activity.ensure()
        try:
            _derive_step(lake, result, stop, derive_command, activity.env())
        except Exception as exc:
            log.exception("derive step failed")
            result.errors.append(f"derive: {_describe(exc)}")
    if not stop.is_set():
        try:
            if restart_pending(lake):
                _detect_step(lake, result, stop, detect_command, activity.env())
        except Exception as exc:
            log.exception("detect step failed")
            result.errors.append(f"detect: {_describe(exc)}")
    derive_failed = result.derive is not None and result.derive.returncode != 0
    if result.report_pending and not derive_failed and not stop.is_set():
        try:
            _report_step(lake, result, stop, report_command, activity)
        except Exception as exc:
            log.exception("Replay build step failed")
            result.errors.append(f"report: {_describe(exc)}")


# --- sources -------------------------------------------------------------------------------


def _robot_step(
    config: AcquireConfig,
    pulls: PullLedger,
    lake: LakePaths,
    result: CycleResult,
    stop: threading.Event,
    include_active: bool,
    dry_run: bool,
    sleep: Callable[[float], None],
    connect: Connect,
    activity: _Activity,
) -> SourceOutcome:
    outcome = SourceOutcome("robot", "", "")
    try:
        client = connect(config)
        if client is None:
            outcome.status = SourceStatus.UNREACHABLE
            return outcome
        with client:
            outcome.id = outcome.label = client.host
            readings = client.free_space()
            result.space_readings += readings
            warnings = low_space_warnings(readings, config.low_space_mb)
            for w in warnings:
                log.warning(
                    "robot %s: low space on %s: %d MB free",
                    w.host,
                    w.root,
                    w.free_bytes // _BYTES_PER_MB,
                )
            result.low_space += warnings
            selection = select_robot_files(
                client, pulls, include_active=include_active, settle_s=config.settle_s, sleep=sleep
            )
            outcome.unstable = len(selection.unstable)
            outcome.skipped_active = len(selection.skipped_active)
            outcome.tbd_active = [f.remote_path for f in selection.tbd_active]
            outcome.listed_wpilogs = {
                f.remote_path: f.size
                for f in selection.listing
                if f.relpath.lower().endswith(WPILOG_SUFFIX)
            }
            if dry_run:
                outcome.planned = [
                    PlannedFile(client.host, f.remote_path, f.size) for f in selection.pull
                ]
                return outcome
            host = client.host
            if selection.pull:
                activity.pull_start("robot", host, len(selection.pull))
            try:
                outcome.transfers = pull_robot(
                    client, pulls, lake.inbox, selection, stop=stop,
                    on_result=lambda r: activity.pull_file(host, r),
                )  # fmt: skip
            finally:
                if selection.pull:
                    activity.pull_end(host, outcome.transfers)
        if any(t.status == TransferStatus.SIZE_VERIFIED for t in outcome.transfers):
            result.size_verified_hosts.append(outcome.id)
        if stop.is_set():
            outcome.status = SourceStatus.STOPPED
    except Exception as exc:  # one source never stops the others
        log.warning("robot step failed: %s", _describe(exc), exc_info=_unexpected(exc))
        outcome.status, outcome.error = SourceStatus.ERROR, _describe(exc)
    return outcome


def _unexpected(exc: BaseException) -> bool:
    return not isinstance(exc, ROBOT_ERRORS)


def _volume_step(
    media: RemovableMedia,
    result: CycleResult,
    stop: threading.Event,
    dry_run: bool,
    activity: _Activity,
) -> list[SourceOutcome]:
    try:
        selections, result.skipped_volumes = media.select()
    except Exception as exc:
        log.exception("removable volume detection failed")
        return [SourceOutcome("volume", "", "", SourceStatus.ERROR, _describe(exc))]
    outcomes: list[SourceOutcome] = []
    for selection in selections:
        outcomes.append(_volume_outcome(media, selection, stop, dry_run, activity))
        if stop.is_set():
            break
    return outcomes


def _volume_outcome(
    media: RemovableMedia,
    selection: VolumeSelection,
    stop: threading.Event,
    dry_run: bool,
    activity: _Activity,
) -> SourceOutcome:
    volume = selection.volume
    outcome = SourceOutcome("volume", volume.id, volume.label, unstable=len(selection.unstable))
    if dry_run:
        source = volume_source(volume)
        outcome.planned = [PlannedFile(source, f.relpath, f.size) for f in selection.pull]
        return outcome
    label = volume.label
    if selection.pull:
        activity.pull_start("volume", label, len(selection.pull))
    try:
        outcome.transfers = media.pull(
            [selection], stop=stop, on_result=lambda r: activity.pull_file(label, r),
            on_eject=lambda v: activity.eject(v.label),
        )  # fmt: skip
        if selection.pull:
            activity.pull_end(label, outcome.transfers)
        if stop.is_set():
            outcome.status = SourceStatus.STOPPED
    except Exception as exc:
        log.exception("volume %s failed", volume.label)
        outcome.status, outcome.error = SourceStatus.ERROR, _describe(exc)
    return outcome


# --- inbox: settle, ingest, clear ----------------------------------------------------------


@dataclass(frozen=True)
class _Ready:
    path: Path
    sha256: str
    origin: str
    include_active: bool
    was_done: bool  # already success/quarantined at this pipeline version before ingest


def _inbox_logs(inbox: Path) -> list[Path]:
    if not inbox.is_dir():
        return []
    found: list[Path] = []
    for directory, _dirs, files in os.walk(inbox):
        found.extend(
            Path(directory, name)
            for name in files
            if not name.startswith(".") and Path(name).suffix.lower() in LOG_SUFFIXES
        )
    return sorted(found)


def _stat_entries(paths: Sequence[Path]) -> Iterator[tuple[Path, int, int]]:
    for path in paths:
        try:
            st = path.stat()
        except FileNotFoundError:
            continue
        yield path, st.st_size, st.st_mtime_ns


def _inbox_step(
    config: AcquireConfig,
    lake: LakePaths,
    pulls: PullLedger,
    result: CycleResult,
    stop: threading.Event,
    sleep: Callable[[float], None],
    ingest_command: IngestCommand,
    activity: _Activity,
) -> None:
    pulled = {t.dest: t.sha256 for s in result.sources for t in s.transfers if t.sha256 is not None}
    files = _inbox_logs(lake.inbox)
    others = [p for p in files if p not in pulled]
    first = list(_stat_entries(others))
    settled = settle(first, lambda: _stat_entries(others), settle_s=config.settle_s, sleep=sleep)
    stable = {path for path, _size, _mtime in settled}
    unstable = [p for p in others if p not in stable]
    hashes: dict[Path, str] = {}
    for path in files:
        if path in pulled:
            hashes[path] = pulled[path]
        elif path in stable:
            try:
                hashes[path] = file_sha256(path)
            except FileNotFoundError:
                unstable.append(path)
    if not hashes:
        result.inbox += _unstable_entries(unstable)
        return
    ledger = Ledger(lake.ledger)
    try:
        ready = [_ready(path, sha, pulls, ledger) for path, sha in hashes.items()]
        # Only the settled paths, never the inbox directory: ingest would re-walk it and pick
        # up a drop that appeared after the settle wait. Files already done skip ingest.
        targets = [r.path for r in ready if not r.was_done]
        crashed = False
        if targets:
            activity.ensure()
            result.ingest = _run_ingest(targets, lake, ledger, stop, ingest_command,
                                        activity.env())  # fmt: skip
            changed = result.ingest.ledger_changed
            result.ledger_changed |= changed
            result.raw_changed |= changed and result.ingest.stopped  # stored before the stop
            result.derive_pending |= changed
            if result.ingest.stopped:
                return
            crashed = result.ingest.crashed
        for item in ready:
            kept = crashed and not item.was_done
            result.inbox.append(_settle_file(item, lake.inbox, ledger, result, kept))
    finally:
        ledger.close()
    result.inbox += _unstable_entries(unstable)


def _unstable_entries(paths: Sequence[Path]) -> list[InboxFile]:
    return [InboxFile(p, "", "manual", InboxOutcome.UNSTABLE) for p in paths]


def _ready(path: Path, sha: str, pulls: PullLedger, ledger: Ledger) -> _Ready:
    rows = pulls.query(
        "SELECT include_active FROM pulls WHERE sha256 = ? AND status IN (?, ?)",
        (sha, PullStatus.VERIFIED, PullStatus.SIZE_VERIFIED),
    )
    return _Ready(
        path=path,
        sha256=sha,
        origin="pull" if rows else "manual",
        include_active=any(r["include_active"] for r in rows),
        was_done=not ledger.needs_processing(sha, flashpoint_config.PIPELINE_VERSION),
    )


def _settle_file(
    item: _Ready, inbox: Path, ledger: Ledger, result: CycleResult, kept: bool
) -> InboxFile:
    """Clear one inbox file once the ledger has it as success or quarantined.

    Derive may still be pending; that is retried on its own, from the lake.
    """
    stage = ledger.stage(item.sha256)
    if kept or stage not in _DONE_STAGES:
        return InboxFile(item.path, item.sha256, item.origin, InboxOutcome.KEPT)
    if item.include_active:
        ledger.add_warning(item.sha256, INCOMPLETE_READ)
        result.ledger_changed = True
    if item.was_done:
        outcome = InboxOutcome.SKIPPED
    else:
        outcome = InboxOutcome(stage)
        result.raw_changed = True
    try:
        item.path.unlink(missing_ok=True)
    except OSError as exc:  # e.g. open elsewhere on Windows; cleared as skipped next cycle
        log.warning("cannot remove %s from the inbox: %s", item.path, exc)
    else:
        _prune(item.path.parent, inbox)
    return InboxFile(item.path, item.sha256, item.origin, outcome)


def _prune(directory: Path, inbox: Path) -> None:
    """Remove empty directories from `directory` up to, never including, the inbox root."""
    while directory != inbox and inbox in directory.parents:
        try:
            directory.rmdir()
        except OSError:
            return
        directory = directory.parent


def _data_version(ledger: Ledger) -> int:
    # Changes whenever another connection (the ingest subprocess) commits.
    return int(ledger.query("PRAGMA data_version")[0]["data_version"])


def _run_ingest(
    targets: Sequence[Path],
    lake: LakePaths,
    ledger: Ledger,
    stop: threading.Event,
    ingest_command: IngestCommand,
    env: dict[str, str] | None = None,
) -> IngestOutcome:
    before = _data_version(ledger)
    returncode: int | None = 0
    output: list[str] = []
    stopped = False
    for batch in _path_batches(targets, lake):
        code, text = run_subprocess(ingest_command(batch, lake), stop, env)
        output.append(text)
        if code is None:
            stopped = stop.is_set()
            returncode = None
            break
        if code != 0 and returncode == 0:
            returncode = code
    changed = _data_version(ledger) != before
    tail = "".join(output)[-OUTPUT_TAIL_CHARS:]
    crashed = not stopped and returncode != 0 and not changed
    if crashed:
        log.warning("ingest exited with %s and changed nothing; inbox kept\n%s", returncode, tail)
    return IngestOutcome(returncode, crashed, stopped, changed, tail)


def _path_batches(targets: Sequence[Path], lake: LakePaths) -> Iterator[list[Path]]:
    """Batches of at most `INGEST_BATCH` paths whose ingest command line stays within
    `INGEST_ARGV_CHARS`, measured as Windows quotes it. A path too long on its own still gets
    a run of its own.
    """
    budget = INGEST_ARGV_CHARS - len(subprocess.list2cmdline(ingest_command([], lake)))
    batch: list[Path] = []
    used = 0
    for path in targets:
        cost = len(subprocess.list2cmdline([str(path)])) + 1  # and the separating space
        if batch and (len(batch) == INGEST_BATCH or used + cost > budget):
            yield batch
            batch, used = [], 0
        batch.append(path)
        used += cost
    if batch:
        yield batch


def _derive_step(
    lake: LakePaths,
    result: CycleResult,
    stop: threading.Event,
    derive_command: DeriveCommand,
    env: dict[str, str] | None = None,
) -> None:
    code, text = run_subprocess(derive_command(lake), stop, env)
    tail = text[-OUTPUT_TAIL_CHARS:]
    result.derive = DeriveOutcome(code, tail)
    if code is not None:
        result.ledger_changed = True  # derive rewrites the derived tables
    if code == 0:
        result.derive_pending = False
        result.report_pending = True
    elif not stop.is_set():
        log.warning("derive exited with %s; retrying next cycle\n%s", code, tail)
        result.errors.append(f"derive: exit {code}")


def _detect_step(
    lake: LakePaths,
    result: CycleResult,
    stop: threading.Event,
    detect_command: DeriveCommand,
    env: dict[str, str] | None = None,
) -> None:
    code, text = run_subprocess(detect_command(lake), stop, env)
    result.detect = DeriveOutcome(code, text[-OUTPUT_TAIL_CHARS:])
    # Exit 3: another detect holds the lock; the restart stays pending for the next cycle.
    if code not in (0, None, DETECT_LOCKED) and not stop.is_set():
        log.warning("detect exited with %s; retrying next cycle", code)
        result.errors.append(f"detect: exit {code}")


def _report_step(
    lake: LakePaths,
    result: CycleResult,
    stop: threading.Event,
    report_command: DeriveCommand,
    activity: _Activity,
) -> None:
    if not (lake.meta / "sessions.parquet").is_file():
        result.report_pending = False  # nothing derived yet: nothing to build
        return
    activity.ensure()
    code, text = run_subprocess(report_command(lake), stop, activity.env())
    tail = text[-OUTPUT_TAIL_CHARS:]
    result.report = DeriveOutcome(code, tail)
    if code == 0:
        result.report_pending = False
    # Exit 3: another build holds the lock; the build stays owed for the next cycle.
    elif code != REPORT_LOCKED and not stop.is_set():
        log.warning("Replay build exited with %s; retrying next cycle\n%s", code, tail)
        result.errors.append(f"report: exit {code}")


def _new_process_group() -> dict[str, Any]:
    if sys.platform == "win32":
        return {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
    return {"start_new_session": True}


def _end_process_group(proc: "subprocess.Popen[str]") -> None:
    """Ask the whole group to stop, then kill whatever is left after the grace period."""
    if sys.platform == "win32":
        try:
            proc.send_signal(signal.CTRL_BREAK_EVENT)  # delivered to the whole process group
            proc.wait(TERMINATE_GRACE_S)
        except (OSError, subprocess.TimeoutExpired):
            # No console to deliver it through, or it did not stop in time.
            with contextlib.suppress(OSError):
                proc.kill()
            proc.wait()
        return
    with contextlib.suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGTERM)
    with contextlib.suppress(subprocess.TimeoutExpired):
        proc.wait(TERMINATE_GRACE_S)
    # The group id outlives the leader while any member is alive; kill stragglers too.
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(proc.pid, signal.SIGKILL)
    proc.wait()


def run_subprocess(
    argv: list[str], stop: threading.Event, env: dict[str, str] | None = None
) -> tuple[int | None, str]:
    """Run a child (ingest, derive, rclone) in its own process group; (exit code, output).
    `env` (default: this process's) links the child's activity run to the cycle's.

    None: it could not start, or the stop flag ended it (with everything it started).
    """
    try:
        proc = subprocess.Popen(  # noqa: S603 - argv is our own interpreter and paths
            argv,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            **_new_process_group(),
        )
    except OSError as exc:
        log.error("cannot start %s: %s", argv[:4], exc)
        return None, _describe(exc)
    try:
        while True:
            try:
                out, _ = proc.communicate(timeout=STOP_POLL_S)
                return proc.returncode, out or ""
            except subprocess.TimeoutExpired:
                if stop.is_set():
                    break
    except BaseException:
        # e.g. KeyboardInterrupt: never leave the group running (and writing the lake) behind.
        _end_group_and_close(proc)
        raise
    _end_group_and_close(proc)
    return None, ""


def _end_group_and_close(proc: "subprocess.Popen[str]") -> None:
    _end_process_group(proc)
    if proc.stdout is not None:
        proc.stdout.close()
