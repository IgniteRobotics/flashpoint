"""The lake's activity journal: what each import step starts, does and ends.

Every import step (ingest and rebuild, derive, the Replay build, the acquire watch's cycles)
appends JSON lines to `<lake>/meta/activity.jsonl` through a `Run`. A step started by another
step finds its parent's run id and trigger in the environment (`child_env`), so one import reads
as one story. Writes take a short lock and never fail an import: a journal that can't be
written costs one warning. `ActivityReader` folds the journal into imports for the served app.

Spec: import-activity. Design: live-import-updates D-a to D-e.
"""

import contextlib
import json
import os
import secrets
import signal
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import FrameType
from typing import Any

JOURNAL = "activity.jsonl"
LOCK = "activity.lock"
VERSION = 1
ROTATE_BYTES = 5 * 1024 * 1024
KEEP_PARTS = 3
ALIVE_S = 15.0
INTERRUPTED_S = 60.0
LOCK_TIMEOUT_S = 2.0
PARENT_ENV = "FLASHPOINT_ACTIVITY_PARENT"
TRIGGER_ENV = "FLASHPOINT_ACTIVITY_TRIGGER"
MAX_IMPORTS = 200  # imports the reader keeps in memory
_LOCK_POLL_S = 0.01
_ALIVE_POLL_S = 1.0
_STOP_SIGNALS = ("SIGTERM", "SIGBREAK")  # SIGBREAK: Windows CTRL_BREAK_EVENT (acquire's stop)
_ENV_LOCK = threading.Lock()


def _utcnow() -> datetime:
    return datetime.now(UTC)


def format_at(when: datetime) -> str:
    """UTC, ISO 8601 with milliseconds: `2026-12-05T18:00:01.234Z`."""
    utc = when.astimezone(UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"


def parse_at(text: str) -> datetime | None:
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None


def journal_path(meta: Path) -> Path:
    return meta / JOURNAL


def _part(meta: Path, n: int) -> Path:
    return meta / f"activity.{n}.jsonl"


def journal_parts(meta: Path) -> list[Path]:
    """The journal's files that exist, oldest first (`.3`, `.2`, `.1`, then the current one)."""
    paths = [_part(meta, n) for n in range(KEEP_PARTS, 0, -1)] + [journal_path(meta)]
    return [p for p in paths if p.is_file()]


# --- the lock ------------------------------------------------------------------------------

if sys.platform == "win32":
    import msvcrt

    def _try_lock(fd: int) -> bool:
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        except OSError:
            return False
        return True

    def _unlock(fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)

else:
    import fcntl

    def _try_lock(fd: int) -> bool:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return False
        return True

    def _unlock(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_UN)


@contextlib.contextmanager
def journal_lock(meta: Path, timeout: float | None = None) -> Iterator[bool]:
    """Hold `meta/activity.lock` (an OS lock, dropped if the holder dies). Yields False, holding
    nothing, when it isn't free within `timeout` (default `LOCK_TIMEOUT_S`) or can't be opened."""
    wait = LOCK_TIMEOUT_S if timeout is None else timeout
    try:
        meta.mkdir(parents=True, exist_ok=True)
        fd = os.open(meta / LOCK, os.O_RDWR | os.O_CREAT, 0o644)
    except OSError:
        yield False
        return
    try:
        deadline = time.monotonic() + wait
        locked = _try_lock(fd)
        while not locked and time.monotonic() < deadline:
            time.sleep(_LOCK_POLL_S)
            locked = _try_lock(fd)
        try:
            yield locked
        finally:
            if locked:
                with contextlib.suppress(OSError):
                    _unlock(fd)
    finally:
        os.close(fd)


def _rotate(meta: Path) -> None:
    oldest = _part(meta, KEEP_PARTS)
    oldest.unlink(missing_ok=True)
    for n in range(KEEP_PARTS - 1, 0, -1):
        if _part(meta, n).is_file():
            _part(meta, n).replace(_part(meta, n + 1))
    journal_path(meta).replace(_part(meta, 1))


def _append(meta: Path, line: str) -> None:
    """Append one line (under the caller's lock), rotating first when the journal is full and
    starting on a fresh line when a killed writer left half of one."""
    path = journal_path(meta)
    try:
        size = path.stat().st_size
    except FileNotFoundError:
        size = 0
    if size and size >= ROTATE_BYTES:
        _rotate(meta)
        size = 0
    data = line.encode("utf-8")
    if size:
        with path.open("rb") as f:
            f.seek(-1, os.SEEK_END)
            if f.read(1) != b"\n":
                data = b"\n" + data
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, data)
    finally:
        os.close(fd)


# --- reading -------------------------------------------------------------------------------


def _event(text: str) -> dict[str, Any] | None:
    try:
        event = json.loads(text)
    except ValueError:
        return None
    if not isinstance(event, dict) or event.get("v") != VERSION:
        return None
    if not isinstance(event.get("run"), str) or not isinstance(event.get("kind"), str):
        return None
    return event


def _parse(data: bytes) -> list[dict[str, Any]]:
    events = []
    for raw in data.split(b"\n"):
        if raw.strip():
            event = _event(raw.decode("utf-8", errors="replace"))
            if event is not None:
                events.append(event)
    return events


def read_journal(meta: Path) -> list[dict[str, Any]]:
    """Every readable event in the journal and its parts, oldest first. Malformed, foreign and
    half-written lines are skipped."""
    events: list[dict[str, Any]] = []
    for path in journal_parts(meta):
        try:
            data = path.read_bytes()
        except OSError:
            continue
        events += _parse(data)
    return events


# --- writing -------------------------------------------------------------------------------


@contextlib.contextmanager
def trigger_env(trigger: str) -> Iterator[None]:
    """Run the block with this process's environment naming `trigger` and no parent, so a child
    started in it (any spawner) is a root of that trigger. Serialised across threads."""
    with _ENV_LOCK:
        saved = {k: os.environ.get(k) for k in (PARENT_ENV, TRIGGER_ENV)}
        os.environ[TRIGGER_ENV] = trigger
        os.environ.pop(PARENT_ENV, None)
        try:
            yield
        finally:
            for key, value in saved.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value


def _warn_stderr(message: str) -> None:
    sys.stderr.write(message + "\n")


class Run:
    """One run of one step, written to the lake's journal.

    `environ` (default: this process's) supplies the parent run and trigger a parent step set
    with `child_env`; `trigger` names a root's trigger (`acquire`). `alive` starts a daemon
    thread that writes `alive` after `ALIVE_S` without another event. `signals` makes SIGTERM
    (SIGBREAK on Windows) end the run as `stopped` before the signal's usual effect; the acquire
    watch handles its own signals and turns it off.
    """

    def __init__(
        self,
        meta: Path,
        step: str,
        *,
        trigger: str | None = None,
        environ: Mapping[str, str] | None = None,
        now: Callable[[], datetime] = _utcnow,
        monotonic: Callable[[], float] = time.monotonic,
        alive: bool = True,
        signals: bool = True,
        warn: Callable[[str], None] = _warn_stderr,
    ) -> None:
        env = os.environ if environ is None else environ
        self.meta = meta
        self.step = step
        self.parent: str | None = env.get(PARENT_ENV) or None
        self.trigger = trigger or env.get(TRIGGER_ENV) or "manual"
        self.id = now().astimezone(UTC).strftime("%Y%m%dT%H%M%S") + "-" + secrets.token_hex(3)
        self._now = now
        self._monotonic = monotonic
        self._alive = alive
        self._signals = signals
        self._warn = warn
        self._warned = False
        self._write_lock = threading.Lock()
        self._last = monotonic()
        self._started = False
        self._ended = False
        self._stop = threading.Event()
        self._previous: dict[int, Any] = {}
        self._notes: dict[str, Any] = {}

    # --- events ---

    def event(self, kind: str, **fields: Any) -> None:
        line = {
            "v": VERSION,
            "at": format_at(self._now()),
            "step": self.step,
            "run": self.id,
            "parent": self.parent,
            "trigger": self.trigger,
            "kind": kind,
            **fields,
        }
        text = json.dumps(line, ensure_ascii=False, default=str) + "\n"
        with self._write_lock:
            self._last = self._monotonic()
            self._write(text)

    def _write(self, text: str) -> None:
        reason: str | None = None
        with journal_lock(self.meta) as locked:
            if not locked:
                reason = "the journal stayed locked"
            else:
                try:
                    _append(self.meta, text)
                except OSError as exc:
                    reason = exc.strerror or str(exc)
        if reason is not None and not self._warned:
            self._warned = True
            self._warn(
                f"warning: cannot write the activity journal {journal_path(self.meta)}: {reason};"
                " the import goes on without it"
            )

    def start(self, **fields: Any) -> None:
        self._started = True
        self.event("run-start", **fields)
        if self._signals:
            self._install_signals()
        if self._alive:
            name = f"activity-{self.id}"
            threading.Thread(target=self._heartbeat, name=name, daemon=True).start()

    def note(self, **fields: Any) -> None:
        """Fields for this run's `run-end` (e.g. sessions rebuilt, match keys, an error)."""
        self._notes.update(fields)

    def end(self, outcome: str, **fields: Any) -> None:
        if self._ended:
            return
        self._ended = True
        self._stop.set()
        self.event("run-end", outcome=outcome, **{**self._notes, **fields})
        self._restore_signals()

    @property
    def ended(self) -> bool:
        return self._ended

    def beat(self) -> None:
        """Write `alive` when `ALIVE_S` passed without another event from this run."""
        if not self._started or self._ended:
            return
        if self._monotonic() - self._last >= ALIVE_S:
            self.event("alive")

    def _heartbeat(self) -> None:
        while not self._stop.wait(_ALIVE_POLL_S):
            self.beat()

    def child_env(self, base: Mapping[str, str] | None = None) -> dict[str, str]:
        """An environment for a child step: `base` (default: this process's) plus this run as
        its parent and this run's trigger."""
        env = dict(os.environ if base is None else base)
        env[PARENT_ENV] = self.id
        env[TRIGGER_ENV] = self.trigger
        return env

    # --- stop signals ---

    def _install_signals(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            return
        for name in _STOP_SIGNALS:
            signum = getattr(signal, name, None)
            if signum is None:
                continue
            try:
                self._previous[signum] = signal.signal(signum, self._on_stop)
            except (OSError, ValueError):
                continue

    def _restore_signals(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            return
        for signum, previous in self._previous.items():
            with contextlib.suppress(OSError, ValueError, TypeError):
                signal.signal(signum, previous)
        self._previous.clear()

    def _on_stop(self, signum: int, frame: FrameType | None) -> None:
        previous = self._previous.get(signum, signal.SIG_DFL)
        self.end("stopped")
        if callable(previous):
            previous(signum, frame)
            return
        if previous == signal.SIG_IGN:
            return
        signal.signal(signum, signal.SIG_DFL)
        os.kill(os.getpid(), signum)


# --- the reader ----------------------------------------------------------------------------


@dataclass
class _Pull:
    source: str
    label: str
    planned: int
    done: int = 0
    ended: bool = False


@dataclass
class _Run:
    id: str
    step: str
    parent: str | None
    trigger: str
    started: str | None = None
    last: datetime | None = None
    ended: str | None = None
    outcome: str | None = None
    start: dict[str, Any] = field(default_factory=dict)
    end: dict[str, Any] = field(default_factory=dict)
    files: list[dict[str, Any]] = field(default_factory=list)
    pulls: list[_Pull] = field(default_factory=list)
    pull_failures: list[dict[str, Any]] = field(default_factory=list)  # pulls that gave up


_STEP_PHASE = {"ingest": "importing", "rebuild": "importing", "derive": "deriving",
               "report": "building", "acquire": "importing"}  # fmt: skip


def _apply_pull(run: _Run, kind: str, event: dict[str, Any]) -> None:
    """A pull event: a source's planned files, one file done (a pull that gave up is also a
    problem of its import), or the source finished."""
    if kind == "pull-start":
        source, label = str(event.get("source") or ""), str(event.get("label") or "")
        run.pulls.append(_Pull(source, label, _int(event.get("files"))))
        return
    if kind == "pull-file" and event.get("result") == "failed":
        run.pull_failures.append(
            {"name": event.get("name"), "result": "failed", "reason": event.get("reason")}
        )
    pull = next((p for p in reversed(run.pulls) if p.label == event.get("label")), None)
    if pull is not None:
        if kind == "pull-file":
            pull.done += 1
        else:
            pull.ended = True


class ActivityReader:
    """The journal folded into imports (a root run and its descendants), read incrementally.

    `state()` reads what was appended since the last call (everything again after a rotation)
    and returns the imports in progress and the latest finished or interrupted ones. A run with
    no `run-end` whose import showed no life for `INTERRUPTED_S` (by its events' times against
    `now`) is interrupted.
    """

    def __init__(
        self,
        meta: Path,
        *,
        now: Callable[[], datetime] = _utcnow,
        max_imports: int | None = MAX_IMPORTS,
    ) -> None:
        self.meta = meta
        self._now = now
        self._max_imports = max_imports  # None: every import (the Imports view's history)
        self._identity: tuple[int, int] | None = None
        self._offset = 0
        self._runs: dict[str, _Run] = {}
        self._roots: dict[str, None] = {}  # root ids in order of appearance
        self._root: dict[str, str] = {}  # run id -> its import's root id
        self._members: dict[str, list[str]] = {}  # root id -> its runs' ids
        self._lock = threading.Lock()

    # --- reading ---

    def _reset(self) -> None:
        self._runs.clear()
        self._roots.clear()
        self._root.clear()
        self._members.clear()
        self._identity = None
        self._offset = 0

    def poll(self) -> None:
        with self._lock:
            self._poll()

    def _poll(self) -> None:
        current = journal_path(self.meta)
        try:
            st = current.stat()
        except OSError:
            if self._identity is not None:
                self._reset()
            if self._runs:
                return
            self._read_all()  # parts left with no current file
            return
        identity = (st.st_dev, st.st_ino)
        if identity != self._identity or st.st_size < self._offset:
            self._reset()
            self._read_all()
            return
        if st.st_size == self._offset:
            return
        try:
            with current.open("rb") as f:
                f.seek(self._offset)
                data = f.read()
        except OSError:
            return
        end = data.rfind(b"\n")
        if end < 0:
            return
        self._fold(_parse(data[: end + 1]))
        self._offset += end + 1

    def _read_all(self) -> None:
        parts = journal_parts(self.meta)
        for path in parts:
            try:
                data = path.read_bytes()
                st = path.stat()
            except OSError:
                continue
            if path.name == JOURNAL:
                end = data.rfind(b"\n")
                data = data[: end + 1] if end >= 0 else b""
                self._identity = (st.st_dev, st.st_ino)
                self._offset = len(data)
            self._fold(_parse(data))

    def _fold(self, events: list[dict[str, Any]]) -> None:
        for event in events:
            self._apply(event)
        while self._max_imports is not None and len(self._roots) > self._max_imports:
            oldest = next(iter(self._roots))
            del self._roots[oldest]
            for run_id in self._members.pop(oldest, []):
                self._runs.pop(run_id, None)
                self._root.pop(run_id, None)

    def _apply(self, event: dict[str, Any]) -> None:
        run_id = event["run"]
        run = self._runs.get(run_id)
        if run is None:
            parent = event.get("parent")
            run = _Run(
                run_id,
                str(event.get("step") or ""),
                parent if isinstance(parent, str) else None,
                str(event.get("trigger") or "manual"),
            )
            self._runs[run_id] = run
            # A parent always starts before its children; one rotated away makes this a root.
            root = self._root.get(run.parent, run_id) if run.parent else run_id
            self._root[run_id] = root
            self._members.setdefault(root, []).append(run_id)
            if root == run_id:
                self._roots[run_id] = None
        at = event.get("at")
        when = parse_at(at) if isinstance(at, str) else None
        if when is not None:
            run.last = when
        kind = event["kind"]
        extra = {k: v for k, v in event.items() if k not in _BASE_FIELDS}
        if kind == "run-start":
            run.started = at if isinstance(at, str) else None
            run.start = extra
        elif kind == "run-end":
            run.ended = at if isinstance(at, str) else ""
            run.outcome = str(event.get("outcome") or "ok")
            run.end = extra
        elif kind == "file":
            run.files.append(extra)
        elif kind in ("pull-start", "pull-file", "pull-end"):
            _apply_pull(run, kind, event)
        if run.started is None and isinstance(at, str):
            run.started = at

    # --- imports ---

    def _imports(self, limit: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Imports in progress, and the newest `limit` finished or interrupted ones."""
        now = self._now()
        current: list[dict[str, Any]] = []
        finished: list[dict[str, Any]] = []
        for root_id in reversed(self._roots):
            runs = [self._runs[r] for r in self._members.get(root_id, []) if r in self._runs]
            root = self._runs[root_id]
            if root.ended is not None and len(finished) >= limit:
                continue
            lives = [r.last for r in runs if r.last is not None]
            last = max(lives) if lives else None
            if root.ended is not None:
                finished.append(self._summary(root, runs, interrupted=False))
            elif last is not None and (now - last).total_seconds() > INTERRUPTED_S:
                finished.append(self._summary(root, runs, interrupted=True))
            else:
                current.append(self._progress(root, runs, now))
        return current, finished

    def state(self, limit: int = 10) -> dict[str, list[dict[str, Any]]]:
        self.poll()
        with self._lock:
            current, finished = self._imports(limit)
        return {"current": current, "recent": finished[:limit]}

    def recent(self, limit: int = 10) -> list[dict[str, Any]]:
        return self.state(limit)["recent"]

    def history(self, offset: int = 0, limit: int = 50, problems: bool = False) -> dict[str, Any]:
        """Every import, newest first, with its steps and files (import-status, "Activity
        list"); `problems` keeps the ones whose outcome is not `ok`, in progress excluded."""
        self.poll()
        now = self._now()
        with self._lock:
            imports = []
            for root_id in reversed(self._roots):
                runs = [self._runs[r] for r in self._members.get(root_id, []) if r in self._runs]
                imports.append(self._detail(self._runs[root_id], runs, now))
        if problems:
            imports = [i for i in imports if i["outcome"] not in ("ok", "running")]
        return {"imports": imports[offset : offset + limit], "total": len(imports),
                "offset": offset, "limit": limit}  # fmt: skip

    def _detail(self, root: _Run, runs: list[_Run], now: datetime) -> dict[str, Any]:
        lives = [r.last for r in runs if r.last is not None]
        silent = not lives or (now - max(lives)).total_seconds() > INTERRUPTED_S
        running = root.ended is None and not silent
        summary = self._summary(root, runs, interrupted=root.ended is None and silent)
        if running:
            summary["outcome"] = "running"
        ordered = sorted(runs, key=lambda r: r.started or "")
        steps = [
            {"step": r.step, "outcome": r.outcome, "started": r.started, "ended": r.ended,
             "duration_s": _duration(r.started, r.ended)}
            for r in ordered
        ]  # fmt: skip
        results: list[dict[str, Any]] = []
        for run in ordered:
            results += [{**f, "match": None, "pull": True} for f in run.pull_failures]
            if run.step in ("ingest", "rebuild"):
                results += [
                    {"name": f.get("name"), "result": f.get("result"), "reason": f.get("reason"),
                     "match": f.get("match"), "pull": False}
                    for f in run.files
                ]  # fmt: skip
        return {**summary, "duration_s": _duration(root.started, root.ended), "steps": steps,
                "file_results": results}  # fmt: skip

    def _progress(self, root: _Run, runs: list[_Run], now: datetime) -> dict[str, Any]:
        def live(r: _Run) -> bool:
            return r.ended is None and (
                r.last is None or (now - r.last).total_seconds() <= INTERRUPTED_S
            )

        open_runs = [r for r in runs if live(r)]
        phase, source, done, planned = _STEP_PHASE.get(root.step, "importing"), None, None, None
        by_step = {r.step: r for r in open_runs if r is not root}
        importing = next((r for r in open_runs if r.step in ("ingest", "rebuild")), None)
        pull = next((p for r in open_runs for p in reversed(r.pulls) if not p.ended), None)
        if "report" in by_step or (root.step == "report" and live(root)):
            phase = "building"
        elif "derive" in by_step or (root.step == "derive" and live(root)):
            phase = "deriving"
        elif importing is not None:
            phase = "importing"
            planned = _int(importing.start.get("files"))
            done = len(importing.files)
        elif pull is not None:
            phase = "pulling" if pull.source == "robot" else "copying"
            source, done, planned = pull.label, pull.done, pull.planned
        return {
            "id": root.id,
            "step": root.step,
            "trigger": root.trigger,
            "started": root.started,
            "phase": phase,
            "source": source,
            "done": done,
            "planned": planned,
        }

    def _summary(self, root: _Run, runs: list[_Run], interrupted: bool) -> dict[str, Any]:
        ordered = sorted(runs, key=lambda r: r.started or "")
        files, problems = _files(ordered)
        matches: list[str] = []
        for run in ordered:
            if run.step == "report" and run.outcome == "ok":
                keys = run.end.get("matches") or []
                matches += [k for k in keys if isinstance(k, str) and k not in matches]
        errors = [
            {"step": r.step, "error": str(r.end["error"])}
            for r in ordered
            if r.outcome == "failed" and r.end.get("error")
        ]
        derived = any(r.step == "derive" and r.outcome == "ok" for r in ordered)
        source = next((p.label for r in ordered for p in r.pulls), None)
        if interrupted:
            outcome = "interrupted"
        else:
            outcome = root.outcome or "ok"
            if outcome == "ok" and (problems or errors):
                outcome = "problems"
        return {
            "id": root.id,
            "step": root.step,
            "trigger": root.trigger,
            "started": root.started,
            "ended": None if interrupted else root.ended,
            "outcome": outcome,
            "source": source,
            "files": files,
            "problems": problems,
            "derived": derived,
            "matches": matches,
            "errors": errors,
        }


_BASE_FIELDS = frozenset({"v", "at", "step", "run", "parent", "trigger", "kind"})


def _files(runs: list[_Run]) -> tuple[dict[str, int], list[dict[str, Any]]]:
    """File counts and the failed or quarantined files across an import's ingest runs, with the
    files its pulls gave up on counted as failed."""
    files = {"ingested": 0, "failed": 0, "quarantined": 0, "skipped": 0}
    problems: list[dict[str, Any]] = []
    for run in runs:
        files["failed"] += len(run.pull_failures)
        problems += run.pull_failures
        if run.step not in ("ingest", "rebuild"):
            continue
        files["skipped"] += _int(run.start.get("skipped"))
        for f in run.files:
            result = f.get("result")
            if result == "success":
                files["ingested"] += 1
            elif result in ("failed", "quarantined"):
                files[str(result)] += 1
                problems.append(
                    {"name": f.get("name"), "result": result, "reason": f.get("reason")}
                )
    return files, problems


def _duration(started: str | None, ended: str | None) -> float | None:
    start = parse_at(started) if started else None
    end = parse_at(ended) if ended else None
    return (end - start).total_seconds() if start and end else None


def _int(value: Any) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) else 0
