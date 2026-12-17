"""Read-only SSH/SFTP client for a roboRIO: discovery, log listing, remote hash, free space."""

import json
import logging
import posixpath
import shlex
import socket
import stat
import struct
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import paramiko
from paramiko.sftp import CMD_EXTENDED

from flashpoint.acquire.config import AcquireConfig
from flashpoint.config import cache_root

log = logging.getLogger(__name__)

DEFAULT_PORT = 22
TCP_TIMEOUT_S = 2.0
AUTH_TIMEOUT_S = 10.0
SFTP_TIMEOUT_S = 30.0
EXEC_TIMEOUT_S = 300.0  # sha256sum of a large hoot on the rio's slow flash
AUTH_ERROR_INTERVAL_S = 3600.0
LOG_SUFFIXES = (".wpilog", ".hoot")
KNOWN_ROBOTS_FILE = "known-robots.json"
COMMAND_NOT_FOUND = 127
SHA256_HEX_LEN = 64
_STATVFS_FORMAT = ">11Q"  # f_bsize, f_frsize, f_blocks, f_bfree, f_bavail, ...
_BYTES_PER_MB = 1024 * 1024
MAX_READ_REQUESTS = 32  # 32 x 32 KiB SFTP reads in flight: one 1 MiB transfer chunk
# Each root's real path, then every fd we may read. `ls` exits non-zero whenever another user's
# process is unreadable, so its status is ignored; only the ` -> target` tail is parsed.
_OPEN_FILES_COMMAND = (
    "for r in {roots}; do"
    ' printf \'root\\t%s\\t%s\\n\' "$r" "$(readlink -f -- "$r" 2>/dev/null)"; done;'
    " ls -l /proc/[0-9]*/fd/ 2>/dev/null"
)
_DELETED = " (deleted)"

OpenLogs = frozenset[tuple[str, str]]  # (configured root, relpath) of open log files


@dataclass(frozen=True)
class RemoteFile:
    """A log file on the robot: `root` as configured, `relpath` POSIX relative to it."""

    root: str
    relpath: str
    size: int
    mtime_ns: int

    @property
    def remote_path(self) -> str:
        return posixpath.join(self.root, self.relpath)


@dataclass(frozen=True)
class LowSpaceWarning:
    host: str
    root: str
    free_bytes: int


@dataclass(frozen=True)
class SpaceReading:
    """Free space read for one configured root (unreadable roots have no reading)."""

    host: str
    root: str
    free_bytes: int


def low_space_warning(
    host: str, root: str, free_bytes: int, threshold_mb: int
) -> LowSpaceWarning | None:
    """A warning when `free_bytes` is below the threshold; None means no warning (or cleared)."""
    if free_bytes < threshold_mb * _BYTES_PER_MB:
        return LowSpaceWarning(host, root, free_bytes)
    return None


def low_space_warnings(readings: list[SpaceReading], threshold_mb: int) -> list[LowSpaceWarning]:
    found = (low_space_warning(r.host, r.root, r.free_bytes, threshold_mb) for r in readings)
    return [w for w in found if w is not None]


def split_address(candidate: str) -> tuple[str, int]:
    """`host` or `host:port` to (host, port); the port defaults to 22."""
    host, sep, port = candidate.rpartition(":")
    if sep and port.isdigit():
        return host, int(port)
    return candidate, DEFAULT_PORT


class AuthErrorThrottle:
    """Allows one auth/session error per host per interval. Share one across cycles."""

    def __init__(
        self,
        clock: Callable[[], float] = time.monotonic,
        interval_s: float = AUTH_ERROR_INTERVAL_S,
    ) -> None:
        self._clock = clock
        self._interval_s = interval_s
        self._last: dict[str, float] = {}

    def should_log(self, host: str) -> bool:
        now = self._clock()
        last = self._last.get(host)
        if last is not None and now - last < self._interval_s:
            return False
        self._last[host] = now
        return True


_DEFAULT_THROTTLE = AuthErrorThrottle()


class KnownRobots:
    """Host key fingerprints by candidate address, in `<cache_root>/known-robots.json`."""

    def __init__(self, path: Path) -> None:
        self._path = path

    def _load(self) -> dict[str, str]:
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        if not isinstance(data, dict):
            return {}
        return {str(k): str(v) for k, v in data.items()}

    def check_and_record(self, host: str, fingerprint: str) -> None:
        """Record a new key; a changed key is replaced with a warning (reimaged rio)."""
        known = self._load()
        previous = known.get(host)
        if previous == fingerprint:
            return
        if previous is not None:
            log.warning(
                "host key for %s changed (%s -> %s); accepting it (robot reimaged?)",
                host,
                previous,
                fingerprint,
            )
        known[host] = fingerprint
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._path.with_name(self._path.name + ".tmp")
            tmp.write_text(json.dumps(known, indent=2, sort_keys=True), encoding="utf-8")
            tmp.replace(self._path)
        except OSError as exc:  # the record is informational; never block the robot on it
            log.warning("cannot record the host key in %s: %s", self._path, exc)


class RemoteReader:
    """A read-only remote file whose reads are pipelined in 32 KiB SFTP requests.

    Each `read(n)` requests exactly its own range (`readv`, at most `MAX_READ_REQUESTS` in
    flight) and waits for all of it, so nothing is outstanding between reads. A whole-file
    `prefetch()` would leave the rest of the file queued, and `close()` would block until the
    robot had streamed all of it, which breaks the stop bound.
    """

    def __init__(self, remote: paramiko.SFTPFile, size: int) -> None:
        self._remote = remote
        self._size = size
        self._pos = 0

    def read(self, size: int, /) -> bytes:
        length = min(size, self._size - self._pos)
        if length <= 0:
            return b""
        data = b"".join(self._remote.readv([(self._pos, length)], MAX_READ_REQUESTS))
        self._pos += len(data)
        return data

    def close(self) -> None:
        self._remote.close()


class RobotClient:
    """A connected robot. Only reads: listing, stat, `sha256sum` (under `nice`), `df`,
    `statvfs`."""

    def __init__(
        self,
        host: str,
        transport: paramiko.Transport,
        sftp: paramiko.SFTPClient,
        config: AcquireConfig,
    ) -> None:
        self.host = host
        self._transport = transport
        self._sftp = sftp
        self._config = config
        self._nice: bool | None = None  # whether the robot has `nice`, probed once

    @classmethod
    def connect(
        cls,
        config: AcquireConfig,
        *,
        known_robots: Path | None = None,
        throttle: AuthErrorThrottle | None = None,
        tcp_timeout: float = TCP_TIMEOUT_S,
        auth_timeout: float = AUTH_TIMEOUT_S,
    ) -> Self | None:
        """Connect to the first candidate that answers; None when no robot is reachable.

        An unreachable host is silent. An auth or session failure is logged at most once per
        host per hour (via `throttle`) and the next candidate is tried.
        """
        store = KnownRobots(known_robots or cache_root() / KNOWN_ROBOTS_FILE)
        gate = throttle or _DEFAULT_THROTTLE
        for candidate in config.robot_hosts():
            host, port = split_address(candidate)
            try:
                sock = socket.create_connection((host, port), timeout=tcp_timeout)
            except OSError as exc:
                log.debug("robot %s unreachable: %s", candidate, exc)
                continue
            try:
                return cls._open(candidate, sock, config, store, auth_timeout)
            except (paramiko.SSHException, OSError, EOFError) as exc:
                sock.close()
                if gate.should_log(candidate):
                    log.error("robot %s: cannot open a session: %s", candidate, exc)
        return None

    @classmethod
    def _open(
        cls,
        candidate: str,
        sock: socket.socket,
        config: AcquireConfig,
        store: KnownRobots,
        auth_timeout: float,
    ) -> Self:
        transport = paramiko.Transport(sock)
        transport.banner_timeout = auth_timeout
        transport.auth_timeout = auth_timeout
        try:
            transport.start_client(timeout=auth_timeout)
            store.check_and_record(candidate, transport.get_remote_server_key().fingerprint)
            _authenticate(transport, config)
            sftp = paramiko.SFTPClient.from_transport(transport)
            if sftp is None:
                raise paramiko.SSHException("SFTP subsystem refused")
            sftp.get_channel().settimeout(SFTP_TIMEOUT_S)  # type: ignore[union-attr]  # channel exists once SFTP opened
        except BaseException:
            transport.close()
            raise
        return cls(candidate, transport, sftp, config)

    def close(self) -> None:
        self._sftp.close()
        self._transport.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def list_logs(self) -> list[RemoteFile]:
        """Every `.wpilog`/`.hoot` under the configured roots, sorted by (root, relpath)."""
        found: list[RemoteFile] = []
        for root in self._config.roots:
            self._walk(root, "", root, found)
        return sorted(found, key=lambda e: (e.root, e.relpath))

    def _walk(self, root: str, rel: str, directory: str, found: list[RemoteFile]) -> None:
        try:
            attrs = self._sftp.listdir_attr(directory)
        except FileNotFoundError:
            return  # a missing root (no USB stick in the rio) is normal
        for attr in attrs:
            child_rel = posixpath.join(rel, attr.filename) if rel else attr.filename
            mode = attr.st_mode or 0
            if stat.S_ISDIR(mode):
                self._walk(root, child_rel, posixpath.join(root, child_rel), found)
            elif stat.S_ISREG(mode) and attr.filename.lower().endswith(LOG_SUFFIXES):
                found.append(
                    RemoteFile(root, child_rel, attr.st_size or 0, (attr.st_mtime or 0) * 10**9)
                )

    def open_logs(self) -> OpenLogs | None:
        """Log files some process on the robot holds open, as (root, relpath); one exec.

        None when the robot can't list open files (no readable `/proc`, or the exec failed):
        the caller then falls back to the newest-file rule.
        """
        roots = " ".join(shlex.quote(r) for r in self._config.roots)
        try:
            _, out, _ = self._exec(_OPEN_FILES_COMMAND.format(roots=roots))
        except (OSError, EOFError, paramiko.SSHException) as exc:
            log.debug("robot %s: open-file listing failed: %s", self.host, exc)
            return None
        return parse_open_logs(out, self._config.roots)

    def stat(self, remote_path: str) -> tuple[int, int]:
        """(size, mtime_ns) of a file or directory, with the listing's mtime resolution."""
        attr = self._sftp.stat(remote_path)
        return attr.st_size or 0, (attr.st_mtime or 0) * 10**9

    def open_remote(self, remote_path: str, size: int) -> "RemoteReader":
        """Open a file read-only for a pipelined, bounded read of its first `size` bytes."""
        return RemoteReader(self._sftp.open(remote_path, "rb"), size)

    def _hash_priority(self) -> str:
        """`nice -n 19 ` when the robot has `nice` (so robot code keeps the CPU), else "".

        Probed once per connection, so exit 127 from the hash still means "no sha256sum"
        (log-acquisition, "Low-priority hashing on the robot").
        """
        if self._nice is None:
            try:
                code, _, _ = self._exec("command -v nice")
            except (OSError, paramiko.SSHException):
                code = 1
            self._nice = code == 0
            if not self._nice:
                log.info("robot %s has no nice; hashing at normal priority", self.host)
        return "nice -n 19 " if self._nice else ""

    def remote_sha256(self, remote_path: str) -> str | None:
        """The robot's SHA-256 of a file, at the lowest CPU priority it offers; None when the
        robot has no `sha256sum`."""
        command = f"{self._hash_priority()}sha256sum -- {shlex.quote(remote_path)}"
        code, out, err = self._exec(command)
        if code == COMMAND_NOT_FOUND:
            return None
        digest = out.split()[0].lower() if out.split() else ""
        if code != 0 or len(digest) != SHA256_HEX_LEN:
            raise OSError(f"sha256sum {remote_path} failed ({code}): {err.strip() or out.strip()}")
        return digest

    def free_bytes(self, remote_root: str) -> int | None:
        """Free bytes on the filesystem holding `remote_root`: `df -Pk`, else SFTP `statvfs`."""
        try:
            code, out, _ = self._exec(f"df -Pk -- {shlex.quote(remote_root)}")
            if code == 0:
                return int(out.splitlines()[1].split()[3]) * 1024
        except (OSError, ValueError, IndexError, paramiko.SSHException):
            pass
        return self._statvfs_free(remote_root)

    def _statvfs_free(self, remote_path: str) -> int | None:
        # paramiko has no statvfs; send the OpenSSH extension by hand. Best-effort: a rio may
        # not implement it.
        sftp: Any = self._sftp
        try:
            _, reply = sftp._request(CMD_EXTENDED, "statvfs@openssh.com", remote_path)
            fields = struct.unpack(_STATVFS_FORMAT, reply.get_remainder()[:88])
        except (OSError, struct.error, paramiko.SSHException):
            return None
        return int(fields[1] * fields[4])

    def free_space(self) -> list[SpaceReading]:
        """Free space of every configured root that could be read; unreadable roots are skipped."""
        readings: list[SpaceReading] = []
        for root in self._config.roots:
            free = self.free_bytes(root)
            if free is not None:
                readings.append(SpaceReading(self.host, root, free))
        return readings

    def low_space_warnings(self) -> list[LowSpaceWarning]:
        """One warning per configured root below `low_space_mb`; unreadable roots are skipped."""
        return low_space_warnings(self.free_space(), self._config.low_space_mb)

    def _exec(self, command: str) -> tuple[int, str, str]:
        channel = self._transport.open_session(timeout=AUTH_TIMEOUT_S)
        try:
            channel.settimeout(EXEC_TIMEOUT_S)
            channel.exec_command(command)
            out = channel.makefile("rb").read().decode("utf-8", "replace")
            err = channel.makefile_stderr("rb").read().decode("utf-8", "replace")
            return channel.recv_exit_status(), out, err
        finally:
            channel.close()


def parse_open_logs(out: str, roots: list[str]) -> OpenLogs | None:
    """Open log files in the listing, as (configured root, relpath).

    None when the listing has no `->` line at all: the listing shell's own streams are always
    there, so none means `/proc` could not be read. Targets are matched against each root's
    real path (a root reached through a symlink still matches); a root with no real path (not
    there) matches nothing, and deleted files are dropped.
    """
    real: dict[str, str] = {}
    targets: list[str] = []
    for line in out.splitlines():
        if line.startswith("root\t"):
            _, root, path = [*line.split("\t", 2), "", ""][:3]
            if root in roots and path:
                real[root] = path.rstrip("/") + "/"
        elif " -> " in line:
            targets.append(line.rsplit(" -> ", 1)[1])
    if not targets:
        return None
    found: set[tuple[str, str]] = set()
    for target in targets:
        if target.endswith(_DELETED) or not target.lower().endswith(LOG_SUFFIXES):
            continue
        for root, prefix in real.items():
            if target.startswith(prefix):
                found.add((root, target[len(prefix) :]))
    return frozenset(found)


def _authenticate(transport: paramiko.Transport, config: AcquireConfig) -> None:
    """`auth_none` first (the rio's default), then the configured password."""
    try:
        if not transport.auth_none(config.user):
            return
    except paramiko.AuthenticationException:
        pass
    transport.auth_password(config.user, config.password)
