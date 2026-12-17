"""`flashpoint serve`: one local, read-only app (stdlib HTTP, no web framework).

Routes: `/` and `/static/*` from the package (`/static/mode.js` carries the team), `/theme.css`
(the team's colour tokens, team-branding D-d), `/data/*` from `<lake>/report/data/`,
`/raw/<sha256>/<name>` for ledger hashes only, and `/api/*` (`/api/docs` gives the views their
docs addresses, team-setup "Documentation links"). Everything else is 404.
The non-GET routes are the guarded `POST /api/launch` (ADR-0014),
`POST /api/anomalies/<id>/triage` (ADR-0015), and the setup writes of ADR-0017:
`POST /api/setup/fix/<action>` and `PUT /api/config/<section>`. Logs and derived layers stay
read-only; the writes are an appended triage row in the ledger, and configuration files.
`POST /api/theme/preview` is guarded the same way but writes nothing: it derives and checks a
palette for the Setup view's preview (team-branding D-f).

`GET /api/live/can/stream` (server-sent events) and `GET /api/live/can/state` are the Live CAN
view's (ADR-0016): the server opens one outbound, subscribe-only NetworkTables connection to the
robot while a live view is open. They write nothing.
"""

import contextlib
import ipaddress
import json
import platform
import re
import select
import shutil
import socket
import sys
import threading
import time
from collections.abc import Callable
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from flashpoint import activity
from flashpoint.acquire.backup import backup_status
from flashpoint.acquire.config import AcquireConfig, AcquireConfigError, BackupConfig
from flashpoint.config import config_root
from flashpoint.docs_links import app_links
from flashpoint.lake.paths import LakePaths
from flashpoint.lake.raw import raw_path
from flashpoint.live.service import LiveCanService
from flashpoint.live.slots import load_resolver
from flashpoint.report.names import safe_name
from flashpoint.report.paths import data_dir
from flashpoint.setup import checks as setup_checks
from flashpoint.setup import config_api, draft
from flashpoint.setup.checks import CheckContext
from flashpoint.setup.fixes import FIXES, Fix, FixError
from flashpoint.views.anomalies import AnomalyQueries, TriageError
from flashpoint.views.queries import HistoryQueries
from flashpoint.web.activity import ActivityService
from flashpoint.web.advantagescope import Launcher, spawn
from flashpoint.web.advantagescope import refusal as launch_refusal
from flashpoint.web.api import Api
from flashpoint.web.branding import THEME_CSS, load_branding, mode_js
from flashpoint.web.imports import ImportsApi

STATIC_DIR = Path(__file__).parent / "static"
DEFAULT_HOST, DEFAULT_PORT = "127.0.0.1", 8000
_SHA = re.compile(r"^[0-9a-f]{64}$")
_DATA_NAME = re.compile(r"^[A-Za-z0-9_.-]+\.js$")
LAUNCH_PATH = "/api/launch"
TRIAGE_PATH = re.compile(r"^/api/anomalies/([0-9a-f]{16})/triage$")
MAX_LAUNCH_BODY = 4096  # also the triage body limit
MAX_SETUP_BODY = 256 * 1024  # configuration saves: a robot file is about 20 KB
SETUP_CHECKS_PATH = "/api/setup/checks"
BACKUP_STATUS_PATH = "/api/backup/status"
CONFIG_PATH = "/api/config"
SESSIONS_PATH = "/api/setup/sessions"
DRAFT_PATH = "/api/setup/draft"
DOCS_PATH = "/api/docs"
CONFIG_PREFIX = "/api/config/"
FIX_PREFIX = "/api/setup/fix/"
FIX_PATH = re.compile(r"^/api/setup/fix/([a-z-]+)$")
THEME_PREVIEW_PATH = "/api/theme/preview"
ACTIVITY_PATH = "/api/activity"
IMPORTS_PREFIX = "/api/imports/"
LIVE_STREAM_PATH = "/api/live/can/stream"
LIVE_STATE_PATH = "/api/live/can/state"
LIVE_KEEPALIVE_S = 15.0  # a comment line, so proxies and the browser keep the stream open
LIVE_POLL_S = 0.5  # how often a stream checks that its browser is still there
GUARD_HEADERS = ("Host", "Origin", "X-Flashpoint", "Content-Type")
CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".json": "application/json",
    ".woff2": "font/woff2",
    ".svg": "image/svg+xml",
    ".txt": "text/plain; charset=utf-8",
    ".md": "text/plain; charset=utf-8",
}
CSP = (
    "default-src 'self'; script-src 'self'; style-src 'self'; font-src 'self';"
    " img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'none';"
    " frame-ancestors 'none'; form-action 'none'"
)


def contained(base: Path, relative: str) -> Path | None:
    """`base/relative` if it is a file inside base (no traversal, no absolute parts)."""
    parts = relative.split("/")
    if any(p in ("", ".", "..") or "\\" in p or ":" in p or "\0" in p for p in parts):
        return None
    root = base.resolve()
    path = (root / relative).resolve()
    if not path.is_relative_to(root) or not path.is_file():
        return None
    return path


class FlashpointServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        address: tuple[str, int],
        lake: LakePaths,
        queries: HistoryQueries,
        static_dir: Path = STATIC_DIR,
        launcher: Launcher | None = None,
        anomalies: AnomalyQueries | None = None,
        spawner: Callable[[list[str]], Any] = spawn,
        live: LiveCanService | None = None,
        robot_hosts: list[str] | None = None,
    ) -> None:
        super().__init__(address, Handler)
        self.lake = lake
        self.queries = queries
        # Served mode always has the Anomalies view (an empty queue before detection runs).
        self.anomalies = anomalies or AnomalyQueries(lake, config_root())
        if queries.anomalies is None:
            queries.anomalies = self.anomalies  # History health counts open anomalies
        self.api = Api(queries, self.anomalies, writable=self.bound_local)
        self.static_dir = static_dir
        self.launcher = launcher or Launcher(None)
        self.spawner = spawner  # starts `flashpoint detect` after a baseline restart
        self.rebuild: Any = None  # the `derive --report` a draft save started, while it runs
        self.config_dir = config_root()
        # The import indicator's state: the activity journal, the watch and machine checks.
        self.activity = ActivityService(lake, self.config_dir)
        self.imports = ImportsApi(lake, lambda: self.config_dir)  # the Imports view (#19)
        self.check_context: Callable[[], CheckContext] = lambda: CheckContext.default(
            self.config_dir, self.lake
        )
        self.fixes: dict[str, Fix] = dict(FIXES)
        # One setup write at a time: a save's hash check and its write must not interleave.
        self.setup_lock = threading.Lock()
        # Opens no connection until a Live CAN view subscribes.
        self.live = live or LiveCanService(
            robot_hosts if robot_hosts is not None else default_robot_hosts(self.config_dir),
            resolver=load_resolver(self.config_dir),
        )

    def server_close(self) -> None:
        # A failed bind calls this from the base constructor, before `live` exists.
        live: LiveCanService | None = getattr(self, "live", None)
        if live is not None:
            live.close()
        super().server_close()

    @property
    def bound_local(self) -> bool:
        return is_local(str(self.server_address[0]))

    @property
    def url(self) -> str:
        host, port = self.server_address[:2]
        host = host.decode() if isinstance(host, bytes) else str(host)
        shown = "127.0.0.1" if host in ("0.0.0.0", "") else host  # noqa: S104 - shows a friendlier host, binds nothing
        return f"http://{shown}:{port}/"


class Handler(BaseHTTPRequestHandler):
    server: FlashpointServer
    server_version = "flashpoint"
    sys_version = ""

    def log_message(self, format: str, *args: Any) -> None:
        pass  # quiet: the pit laptop's terminal shows the summary, not every request

    def _headers(self, status: int, content_type: str, length: int, extra: dict[str, str]) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(length))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy", CSP)
        for key, value in extra.items():
            self.send_header(key, value)
        self.end_headers()

    def _send_bytes(
        self, status: int, body: bytes, content_type: str, extra: dict[str, str] | None = None
    ) -> None:
        self._headers(status, content_type, len(body), extra or {})
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False, default=str).encode()
        self._send_bytes(status, body, "application/json", {"Cache-Control": "no-store"})

    def _not_found(self) -> None:
        self._send_bytes(HTTPStatus.NOT_FOUND, b"not found\n", "text/plain; charset=utf-8")

    def _send_file(
        self, path: Path, extra: dict[str, str] | None = None, content_type: str | None = None
    ) -> None:
        content_type = content_type or CONTENT_TYPES.get(path.suffix, "application/octet-stream")
        size = path.stat().st_size
        self._headers(HTTPStatus.OK, content_type, size, extra or {})
        if self.command != "HEAD":
            with path.open("rb") as f:
                shutil.copyfileobj(f, self.wfile)

    def do_HEAD(self) -> None:
        self.do_GET()

    def do_GET(self) -> None:  # noqa: C901 - grandfathered (code-quality-gates)
        url = urlsplit(self.path)
        path = unquote(url.path)
        try:
            if path in ("/", "/index.html"):
                index = self.server.static_dir / "index.html"
                self._send_file(index, {"Cache-Control": "no-store"})
            elif path == "/" + THEME_CSS:
                css = load_branding(self.server.config_dir).css.encode()
                self._send_bytes(
                    HTTPStatus.OK, css, CONTENT_TYPES[".css"], {"Cache-Control": "no-store"}
                )
            elif path == "/static/mode.js":
                team = load_branding(self.server.config_dir).team
                body = mode_js({"static": False, "raw": True, "team": team}).encode()
                self._send_bytes(
                    HTTPStatus.OK, body, CONTENT_TYPES[".js"], {"Cache-Control": "no-store"}
                )
            elif path.startswith("/static/"):
                found = contained(self.server.static_dir, path.removeprefix("/static/"))
                self._send_file(found) if found else self._not_found()
            elif path.startswith("/data/"):
                self._data(path.removeprefix("/data/"))
            elif path.startswith("/raw/"):
                self._raw(path.removeprefix("/raw/"))
            elif url.path == SETUP_CHECKS_PATH:
                self._send_json(HTTPStatus.OK, self._checks())
            elif url.path == BACKUP_STATUS_PATH:
                self._send_json(HTTPStatus.OK, self._backup_status())
            elif url.path == SESSIONS_PATH:
                self._send_json(HTTPStatus.OK, self._sessions())
            elif url.path == DRAFT_PATH:
                self._draft(parse_qs(url.query))
            elif url.path == DOCS_PATH:
                self._send_json(HTTPStatus.OK, app_links())
            elif url.path == CONFIG_PATH:
                sections = config_api.config_view(self.server.config_dir)
                payload = {
                    "writable": self._writable(),
                    "config_root": str(self.server.config_dir),
                    "sections": sections,
                }
                self._send_json(HTTPStatus.OK, payload)
            elif url.path == ACTIVITY_PATH:
                self._send_json(HTTPStatus.OK, self.server.activity.snapshot())
            elif url.path.startswith(IMPORTS_PREFIX):
                status, payload = self.server.imports.handle(
                    unquote(url.path.removeprefix(IMPORTS_PREFIX)),
                    parse_qs(url.query, keep_blank_values=True),
                )
                self._send_json(status, payload)
            elif url.path == LIVE_STREAM_PATH:
                self._live_stream()
            elif url.path == LIVE_STATE_PATH:
                self._send_json(HTTPStatus.OK, self.server.live.state())
            elif url.path == LAUNCH_PATH:
                self._send_json(
                    HTTPStatus.OK,
                    self.server.launcher.availability(
                        self.server.bound_local, self.client_address[0]
                    ),
                )
            elif url.path.startswith("/api/"):
                status, payload = self.server.api.handle(
                    url.path.removeprefix("/api/"), parse_qs(url.query, keep_blank_values=True)
                )
                self._send_json(status, payload)
            else:
                self._not_found()
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _live_stream(self) -> None:
        """Server-sent events: a snapshot first, then events and snapshots as they come, until
        the browser leaves or falls too far behind (it reconnects to a fresh snapshot)."""
        if self.command == "HEAD":
            self._headers(HTTPStatus.OK, "text/event-stream; charset=utf-8", 0, {})
            return
        sub = self.server.live.subscribe()
        try:
            self.close_connection = True
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", CSP)
            self.end_headers()
            self.wfile.flush()
            quiet_since = time.monotonic()
            while not sub.closed and not sub.overflowed and not self._client_gone():
                message = sub.get(timeout=LIVE_POLL_S)
                if message is not None:
                    kind, payload = message
                    data = json.dumps(payload, ensure_ascii=False, default=str)
                    self.wfile.write(f"event: {kind}\ndata: {data}\n\n".encode())
                elif time.monotonic() - quiet_since >= LIVE_KEEPALIVE_S:
                    self.wfile.write(b": keep-alive\n\n")
                else:
                    continue
                self.wfile.flush()
                quiet_since = time.monotonic()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            sub.close()

    def _client_gone(self) -> bool:
        """True once the browser has closed its end (a readable socket with nothing to read)."""
        try:
            readable, _, _ = select.select([self.connection], [], [], 0)
            if not readable:
                return False
            return bool(self.connection.recv(1, socket.MSG_PEEK) == b"")
        except (OSError, ValueError):
            return True

    def _sessions(self) -> dict[str, Any]:
        """Sessions to draft from; on an empty lake, how to import one (config-editor)."""
        lake = self.server.lake
        payload: dict[str, Any] = {"sessions": draft.list_sessions(lake)}
        if not payload["sessions"]:
            payload |= {
                "lake": str(lake.root),
                "import_command": draft.import_command(str(lake.root), platform.system()),
                "quarantined": draft.quarantined_count(lake),
            }
        return payload

    def _draft(self, params: dict[str, list[str]]) -> None:
        session = params.get("session", [])
        if len(session) != 1 or set(params) != {"session"}:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "expected ?session=<id>"})
            return
        try:
            body = draft.draft_robot(self.server.lake, self.server.config_dir, session[0])
        except draft.DraftError as exc:
            self._send_json(exc.status, {"error": str(exc)})
            return
        self._send_json(HTTPStatus.OK, body)

    def _method_not_allowed(self) -> None:
        self._send_bytes(
            HTTPStatus.METHOD_NOT_ALLOWED, b"read-only\n", "text/plain", {"Allow": "GET, HEAD"}
        )

    do_DELETE = do_PATCH = _method_not_allowed  # noqa: N815 - stdlib handler naming

    def do_PUT(self) -> None:
        path = urlsplit(self.path).path
        if not path.startswith(CONFIG_PREFIX):
            self._method_not_allowed()
            return
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):
            ok, body = self._guarded_body("setup", {"saved": False}, MAX_SETUP_BODY)
            if not ok:
                return
            section = unquote(path.removeprefix(CONFIG_PREFIX))
            with self.server.setup_lock:
                status, payload = config_api.save_section(self.server.config_dir, section, body)
                new_robot = (
                    section.startswith("robots/") and isinstance(body, dict) and body.get("new")
                )
                if payload.get("saved") and new_robot:
                    payload |= self._start_rebuild()
            self._send_json(status, payload)

    def _start_rebuild(self) -> dict[str, Any]:
        """A new robot file (a saved draft) re-derives the lake and rebuilds Replay, detached
        (config-editor). Nothing starts while this server's rebuild or a Replay build runs."""
        from flashpoint.acquire.watch import AcquireLock, LockHeldError
        from flashpoint.cli import REPORT_LOCK

        server = self.server
        running = server.rebuild is not None and server.rebuild.poll() is None
        if not running:
            try:
                with AcquireLock(server.lake.meta / REPORT_LOCK):
                    pass
            except LockHeldError:
                running = True
        if running:
            return {"rebuild_running": True}
        argv = [sys.executable, "-m", "flashpoint", "derive", "--lake", str(server.lake.root)]
        try:
            with activity.trigger_env("setup"):  # a root run in the activity journal
                server.rebuild = server.spawner([*argv, "--report"])
        except OSError as exc:
            return {"rebuild_error": f"could not start the rebuild: {exc}"}
        return {"rebuild_pending": True}

    def do_POST(self) -> None:
        path = urlsplit(self.path).path
        triage = TRIAGE_PATH.match(path)
        fix = FIX_PATH.match(path)
        is_fix = path.startswith(FIX_PREFIX)  # an unknown action gets 404, after the guard
        if path not in (LAUNCH_PATH, THEME_PREVIEW_PATH) and triage is None and not is_fix:
            self._method_not_allowed()
            return
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):
            if triage is not None:
                self._triage(triage.group(1))
            elif path == LAUNCH_PATH:
                self._launch()
            elif path == THEME_PREVIEW_PATH:
                self._theme_preview()
            else:
                self._fix(fix.group(1) if fix else None)

    def _writable(self) -> bool:
        """Whether this client may make setup writes (the view shows buttons, not commands)."""
        return self.server.bound_local and is_local(_unmapped(self.client_address[0]))

    def _checks(self) -> dict[str, Any]:
        results = setup_checks.run_checks(self.server.check_context())
        return {
            "writable": self._writable(),
            "config_root": str(self.server.config_dir),
            "checks": [r.to_dict() for r in results],
        }

    def _backup_status(self) -> dict[str, Any]:
        """The backup check's level and message alone, for the Setup tab badge: it reads
        recorded state only, so every navigation can ask (spec: backup-status)."""
        ctx = self.server.check_context()
        try:
            settings = AcquireConfig.load(ctx.config_root).backup
        except AcquireConfigError:
            settings = BackupConfig()  # the Setup view's checks name the broken file
        status = backup_status(ctx.lake, ctx.config_root, settings, ctx.now())
        return {
            "level": status.level,
            "message": status.message,
            "overdue": status.overdue,
            "optional": status.optional,
        }

    def _fix(self, action: str | None) -> None:
        refused = {"ok": False}
        ok, body = self._guarded_body("setup", refused, MAX_SETUP_BODY)
        if not ok:
            return
        run = self.server.fixes.get(action) if action else None
        if run is None:
            self._send_json(HTTPStatus.NOT_FOUND, {**refused, "reason": "no such fix"})
            return
        try:
            with self.server.setup_lock:
                result = run(self.server.check_context(), body)
        except FixError as exc:
            payload = {**refused, "reason": str(exc), **self._checks()}
            self._send_json(HTTPStatus.BAD_REQUEST, payload)
            return
        self._send_json(HTTPStatus.OK, {**result, **self._checks()})

    def _theme_preview(self) -> None:
        """A read-only computation, guarded like the setup writes; no lock, nothing written."""
        ok, body = self._guarded_body("setup", {"ok": False}, MAX_SETUP_BODY)
        if ok:
            self._send_json(*config_api.preview_theme(body))

    def _guarded_body(
        self, marker: str, refused: dict[str, Any], limit: int = MAX_LAUNCH_BODY
    ) -> tuple[bool, Any]:
        """The JSON body of a guarded write, or (False, None) after sending the refusal."""
        server = self.server
        # Header names are case-insensitive; look each one up through the message.
        headers = {name: self.headers.get(name, "") for name in GUARD_HEADERS}
        reason = launch_refusal(
            server.bound_local, server.server_address[1], self.client_address[0], headers, marker
        )
        if reason is not None:
            self._send_json(HTTPStatus.FORBIDDEN, {**refused, "reason": reason})
            return False, None
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = -1
        if length < 0 or length > limit:
            self.close_connection = True
            self._send_json(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {**refused, "reason": "body too large"}
            )
            return False, None
        try:
            return True, json.loads(self.rfile.read(length) or b"null")
        except (ValueError, UnicodeDecodeError):
            self._send_json(HTTPStatus.BAD_REQUEST, {**refused, "reason": "invalid JSON"})
            return False, None

    def _triage(self, anomaly_id: str) -> None:
        server = self.server
        ok, body = self._guarded_body("triage", {"saved": False})
        if not ok:
            return
        try:
            result = server.anomalies.triage(anomaly_id, body)
        except TriageError as exc:
            self._send_json(exc.status, {"saved": False, "reason": str(exc)})
            return
        if result["restart_baseline"]:
            # Detection applies the restart; the queue says it is pending until then.
            detect = [sys.executable, "-m", "flashpoint", "detect", "--lake", str(server.lake.root)]
            try:
                server.spawner(detect)
            except OSError as exc:
                result["spawn_error"] = f"could not start detection: {exc}"
        self._send_json(HTTPStatus.OK, {"saved": True, **result})

    def _launch(self) -> None:
        server = self.server
        ok, body = self._guarded_body("launch", {"started": False})
        if not ok:
            return
        if not isinstance(body, dict):
            self._send_json(
                HTTPStatus.BAD_REQUEST, {"started": False, "reason": 'expected {"match_key": ...}'}
            )
            return
        status, payload = server.launcher.launch(server.lake, server.queries, body.get("match_key"))
        self._send_json(status, payload)

    def _data(self, name: str) -> None:
        found = contained(data_dir(self.server.lake), name) if _DATA_NAME.match(name) else None
        if found is None and name == "matches.js":
            from flashpoint.report.build import lake_index_counts  # DuckDB: only when asked

            # Nothing built yet: an empty index, so the app says so instead of failing to load.
            empty = {
                "version": 1,
                "lake": str(self.server.lake.root),
                "matches": [],
                **lake_index_counts(self.server.lake),
            }
            body = ("FP.index(" + json.dumps(empty).replace("</", "<\\/") + ");\n").encode()
            self._send_bytes(
                HTTPStatus.OK, body, CONTENT_TYPES[".js"], {"Cache-Control": "no-store"}
            )
        elif found is None:
            self._not_found()
        else:
            self._send_file(found, {"Cache-Control": "no-store"})

    def _raw(self, rest: str) -> None:
        sha, _, name = rest.partition("/")
        if not _SHA.match(sha) or not name or "/" in name:
            self._not_found()
            return
        kind = self.server.queries.raw_kind(sha)  # ledger hashes only
        path = raw_path(self.server.lake, sha, f".{kind}") if kind else None
        if path is None or not path.is_file():
            self._not_found()
            return
        self._send_file(
            path,
            {"Content-Disposition": f'attachment; filename="{safe_name(name)}"'},
            "application/octet-stream",
        )


def _unmapped(host: str) -> str:
    """`::ffff:127.0.0.1` as `127.0.0.1`."""
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return host
    mapped = getattr(address, "ipv4_mapped", None)
    return str(mapped) if mapped else host


def default_robot_hosts(config_dir: Path) -> list[str]:
    """The robot addresses `acquire` uses; none when acquire.toml can't be read."""
    try:
        return AcquireConfig.load(config_dir).robot_hosts()
    except AcquireConfigError:
        return []


def is_local(host: str) -> bool:
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return host == "localhost"


def host_warning(host: str) -> str | None:
    if is_local(host):
        return None
    return (
        f"WARNING: serving on {host} shares the lake's data and raw logs with everyone on the"
        " pit network, read-only and with no password."
    )


def run(server: FlashpointServer, banner: str | None = None) -> int:
    """Serve until interrupted; Ctrl-C exits cleanly with 0, even right after the banner."""
    try:
        if banner is not None:
            print(banner, flush=True)  # noqa: T201 - the serve command's banner
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped", file=sys.stderr)  # noqa: T201 - the serve command's exit message
    finally:
        server.server_close()
        server.queries.close()
    return 0
