"""The Imports audit: per event, one row per match with a light per check group (import-status:
"Audit table", "Audit checks"; design import-status-view D-a, D-b, D-c, D-e).

Reads the lake's meta Parquet snapshots and the robot files only, never raw logs, silver or
the SQLite ledger (ADR-0013). The snapshots are small, so each request loads the columns it
needs and folds them in Python; the level of every check lives in this file.
"""

import re
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from flashpoint import activity
from flashpoint.lake.ledger import INCOMPLETE_READ
from flashpoint.lake.paths import LakePaths
from flashpoint.meta import schedule
from flashpoint.meta.extract import parse_hoot_filename, parse_wpilog_filename
from flashpoint.readers.reasons import ReasonKind, kind_of
from flashpoint.report.build import match_label
from flashpoint.semantics.match_identity import FILE_LEVEL, match_key
from flashpoint.semantics.robot_config import (
    ConfigError,
    RobotConfig,
    _bus_matches,
    load_config_seasons,
    load_robots,
)

Row = dict[str, Any]

LEVELS = ("ok", "info", "warning", "problem")
RANK = {level: i for i, level in enumerate(LEVELS)}
GROUPS = ("Logs", "Import", "Timing", "Identity")
LEVEL_ORDER = {"pm": 0, "qm": 1, "e": 2}  # practice, qualification, playoff
LOW_CONFIDENCE = ("low", "very-low")
SHORT_COVERAGE = "short-coverage"
REBUILD_QUARANTINED = "flashpoint rebuild --quarantined"
GIVE_UP_ATTEMPTS = 3  # acquire.pulls.MAX_ATTEMPTS; not imported, to keep the app off acquire

NO_WPILOG = "No wpilog: hoots can't be aligned, so Replay shows only the raw logs"
LOST_TAIL = "The log's tail was lost, usually at power-off; everything before it is imported"
NO_INVENTORY = "Devices are identified by CAN id (legacy epochs), not serial number"
NO_FRAMING = "No auto and teleop bands"
DS_FRAMING = "Auto and teleop bands come from Driver Station data"
# What each quarantine reason means (docs/guide/troubleshooting.md, "A file was quarantined").
REASON_MEANINGS = {
    "empty-file": "the file is 0 bytes: the robot lost power before writing anything",
    "invalid-header": "not a wpilog or hoot, or damaged at the start",
    "too-old": "a wpilog version older than Flashpoint reads",
    "unsupported-version": "a wpilog version newer than Flashpoint reads",
    "unsupported-compliancy": "a hoot format this Flashpoint has no owlet for: update it first",
    "no-signals-for-profile": "the hoot has none of the signals Flashpoint reads",
    "owlet-failed": "owlet failed to convert it three times",
    "owlet-timeout": "owlet timed out converting it three times",
}
ANCHORS = {"filename": "its file name", "none": "nothing"}
_MATCH_PART = re.compile(r"^(?P<level>[a-z]+)(?P<number>\d+)(?:r(?P<replay>\d+))?$")

_COLUMNS: dict[str, dict[str, str]] = {
    "sessions": {"session_id": "VARCHAR", "wpilog_id": "VARCHAR", "robot": "VARCHAR",
                 "season": "VARCHAR", "match_key": "VARCHAR", "kind": "VARCHAR"},
    "session_hoots": {"log_id": "VARCHAR", "session_id": "VARCHAR", "bus": "VARCHAR",
                      "method": "VARCHAR", "confidence": "VARCHAR"},
    "files": {"sha256": "VARCHAR", "kind": "VARCHAR", "stage": "VARCHAR", "reason": "VARCHAR",
              "warnings": "VARCHAR", "first_seen": "VARCHAR", "size": "BIGINT"},
    "aliases": {"sha256": "VARCHAR", "name": "VARCHAR"},
    "logs": {"log_id": "VARCHAR", "kind": "VARCHAR", "utc_start": "VARCHAR",
             "anchor_source": "VARCHAR", "truncated_bytes": "BIGINT",
             "orphan_records": "BIGINT", "inventory": "VARCHAR"},
    "match_phases": {"session_id": "VARCHAR", "source": "VARCHAR"},
    "unmapped_devices": {"session_id": "VARCHAR", "bus": "VARCHAR", "model": "VARCHAR",
                         "can_id": "BIGINT"},
    "missing_signals": {"session_id": "VARCHAR"},
    "pulls": {"source_kind": "VARCHAR", "source_id": "VARCHAR", "remote_path": "VARCHAR",
              "status": "VARCHAR", "reason": "VARCHAR", "sha256": "VARCHAR"},
}  # fmt: skip


def setup_robot_link(robot: str) -> str:
    return f"#view=setup&tab=config&robot={robot}"


def _bus_label(bus: str | None) -> str:
    return "rio" if bus == "rio" else "CANivore"


def _plural(n: int, word: str) -> str:
    return f"{n} {word}{'' if n == 1 else 's'}"


def _check(group: str, check_id: str, level: str, message: str,
           command: str | None = None, link: str | None = None) -> Row:  # fmt: skip
    return {"group": group, "id": check_id, "level": level, "message": message,
            "command": command, "link": link}  # fmt: skip


def _worst(levels: Iterable[str]) -> str:
    return max(levels, key=RANK.__getitem__, default="ok")


def _event_of(key: str) -> str:
    return key.split("_", 1)[0]


def _sort_key(key: str) -> tuple[int, int, int, str]:
    found = _MATCH_PART.match(key.split("_", 1)[1] if "_" in key else "")
    if not found:
        return (9, 0, 0, key)
    level = LEVEL_ORDER.get(found["level"], 9)
    return (level, int(found["number"]), int(found["replay"] or 1), key)


def match_of_name(name: str) -> str | None:
    """The match key a log's file name names (design D-c), or None: `FRC_<date>_<time>_EVENT_Qn`
    (and AdvantageKit's form) for wpilogs, `EVENT_Qn_<bus>_<stamp>` for hoots. The season is
    the year in the name."""
    season = event = level = None
    number = 0
    if name.endswith(".wpilog"):
        wpilog = parse_wpilog_filename(name)
        if wpilog.utc and wpilog.event and wpilog.match_type and wpilog.match_number:
            season, event = str(wpilog.utc.year), wpilog.event
            level, number = FILE_LEVEL.get(wpilog.match_type.upper()), wpilog.match_number
    elif name.endswith(".hoot"):
        hoot = parse_hoot_filename(name)
        if hoot.event and hoot.match and hoot.session_stamp:
            season, event = hoot.session_stamp[:4], hoot.event
            level, number = FILE_LEVEL.get(hoot.match[0].upper()), int(hoot.match[1:])
    if season and event and level:
        return match_key(season, event, level, number, None)
    return None


def bad_file_text(f: Row) -> tuple[str, str | None]:
    """The message and command for a failed or quarantined file."""
    if f["stage"] == "failed":
        return f"{f['name']} failed to import ({f['reason']}); retried on the next import", None
    reason = f["reason"] or "unknown"
    meaning = REASON_MEANINGS.get(reason.split(":", 1)[0])
    retry = kind_of(reason) != ReasonKind.FILE or reason.startswith("unsupported-compliancy")
    message = f"{f['name']} was quarantined: {reason}" + (f" ({meaning})" if meaning else "")
    return message, REBUILD_QUARANTINED if retry else None


def given_up_text(p: Row) -> str:
    """The message for a pull the automatic import gave up on (pull ledger status `failed`)."""
    robot = p["source_kind"] == "robot"
    source = f"the robot at {p['source_id']}" if robot else f"the USB stick {p['source_id']}"
    return (
        f"The automatic import gave up copying {p['name']} from {source} after"
        f" {GIVE_UP_ATTEMPTS} tries ({p['reason']}). The log may still be on the robot or"
        " the stick: copy it by hand and `flashpoint ingest` it"
    )


def _stamp_of(session_id: str) -> str | None:
    """A hoot-only session's start from its id (`hoot-YYYY-MM-DD_HH-MM-SS…`), as ISO 8601."""
    found = re.match(r"^hoot-(\d{4}-\d{2}-\d{2})_(\d{2})-(\d{2})-(\d{2})", session_id)
    if not found:
        return None
    day, hh, mm, ss = found.groups()
    return f"{day}T{hh}:{mm}:{ss}+00:00"


@dataclass
class _Row:
    key: str
    sessions: list[Row] = field(default_factory=list)
    bad_files: list[Row] = field(default_factory=list)
    given_up: list[Row] = field(default_factory=list)


@dataclass
class _Snapshots:
    """The meta snapshots the audit reads, indexed by session or hash."""

    tables: dict[str, list[Row]]
    robots: dict[str, RobotConfig]
    names: dict[str, list[str]] = field(default_factory=lambda: defaultdict(list))
    files: dict[str, Row] = field(default_factory=dict)
    logs: dict[str, Row] = field(default_factory=dict)
    hoots: dict[str, list[Row]] = field(default_factory=lambda: defaultdict(list))
    framing: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))
    unmapped: dict[str, list[Row]] = field(default_factory=lambda: defaultdict(list))
    missing: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    outside: list[Row] = field(default_factory=list)  # filled by rows()

    def __post_init__(self) -> None:
        t = self.tables
        for a in t["aliases"]:
            if a["name"] not in self.names[a["sha256"]]:
                self.names[a["sha256"]].append(a["name"])
        self.files = {f["sha256"]: f for f in t["files"]}
        self.logs = {r["log_id"]: r for r in t["logs"]}
        for h in t["session_hoots"]:
            self.hoots[h["session_id"]].append(h)
        for p in t["match_phases"]:
            self.framing[p["session_id"]].add(p["source"])
        for u in t["unmapped_devices"]:
            self.unmapped[u["session_id"]].append(u)
        for m in t["missing_signals"]:
            self.missing[m["session_id"]] += 1

    def name(self, sha: str) -> str:
        return (self.names.get(sha) or [sha[:12]])[0]

    def session_files(self, s: Row) -> list[str]:
        hoots = [h["log_id"] for h in self.hoots.get(s["session_id"], [])]
        return ([s["wpilog_id"]] if s["wpilog_id"] else []) + hoots

    def wpilog(self, s: Row) -> Row | None:
        return self.logs.get(s["wpilog_id"] or "")

    def rows(self) -> dict[str, _Row]:
        """Match rows from sessions, then the failed and quarantined files and given-up pulls
        whose names name a match of an event the lake holds (design D-c)."""
        rows: dict[str, _Row] = {}
        self.outside = []
        for s in self.tables["sessions"]:
            if s["kind"] == "match" and s["match_key"]:
                rows.setdefault(s["match_key"], _Row(s["match_key"])).sessions.append(s)
        events = {_event_of(key) for key in rows}
        for f in self.tables["files"]:
            if f["stage"] not in ("failed", "quarantined"):
                continue
            names = self.names.get(f["sha256"]) or [f["sha256"][:12]]
            keys = [(n, match_of_name(n)) for n in names]
            attached = next(((n, k) for n, k in keys if k and _event_of(k) in events), None)
            if attached:
                rows.setdefault(attached[1], _Row(attached[1])).bad_files.append(
                    {**f, "name": attached[0]}
                )
            else:
                self.outside.append(self._outside_file({**f, "name": names[0]}))
        in_lake = {n for names in self.names.values() for n in names}
        for p in self.tables["pulls"]:
            if p["status"] != "failed":
                continue  # a `pending` pull is tried again on the next cycle (import-activity)
            name = re.split(r"[\\/]", p["remote_path"] or "")[-1]
            key = match_of_name(name)
            if name in in_lake:
                continue  # copied by hand or from a stick since
            if key and _event_of(key) in events:
                rows.setdefault(key, _Row(key)).given_up.append({**p, "name": name})
            else:
                self.outside.append({
                    "name": name, "kind": "pull", "reason": p["reason"],
                    "message": given_up_text({**p, "name": name}), "command": None,
                    "source": p["source_id"], "path": p["remote_path"],
                })  # fmt: skip
        return rows

    def _outside_file(self, f: Row) -> Row:
        message, command = bad_file_text(f)
        return {"name": f["name"], "kind": f["stage"], "reason": f["reason"], "message": message,
                "command": command, "source": None, "path": None}  # fmt: skip

    def not_a_match(self, season: int | None, robot: str | None) -> list[Row]:
        """Sessions with no match key (practice at home, tests), newest first."""
        out = []
        for s in self.tables["sessions"]:
            if s["kind"] == "match" and s["match_key"]:
                continue
            named = s["robot"] if s["robot"] and s["robot"] != "unknown" else None
            if (robot is not None and named != robot) or (
                season is not None and str(s["season"]) != str(season)
            ):
                continue
            start = (self.wpilog(s) or {}).get("utc_start") or _stamp_of(s["session_id"])
            files = [self.name(i) for i in self.session_files(s)]
            # Replay builds match-keyed sessions only, so none of these has Replay data yet.
            out.append({"session_id": s["session_id"], "start": start, "robot": named,
                        "files": files, "replay": None})  # fmt: skip
        out.sort(key=lambda e: e["start"] or "", reverse=True)
        return out


class AuditQueries:
    """The audit for one request; robot files are read each time, so a save shows at once."""

    def __init__(self, lake: LakePaths, config_root: Path) -> None:
        self.lake = lake
        self.config_root = config_root

    def _table(self, con: duckdb.DuckDBPyConnection, name: str) -> list[Row]:
        path = self.lake.meta / f"{name}.parquet"
        if not path.is_file():
            return []
        described = con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(path)])
        present = {r[0] for r in described.fetchall()}
        select = ", ".join(
            f'"{c}"' if c in present else f'NULL::{t} AS "{c}"' for c, t in _COLUMNS[name].items()
        )
        cursor = con.execute(f"SELECT {select} FROM read_parquet(?)", [str(path)])  # noqa: S608 - columns from a fixed whitelist
        names = [d[0] for d in cursor.description]
        return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]

    def _robots(self) -> dict[str, RobotConfig]:
        try:
            seasons = load_config_seasons(self.config_root)
            robots = load_robots(self.config_root / "robots", seasons)
        except ConfigError:
            return {}  # Setup names the broken file; the audit treats its matches as unmapped
        return {r.robot: r for r in robots}

    def _snapshots(self) -> _Snapshots:
        con = duckdb.connect()
        try:
            tables = {name: self._table(con, name) for name in _COLUMNS}
        finally:
            con.close()
        return _Snapshots(tables, self._robots())

    def _schedule_state(self) -> "_ScheduleState":
        from flashpoint.acquire.config import AcquireConfig, AcquireConfigError

        try:
            settings = AcquireConfig.load(self.config_root)
        except AcquireConfigError:
            return _ScheduleState(None, "acquire.toml is invalid")
        if settings.team is None:
            return _ScheduleState(None, "no team number in acquire.toml")
        if not settings.tba_read_key():
            return _ScheduleState(
                None, "no The Blue Alliance read key: set tba_key in acquire.toml"
            )
        return _ScheduleState(settings.team, None)

    def match(self, key: str) -> Row | None:
        """One match's files, with how each arrived, and its checks (Replay's import panel), or
        None when the lake has no session or file for it."""
        snap = self._snapshots()
        row = snap.rows().get(key)
        if row is None:
            return None
        robot = _row_robot(row, snap.robots)
        checks = _Checks(snap, row, robot).all()
        arrivals = _Arrivals(snap.tables["pulls"], self.lake.meta)
        buses = {h["log_id"]: h["bus"] for hs in snap.hoots.values() for h in hs}
        shas = [i for s in row.sessions for i in snap.session_files(s)]
        shas += [f["sha256"] for f in row.bad_files if f["sha256"] not in shas]
        files = []
        for sha in dict.fromkeys(shas):
            f = snap.files.get(sha) or {}
            files.append({
                "sha256": sha, "name": snap.name(sha), "kind": f.get("kind"),
                "bus": buses.get(sha), "size": f.get("size"), "first_seen": f.get("first_seen"),
                "result": f.get("stage"), "reason": f.get("reason"),
                "warnings": [w for w in (f.get("warnings") or "").split(",") if w],
                "arrival": arrivals.of(sha),
            })  # fmt: skip
        return {"match_key": key, "label": match_label(key), "robot": robot,
                "level": _worst(c["level"] for c in checks), "checks": checks, "files": files,
                "imports_link": imports_link(key)}  # fmt: skip

    def audit(self, *, season: int | None = None, robot: str | None = None,
              event: str | None = None, with_combos: bool = False) -> dict[str, Any]:  # fmt: skip
        """The audit for the filters; `with_combos` adds the unfiltered filter choices."""
        snap = self._snapshots()
        by_event: dict[str, list[Row]] = defaultdict(list)
        devices: dict[str, dict[str, set[tuple[str, str, int]]]] = defaultdict(
            lambda: defaultdict(set)
        )
        times: dict[str, list[str]] = defaultdict(list)
        rows = snap.rows()
        for key in sorted(rows, key=_sort_key):
            row, ev = rows[key], _event_of(key)
            row_robot = _row_robot(row, snap.robots)
            row_season = next((s["season"] for s in row.sessions), ev[:4])
            if (event is not None and ev != event) or (robot is not None and row_robot != robot):
                continue
            if season is not None and str(row_season) != str(season):
                continue
            for s in row.sessions:
                for u in snap.unmapped.get(s["session_id"], []):
                    devices[ev][row_robot or "unknown"].add((u["bus"], u["model"], u["can_id"]))
                start = (snap.wpilog(s) or {}).get("utc_start")
                times[ev] += [start] if start else []
            by_event[ev].append(_row_dict(key, row, row_robot, _Checks(snap, row, row_robot).all()))
        state = self._schedule_state()
        events = []
        for ev, ev_rows in by_event.items():
            cached = schedule.load_schedule(self.lake.meta, ev) if state.team else None
            ev_rows += _missing_rows(ev, {r["match_key"] for r in ev_rows}, cached, state)
            ev_rows.sort(key=lambda r: _sort_key(r["match_key"]))
            summary = _event_dict(ev, ev_rows, devices[ev])
            events.append({**summary, "schedule": state.describe(cached)})
        events.sort(key=lambda e: (max(times[e["event"]], default=""), e["event"]), reverse=True)
        outside = sorted(snap.outside, key=lambda e: e["name"])
        extra = {"combos": _combos(snap, rows)} if with_combos else {}
        return {**extra, "events": events, "not_in_match": outside,
                "not_a_match": snap.not_a_match(season, robot)}  # fmt: skip


@dataclass(frozen=True)
class _ScheduleState:
    """Whether the missing match check can run: a team and a read key, then a cached schedule."""

    team: int | None
    reason: str | None

    def describe(self, cached: schedule.Schedule | None) -> Row:
        if self.team is None or cached is None:
            reason = self.reason or "not fetched yet: derive fetches it while this laptop is online"
            message = f"Missing matches not checked: no schedule ({reason})"
            return {"checked": False, "message": message, "fetched_at": None}
        fetched = cached.fetched_at.isoformat()
        message = f"Qualification schedule from The Blue Alliance, fetched {fetched[:16]}Z"
        return {"checked": True, "message": message, "fetched_at": fetched}


def _missing_rows(ev: str, present: set[str], cached: schedule.Schedule | None,
                  state: _ScheduleState) -> list[Row]:  # fmt: skip
    """A row for each qualification match the team played by the schedule with no log at all."""
    if cached is None or state.team is None:
        return []
    out = []
    for m in cached.matches:
        key = f"{ev}_qm{m.match_number}"
        if not m.played or key in present:
            continue
        message = (
            f"{state.team} played {match_label(key)} by The Blue Alliance's schedule (fetched"
            f" {cached.fetched_at.date().isoformat()}), but no log of it is in the lake. Look on"
            " the robot's USB stick, and check that the robot pull ran"
        )
        checks = [_check("Logs", "missing-match", "warning", message)]
        lights = {g: "warning" if g == "Logs" else "ok" for g in GROUPS}
        row: Row = {"match_key": key, "label": match_label(key), "robot": None, "sessions": []}
        out.append({**row, "lights": lights, "level": "warning", "checks": checks, "missing": True})
    return out


def _combos(snap: _Snapshots, rows: dict[str, _Row]) -> list[Row]:
    """Every (season, robot, event) the audit holds, unfiltered, with its latest wpilog start,
    for the shared filter bar (view-filters); History's come from gold, which a match with no
    wpilog never reaches."""
    last: dict[tuple[str, str | None, str], str] = {}
    for key, row in rows.items():
        ev = _event_of(key)
        season = str(next((s["season"] for s in row.sessions), ev[:4]))
        combo = (season, _row_robot(row, snap.robots), ev)
        starts = [(snap.wpilog(s) or {}).get("utc_start") or "" for s in row.sessions]
        last[combo] = max([last.get(combo, ""), *starts])
    return [{"season": c[0], "robot": c[1], "event": c[2], "last": t or None}
            for c, t in sorted(last.items(), key=lambda kv: (kv[0][0], kv[0][2]))]  # fmt: skip


def imports_link(key: str) -> str:
    return f"#view=imports&event={_event_of(key)}&match={key}"


class _Arrivals:
    """How each file reached the lake (design D-f): the pull ledger's row for its hash (a robot
    pull with the host, or a USB stick with the label the journal's `pull-start` recorded, else
    the volume id), else a manual import in the activity journal, else not recorded (None)."""

    def __init__(self, pulls: list[Row], meta: Path) -> None:
        done = ("verified", "size-verified")
        self.pulls = {p["sha256"]: p for p in pulls if p["sha256"] and p["status"] in done}
        parents: dict[str, str | None] = {}
        self.manual: set[str] = set()
        self.roots: dict[str, set[str]] = defaultdict(set)  # file hash -> its imports' roots
        self.labels: dict[str, str] = {}  # root run -> the volume label it copied from
        for event in activity.read_journal(meta):
            run, parent = event["run"], event.get("parent")
            parents.setdefault(run, parent if isinstance(parent, str) else None)
            root, seen = run, {run}
            while (up := parents.get(root)) and up not in seen:  # a looped journal ends here
                root = up
                seen.add(up)
            if event["kind"] == "file" and isinstance(event.get("sha256"), str):
                self.roots[event["sha256"]].add(root)
                if event.get("trigger") == "manual":
                    self.manual.add(event["sha256"])
            elif event["kind"] == "pull-start" and event.get("source") == "volume":
                self.labels.setdefault(root, str(event.get("label") or ""))

    def of(self, sha: str) -> Row | None:
        pull = self.pulls.get(sha)
        if pull is not None:
            if pull["source_kind"] == "robot":
                return {"how": "robot pull", "source": pull["source_id"]}
            labels = [self.labels[r] for r in sorted(self.roots.get(sha, ())) if self.labels.get(r)]
            return {"how": "USB stick", "source": labels[0] if labels else pull["source_id"]}
        if sha in self.manual:
            return {"how": "manual import", "source": None}
        return None


def _row_robot(row: _Row, robots: dict[str, RobotConfig]) -> str | None:
    """The row's robot: one with a robot file first, else any named robot."""
    named = [s["robot"] for s in row.sessions if s["robot"] and s["robot"] != "unknown"]
    return next((r for r in named if r in robots), next(iter(named), None))


def _row_dict(key: str, row: _Row, robot: str | None, checks: list[Row]) -> Row:
    lights = {g: _worst(c["level"] for c in checks if c["group"] == g) for g in GROUPS}
    return {
        "match_key": key,
        "label": match_label(key),
        "robot": robot,
        "sessions": [s["session_id"] for s in row.sessions],
        "lights": lights,
        "level": _worst(lights.values()),
        "checks": checks,
        "missing": False,
    }


def _event_dict(ev: str, rows: list[Row], devices: dict[str, set[tuple[str, str, int]]]) -> Row:
    counts = dict.fromkeys(LEVELS, 0)
    for r in rows:
        counts[r["level"]] += 1
    warnings = [
        {
            "level": "warning",
            "robot": robot,
            "message": f"{robot}: {_plural(len(found), 'device')} on its buses not in the robot"
            " file, so their data isn't mapped to a slot. Add them in Setup, then run"
            " `flashpoint derive`",
            "link": setup_robot_link(robot),
        }
        for robot, found in sorted(devices.items())
    ]
    return {"event": ev, "rows": rows, "counts": counts, "warnings": warnings}


class _Checks:
    """Every check of one row that is not `ok`. Checks run on the sessions with a wpilog (or,
    with none, on every session); each other session is a Logs warning (design D-b)."""

    def __init__(self, snap: _Snapshots, row: _Row, robot_id: str | None) -> None:
        self.snap, self.row, self.robot_id = snap, row, robot_id
        self.robot = snap.robots.get(robot_id or "")
        self.with_wpilog = [s for s in row.sessions if s["wpilog_id"]]
        self.main = self.with_wpilog or row.sessions
        self.extra = [s for s in row.sessions if s not in self.main]

    def all(self) -> list[Row]:
        out = [*self.logs(), *self.imports(), *self.coverage(), *self.timing(), *self.identity()]
        seen: set[tuple[str, str]] = set()
        unique = []
        for c in out:
            if (c["id"], c["message"]) not in seen:
                seen.add((c["id"], c["message"]))
                unique.append(c)
        return unique

    def logs(self) -> list[Row]:
        out = [] if self.with_wpilog else [_check("Logs", "no-wpilog", "problem", NO_WPILOG)]
        for s in self.main:
            hoots = self.snap.hoots.get(s["session_id"], [])
            if self.robot is None:
                if not hoots:
                    message = "No hoot, and no robot file says which buses to expect"
                    out.append(_check("Logs", "no-hoot", "warning", message))
                continue
            for bus in sorted({slot.bus for slot in self.robot.slots}):
                if not any(_bus_matches(bus, h["bus"] or "") for h in hoots):
                    message = (
                        f"No hoot from the {_bus_label(bus)} bus, which {self.robot.robot} has"
                        " slots on: those devices have no data for this match"
                    )
                    out.append(_check("Logs", "missing-bus", "warning", message))
        for s in self.extra:
            shown = ", ".join(self.snap.name(i) for i in self.snap.session_files(s))
            message = f"A second set of logs for this match isn't aligned to its wpilog: {shown}"
            out.append(_check("Logs", "unaligned-session", "warning", message))
        return out

    def imports(self) -> list[Row]:
        out = []
        for f in self.row.bad_files:
            message, command = bad_file_text(f)
            if f["stage"] == "failed":
                out.append(_check("Import", "ingest-failed", "warning", message))
            else:
                out.append(_check("Import", "quarantined", "problem", message, command=command))
        for p in self.row.given_up:
            message = given_up_text(p)
            out.append(_check("Import", "pull-given-up", "warning", message))
        return out

    def coverage(self) -> list[Row]:
        short, lost = [], False
        for s in self.main:
            for log_id in self.snap.session_files(s):
                warnings = ((self.snap.files.get(log_id) or {}).get("warnings") or "").split(",")
                if SHORT_COVERAGE in warnings:
                    short.append(self.snap.name(log_id))
                lost = lost or INCOMPLETE_READ in warnings
            wpilog = self.snap.wpilog(s) or {}
            lost = lost or (wpilog.get("truncated_bytes") or 0) > 0
            lost = lost or (wpilog.get("orphan_records") or 0) > 0
        out = []
        if short:
            message = (
                f"{', '.join(short)}: the log's tail was lost, usually at power-off (it ends well"
                " before the other logs of this match); everything before it is imported"
            )
            out.append(_check("Import", "short-coverage", "info", message))
        if lost:
            out.append(_check("Import", "lost-tail", "info", LOST_TAIL))
        return out

    def timing(self) -> list[Row]:
        out = []
        for s in self.main:
            for h in self.snap.hoots.get(s["session_id"], []):
                if h["confidence"] in LOW_CONFIDENCE:
                    message = (
                        f"The {_bus_label(h['bus'])} hoot is aligned with {h['confidence']}"
                        f" confidence, by {h['method']}: events may be off in time"
                    )
                    out.append(_check("Timing", "alignment", "warning", message))
            wpilog = self.snap.wpilog(s)
            if wpilog and wpilog["anchor_source"] != "systemTime":
                source = wpilog["anchor_source"] or "none"
                message = (
                    f"The wpilog's clock is anchored by {ANCHORS.get(source, source)}, not"
                    " systemTime: its wall-clock times may be off"
                )
                out.append(_check("Timing", "anchor", "warning", message))
        return out

    def identity(self) -> list[Row]:
        out = []
        link = setup_robot_link(self.robot_id) if self.robot_id else None
        devices = sorted(
            {(u["bus"], u["model"], u["can_id"])
             for s in self.main for u in self.snap.unmapped.get(s["session_id"], [])}
        )  # fmt: skip
        if devices:
            shown = ", ".join(
                f"{model} CAN id {can_id} on the {_bus_label(bus)} bus"
                for bus, model, can_id in devices
            )
            message = f"Not in the robot file: {shown}"
            out.append(_check("Identity", "unmapped-devices", "info", message, link=link))
        for s in self.main:
            wpilog = self.snap.wpilog(s)
            if wpilog and wpilog["inventory"] != "present":
                out.append(_check("Identity", "no-inventory", "info", NO_INVENTORY))
            n = self.snap.missing.get(s["session_id"], 0)
            if n:
                message = f"{_plural(n, 'signal')} the robot file declares not logged"
                out.append(_check("Identity", "missing-signals", "info", message))
        return out + self.framing()

    def framing(self) -> list[Row]:
        if not self.main:
            return []
        sources = set().union(*(self.snap.framing.get(s["session_id"], set()) for s in self.main))
        if "hoot-robot-mode" in sources:
            return []
        if "ds" in sources:
            return [_check("Identity", "framing", "info", DS_FRAMING)]
        return [_check("Identity", "framing", "warning", NO_FRAMING)]
