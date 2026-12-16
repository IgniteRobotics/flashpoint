"""Synthetic lakes for the Imports audit: rows go through the real ledger and pull ledger, then
out to the meta snapshots the audit reads (import-status-view design D-a)."""

import hashlib
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from flashpoint import config
from flashpoint.acquire.pulls import PullKey, PullLedger, PullStatus
from flashpoint.lake.ledger import Ledger, Stage
from flashpoint.lake.paths import LakePaths
from flashpoint.meta import schedule

CANIVORE = "6E9415C3394C485320202050101C18FF"
ROBOT = "2026-comp"  # tests/conftest.py points FLASHPOINT_CONFIG at the repo's config/
FILE_LEVEL = {"pm": "P", "qm": "Q", "e": "E"}


def sha(name: str) -> str:
    return hashlib.sha256(name.encode()).hexdigest()


def _parts(match_key: str) -> tuple[str, str, str]:
    """`2026gacmp_qm7` -> ("2026", "GACMP", "Q7")."""
    event, match = match_key.split("_", 1)
    level = match.rstrip("0123456789r").rstrip("0123456789")
    number = match[len(level) :].split("r")[0]
    return event[:4], event[4:].upper(), f"{FILE_LEVEL[level]}{number}"


@dataclass
class Hoot:
    bus: str = "rio"
    confidence: str | None = "high"
    method: str | None = "payload-match"
    warnings: tuple[str, ...] = ()


@dataclass
class AuditLake:
    root: Path
    lake: LakePaths = field(init=False)
    _clock: int = field(default=0, init=False)

    def __post_init__(self) -> None:
        self.lake = LakePaths(self.root)
        self.lake.ensure()
        self.ledger = Ledger(self.lake.ledger)
        self.pull_ledger = PullLedger(self.lake.ledger)

    # --- files -----------------------------------------------------------------------------

    def _file(self, name: str, kind: str, stage: Stage, reason: str | None = None,
              warnings: tuple[str, ...] = ()) -> str:  # fmt: skip
        digest = sha(name)
        self.ledger.register(digest, kind, 1000, Path("/inbox") / name)
        if stage is Stage.QUARANTINED:
            self.ledger.quarantine(digest, reason or "empty-file", config.PIPELINE_VERSION)
        elif stage is Stage.FAILED:
            self.ledger.fail(digest, reason or "owlet-not-cached", config.PIPELINE_VERSION)
        else:
            self.ledger.set_stage(digest, stage, config.PIPELINE_VERSION, ",".join(warnings))
        return digest

    def quarantined(self, name: str, reason: str = "empty-file") -> str:
        kind = "hoot" if name.endswith(".hoot") else "wpilog"
        return self._file(name, kind, Stage.QUARANTINED, reason)

    def failed(self, name: str, reason: str = "owlet-not-cached") -> str:
        kind = "hoot" if name.endswith(".hoot") else "wpilog"
        return self._file(name, kind, Stage.FAILED, reason)

    def pull(self, remote_path: str, status: str = "failed", reason: str = "size-mismatch",
             source_kind: str = "robot", source_id: str = "10.68.29.2") -> None:  # fmt: skip
        key = PullKey(source_kind, source_id, remote_path, 1000, 1)
        attempts = 3 if status == PullStatus.FAILED else 1
        for _ in range(attempts):
            self.pull_ledger.record_failure(key, reason)

    # --- sessions --------------------------------------------------------------------------

    def match(
        self,
        match_key: str,
        *,
        robot: str | None = ROBOT,
        wpilog: bool = True,
        hoots: tuple[Hoot, ...] = (Hoot("rio"), Hoot(CANIVORE)),
        anchor: str = "systemTime",
        inventory: str = "present",
        framing: str | None = "hoot-robot-mode",
        wpilog_warnings: tuple[str, ...] = (),
        truncated_bytes: int = 0,
        orphan_records: int = 0,
        unmapped: tuple[tuple[str, str, int], ...] = (),
        missing_signals: int = 0,
        session_id: str | None = None,
        kind: str = "match",
        start: str | None = None,
        name_tag: str = "",
    ) -> str:
        """One session. `match_key` None makes a non-match session (kind `non-match`)."""
        self._clock += 1
        start = start or datetime(2026, 3, 8, 12, self._clock % 60, tzinfo=UTC).isoformat()
        stamp = datetime.fromisoformat(start).strftime("%Y-%m-%d_%H-%M-%S")
        if match_key:
            season, event, match = _parts(match_key)
            day, time = stamp[:10].replace("-", ""), stamp[11:].replace("-", "")
            wpilog_name = f"FRC_{day}_{time}_{event}_{match}{name_tag}.wpilog"
            hoot_prefix = f"{event}_{match}_"
        else:
            season, wpilog_name, hoot_prefix = "2026", f"FRC_{stamp}{name_tag}.wpilog", ""
        sid = session_id or f"s-{match_key or 'practice'}-{self._clock}"
        wpilog_id = None
        if wpilog:
            wpilog_id = self._file(wpilog_name, "wpilog", Stage.SUCCESS, warnings=wpilog_warnings)
            self.ledger.execute(
                "INSERT INTO logs (log_id, kind, season, filename, anchor_source, utc_start,"
                " truncated_bytes, orphan_records, inventory) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (wpilog_id, "wpilog", season, wpilog_name, anchor, start, truncated_bytes,
                 orphan_records, inventory),
            )  # fmt: skip
        self.ledger.execute(
            "INSERT INTO sessions (session_id, wpilog_id, robot, season, match_key, match_source,"
            " kind, warnings) VALUES (?, ?, ?, ?, ?, ?, ?, NULL)",
            (sid, wpilog_id, robot or "unknown", season, match_key,
             "filename" if match_key else "none", kind if match_key else "non-match"),
        )  # fmt: skip
        for hoot in hoots:
            name = f"{hoot_prefix}{hoot.bus}_{stamp}{name_tag}.hoot"
            log_id = self._file(name, "hoot", Stage.SUCCESS, warnings=hoot.warnings)
            self.ledger.execute(
                "INSERT INTO logs (log_id, kind, season, filename) VALUES (?, ?, ?, ?)",
                (log_id, "hoot", season, name),
            )
            self.ledger.execute(
                "INSERT INTO hoot_logs (log_id, bus, session_stamp, read_status, integrity)"
                " VALUES (?, ?, ?, ?, ?)",
                (log_id, hoot.bus, stamp,
                 "incomplete" if "incomplete-read" in hoot.warnings else "complete",
                 "short-coverage" if "short-coverage" in hoot.warnings else "ok"),
            )  # fmt: skip
            self.ledger.execute(
                "INSERT INTO session_hoots (log_id, session_id, hoot_group, bus, method,"
                " confidence) VALUES (?, ?, ?, ?, ?, ?)",
                (log_id, sid, stamp, hoot.bus, hoot.method if wpilog else None,
                 hoot.confidence if wpilog else None),
            )  # fmt: skip
        if framing:
            for phase in ("auto", "teleop"):
                self.ledger.execute(
                    "INSERT INTO match_phases (session_id, phase, start_us, end_us, source)"
                    " VALUES (?, ?, 0, 1, ?)",
                    (sid, phase, framing),
                )
        for bus, model, can_id in unmapped:
            self.ledger.execute(
                "INSERT INTO unmapped_devices (session_id, bus, model, can_id, source)"
                " VALUES (?, ?, ?, ?, 'hoot')",
                (sid, bus, model, can_id),
            )
        for i in range(missing_signals):
            self.ledger.execute(
                "INSERT INTO missing_signals (session_id, signal_id, reason)"
                " VALUES (?, ?, 'missing')",
                (sid, f"signal-{i}"),
            )
        return sid

    def schedule(self, event_key: str, played: list[int], unplayed: tuple[int, ...] = (),
                 fetched_at: datetime | None = None) -> None:  # fmt: skip
        matches = [schedule.ScheduledMatch(n, True) for n in played]
        matches += [schedule.ScheduledMatch(n, False) for n in unplayed]
        when = fetched_at or datetime(2026, 3, 9, tzinfo=UTC)
        schedule.write_schedule(
            self.lake.meta, event_key, sorted(matches, key=lambda m: m.match_number), when
        )

    def done(self) -> LakePaths:
        self.ledger.export_snapshots(self.lake.meta)
        self.ledger.close()
        self.pull_ledger.close()
        return self.lake


def rows_by_label(event: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {row["label"]: row for row in event["rows"]}


def check(row: dict[str, Any], check_id: str) -> dict[str, Any]:
    found = [c for c in row["checks"] if c["id"] == check_id]
    assert len(found) == 1, (check_id, row["checks"])
    result: dict[str, Any] = found[0]
    return result
