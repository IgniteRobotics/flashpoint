## Why

Acquire guesses which robot files are still being written from timestamps, and the rio clock can't be trusted, so logs are lost or stuck.

- **#151:** a wpilog stays `FRC_TBD_<random>.wpilog` until the Driver Station connects and sets the rio clock, and WPILib deletes every `FRC_TBD_` log when robot code next starts. Acquire skips the newest wpilog until that restart, so the log is lost and nobody is told. A 40-minute pit session's wpilog was lost this way on 2026-12-09. Any boot without the DS loses its wpilog.
- **#152:** with the clock reset, Phoenix writes several boots' hoots into one session folder. Acquire treats every hoot in the newest folder as active, so finished hoots from earlier boots are skipped, possibly forever (8 hoots, about 260 MB, on 2026-12-09). Comparing mtimes can't fix it: a finished hoot can carry a later mtime than the open one.

Roadmap phase: follow-up to P3 (Acquire & automate), `docs/rewrite/06-roadmap.md` § P3, and the P3 design's "Live rio results (2026-12-09)". Milestone M3 of the MVP release (#68). Both issues gate removing the robot-pull beta label (#74). No pitfall in `03-pitfalls-and-performance.md` covers them.

## What Changes

- **Active means open (#152).** Acquire asks the rio which log files are open, over the SSH session it already has, and treats a file as active only if robot code holds it open. Finished hoots in a shared folder are pulled. This replaces the newest-wpilog and newest-hoot-folder rule. The old rule stays as the fallback when the open-file listing can't be read, and for a root's hoots when it sees no open hoot there (robot code stopped, or a hoot writer acquire can't see). Each is logged once per connection. Wpilogs are written by robot code as the same user acquire logs in as, so with a usable listing a wpilog that isn't open is closed and pulled: stopping robot code saves its `FRC_TBD_` log before the next start deletes it.
- **A file that changes during its copy is not a failed attempt.** It is retried next cycle without counting towards the 3-attempt limit, so a misjudged active file can't end up `failed`.
- **TBD warning (#151).** When an open wpilog is still named `FRC_TBD_`, the watch log (once per file), the dry run, and `doctor` warn that robot code will delete it on restart, and say what to do: connect the Driver Station so the log is renamed, or run `flashpoint acquire --include-active` before restarting robot code.
- **TBD loss report (#151).** A `FRC_TBD_` log the watch saw open, then saw gone without having pulled it, is reported once by name in the watch log and shown by `doctor`.
- **Docs:** the robot-side DataLog page and the auto-import how-to explain the rename condition, how to check the rio clock, and the workaround.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `log-acquisition`: "Active files are not pulled by default" changes from timestamps to open files, with the fallback. Adds requirements for a file that changes during its copy and for TBD logs that robot code will delete.

## Impact

- Code: `src/flashpoint/acquire/` `robot.py`, `transfer.py`, `cycle.py`, `watch.py`.
- Tests: the fake robot learns the listing command, open files, and a clock-reset layout; new tests across `tests/acquire/`.
- Docs: `docs/guide/robot-side/datalog.md`, `docs/guide/how-to/auto-import.md`, the P3 design's "Live rio results".
- One extra SSH command per robot connection. Nothing is written to the robot.

## Non-goals

- Pulling an open `FRC_TBD_` log automatically before it is deleted (#151 option 3). That needs a throttle and a story for repeated partial copies, so it is follow-up #157.
- Fixing why the rio clock isn't set (the DS sets it on connect; no DS, no clock).
- Hashing at idle priority with `chrt`/`ionice` (#149).
- Removable volumes. Nothing writes to a stick in the pit machine, so their rules don't change.
