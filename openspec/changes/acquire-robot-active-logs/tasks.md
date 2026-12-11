## 1. Fake robot

- [x] 1.1 Teach `tests/acquire/fake_robot.py` the open-file listing (design §1): an `open_files: set[str]` of fake-robot paths, a `root_links: dict[str, str]` for roots reached through a symlink, `proc_unreadable: bool` (the listing prints no `->` lines), and `busybox_ls: bool` (a different column layout, same ` -> target` tail). `_execute` answers the design's command with `root\t…` lines and `ls -l`-style fd lines for the open files, plus 3 fd lines for the shell's own streams, and a ` (deleted)` target. Add tests in `tests/acquire/test_fake_robot.py` for each switch. Verify with `PYENV_VERSION=flashpoint poetry run pytest tests/acquire/test_fake_robot.py`.
- [x] 1.2 Add a clock-reset fixture helper to `tests/acquire/helpers.py`: one hoot folder holding finished hoots from two earlier boots plus the current boot's open rio and CANivore hoots, a finished hoot with a later mtime than the open ones, and an open `FRC_TBD_` wpilog next to an older closed `FRC_` wpilog (the #152 listing from 2026-12-09, at small sizes). Verify the 1.1 tests still pass.

## 2. Tests first

- [x] 2.1 `tests/acquire/test_robot_client.py`: `open_logs()` returns the open `(root, relpath)` set from the fake robot; it maps a symlinked root to its configured path; drops ` (deleted)` and non-log targets; parses busybox output; and returns `None` when `/proc` is unreadable. Verify they fail on the current code.
- [x] 2.2 `tests/acquire/test_selection.py`: one test per scenario of the modified "Active files are not pulled by default", using the 1.2 fixture where it fits: finished hoots from earlier boots pulled; a closed newest wpilog pulled and an open older one skipped; listing unavailable means today's rule plus one log line per connection; robot code stopped means wpilogs are pulled and hoots fall back, with one line; hoot writer not visible means hoots fall back and wpilogs don't; symlinked root; include-active and completed-copy unchanged. Verify the new ones fail and the unchanged ones still pass.
- [x] 2.3 `tests/acquire/test_transfer.py`: one test per scenario of "A file that changes during its copy is not a failed attempt": growth during the copy gives `RETRY`/`changed-during-copy` with no ledger attempt and no inbox file; three growing cycles never reach `failed`; an unchanged file with a bad hash still fails on its third attempt. Verify the new ones fail.
- [x] 2.4 `tests/acquire/test_cycle.py` and `tests/acquire/test_watch.py`: one test per scenario of "Warning for logs robot code will delete": the warning is logged once across 10 cycles and is in the status after each; the dry run prints the warning, doesn't count the file, and exits 0; a rename clears the warning with no loss; a deletion is logged once and listed by `describe_status` (newest first, at most 10); no loss after an include-active pull; no loss when the robot is unreachable for a cycle; a closed TBD log is pulled with no warning; an older status file without the new keys still describes. Verify they fail.

## 3. Open-file listing

- [x] 3.1 Add `RobotClient.open_logs()` in `src/flashpoint/acquire/robot.py` (design §1): one exec, parse the root lines and the text after the last ` -> `, filter to log suffixes under each root's real path, drop ` (deleted)`, and return `None` when no `->` line came back or the exec raised. Verify the 2.1 tests pass.

## 4. Active rule

- [x] 4.1 Change `active_files()` in `src/flashpoint/acquire/transfer.py` to take the open set and apply design §2: the open rule, a fallback per root for hoots only (decided 2026-12-11), and today's rule when the set is `None`. Return which fallbacks applied, so the caller can log them once per connection. Call it from `select_robot_files` with `client.open_logs()`. Verify the 2.2 tests pass and `tests/acquire/test_acquire_e2e.py` still passes.

## 5. Changed during the copy

- [x] 5.1 In `transfer.py`, make `_RobotHash.expected` re-stat every file. When a non-active file's `(size, mtime)` differs from the listing, raise `_ChangedDuringCopyError`. `verified_copy` returns `RETRY` with reason `changed-during-copy` without `record_failure` (design §3). Keep the accept-on-size path for active pulls. Verify the 2.3 tests pass and the existing transfer tests still do.

## 6. TBD warnings and losses

- [x] 6.1 Add `tbd_active` to `RobotSelection` and `SourceOutcome` (`transfer.py`, `cycle.py`), and print the warning line in `_dry_run` (`watch.py`). Verify the dry-run tests from 2.4 pass.
- [x] 6.2 In the status writer in `src/flashpoint/acquire/watch.py`, add the TBD memory (design §4): the warning logged once per path, `tbd-active` status warnings, loss detection with the rename guard and the pulled check, a `tbd_lost` list capped at 10, and `describe_status` lines read with defaults. Verify the 2.4 tests pass.
- [x] 6.3 Run `PYENV_VERSION=flashpoint poetry run pytest tests/acquire tests/live`, `poetry run ruff check .`, and `poetry run mypy`. Verify all pass.

## 7. Field check and docs

- [ ] 7.1 [HUMAN] At the next robot session, with robot code running and the DS **not** connected (so the clock stays reset), run `flashpoint acquire --dry-run` with verbose logging against the rio. Verify: no "cannot list open files" or "no open hoot seen" line; the current boot's wpilog, rio hoot, and CANivore hoot are the only files reported active; finished hoots in the same folder are listed to copy; the `FRC_TBD_` warning appears. Record the listing time (`time ssh lvuser@<rio> 'ls -l /proc/[0-9]*/fd/ 2>/dev/null | wc -l'`). Then stop robot code without restarting it (or disable its start) and verify the `FRC_TBD_` wpilog is pulled on the next cycle and the warning clears. Start a fresh session without the DS, then restart robot code with the watch running and verify the loss line appears once. If the CANivore hoot doesn't show as open, stop and revise design §2 before merging. Record the results on #152 and #151.
- [x] 7.2 In `docs/guide/robot-side/datalog.md`, expand the `FRC_TBD_` bullet: the log is renamed only after the Driver Station connects and the rio clock is valid, robot code deletes `FRC_TBD_` logs on start, how to check the clock (`ssh lvuser@roborio-TEAM-frc.local date`), and the workaround (connect the DS, even disabled, for a few seconds in any session worth keeping, or `flashpoint acquire --include-active` before restarting). Verify with `PYENV_VERSION=flashpoint poetry run pytest tests/test_docs_robot_side.py tests/test_docs_links.py`.
- [x] 7.3 In `docs/guide/how-to/auto-import.md`: under "What it does", say a file is skipped while robot code holds it open (finished files are pulled even when the rio clock was reset). Add troubleshooting rows for the TBD warning, the TBD loss line, and "cannot list open files; using the newest-file rule". Verify with `PYENV_VERSION=flashpoint poetry run pytest tests/test_docs*.py`.
- [x] 7.4 Update `docs/rewrite/06-roadmap.md` § P3, and the "Clock reset" bullet of the P3 design's "Live rio results" (`openspec/changes/archive/2026-11-15-p3-log-acquisition/design.md`): the active rule now asks the robot for open files (`acquire-robot-active-logs`, #151, #152) and falls back to the newest-file rule. Verify `poetry run pytest tests/test_docs_links.py` passes.

## 8. Check

- [x] 8.1 Run `env -u NODE_OPTIONS openspec validate acquire-robot-active-logs --strict` and the full suite (`PYENV_VERSION=flashpoint poetry run pytest`, then `-m browser`). Verify both pass.
- [ ] 8.2 After 7.1 passes, note on #74 that #151 and #152 are done, so `mvp-install-and-first-run` 8.5 can drop the robot-pull beta label.
