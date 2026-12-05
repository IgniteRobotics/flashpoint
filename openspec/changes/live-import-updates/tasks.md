## 1. Before starting

- [x] 1.1 Rebase `feature/23-live-import-updates` onto `development`, and check that no change merged since 2026-12-05 touches `cli._derive_and_report`, `acquire/cycle.py`'s subprocess steps or `FP.loadIndex`; verify `openspec validate live-import-updates --strict` passes
  Done 2026-12-05: `development` has no commits since 58dd298, so no rebase was needed; validate passes.
- [x] 1.2 File a follow-up issue "Byte-level pull progress in the import indicator" (MB done and MB/s for a robot pull, needs the robot to test), labelled `enhancement`, linked from #23; verify the issue exists and is linked
  Done 2026-12-05: #148, labelled `enhancement`, linked from #23 in a comment.

## 2. The journal

- [ ] 2.1 Test first: `tests/test_activity_journal.py` for the line format (every field in "Activity journal"), run ids unique across two processes started in the same second, env linking (parent and trigger inherited, a root with no variables is `manual`), `alive` written after 15 s of silence (with an injected clock), rotation at 5 MB keeping 3 parts, a read-only journal (one warning, no exception), a lock held over 2 s (one warning, the line dropped), and a torn last line skipped by the reader; verify they fail
- [ ] 2.2 Add `src/flashpoint/activity.py`: the writer, lock and rotation (design D-a), env linking (D-b) and the `alive` thread (D-c); verify 2.1 passes
- [ ] 2.3 Test first, then pass: a concurrency test with 3 processes writing 500 lines each at once; every line parses and each run's lines are in order (scenario "Concurrent writers"); verify it passes 20 times in a row locally

## 3. Steps write the journal

- [ ] 3.1 Test first: CLI tests on a synthetic lake for `ingest` and `rebuild` (`run-start` counts, one `file` event per processed file with name, hash, kind, result, reason, warnings; `run-end` outcome and counts; the ingest's `run-end` after its derive and report runs), "Nothing new", and "Read-only journal"; plus a corpus-marker test for "Manual ingest of Q7" and "Quarantined file"; verify they fail
- [ ] 3.2 Write the events from `Ingestor` and `cli.py` (ingest, rebuild), with the root `run-end` written after `_derive_and_report` returns; verify 3.1 passes and `tests/test_ingest.py`, `tests/test_cli.py` and `tests/test_ingest_derive_failure.py` still pass
- [ ] 3.3 Test first, then implement: `derive` (`run-end` with sessions rebuilt or the error) and `report` (`run-end` with the match keys written, or the error, including "another build holds the lock"), as children of an ingest and as manual roots; verify the tests and `tests/test_cli_report.py` pass
- [ ] 3.4 Test first: acquire tests with the test volume and the fake robot for "Idle watch cycles", "One import from the watch" (`pull-start`, `pull-file`, `pull-end`, `eject-ok`, linked children, the `acquire` `run-end` last), a dry run writing nothing, and "Watch stopped" (SIGTERM during ingest → `stopped`); verify they fail
- [ ] 3.5 Write the events from `acquire/cycle.py` and `acquire/watch.py`, setting the trigger and parent for its subprocesses; verify 3.4 passes and `pytest tests/acquire` passes
- [ ] 3.6 Test first, then implement: `serve`'s robot-file rebuild sets trigger `setup` with no parent (scenario "Robot-file save" in `import-activity`); verify the test and `tests/web/test_api.py` pass

- [ ] 3.7 Test first: "Backup and restore keep the history" (local-directory remote), "Backup during an import" (a writer appending while `snapshot_meta` runs), and "Lake moved by copying the folder"; then copy the journal and its parts into the metadata snapshot under the journal lock (design D-k); verify the tests and `pytest tests/acquire/test_backup.py tests/acquire/test_backup_corpus.py` pass

## 4. Served activity state

- [ ] 4.1 Test first: reader tests for grouping by root, phases and progress, recent imports (10, newest first, with every field in "Served activity state"), interrupted runs ("Killed ingest", "Long conversion is not interrupted", with an injected clock), rotation ("Rotation"), and an empty lake; verify they fail
- [ ] 4.2 Add the incremental reader and run model (design D-e); verify 4.1 passes
- [ ] 4.3 Test first, then implement: the warnings (owlet from the Setup check, lake disk with a faked `disk_usage`, robot space from `acquire-status.json`, watch running and "watch stopped" per D-f, "Never used the watch", and "last import" clearing after a later success); cache the machine checks for 60 s and re-run them when an import ends (D-g); verify the tests pass
- [ ] 4.4 Test first, then implement: `GET /api/activity` in `web/server.py`, its JSON shape, a 5 MB generated journal answering cold in under 200 ms (perf marker), and "Static export" (no endpoint, no request); verify the tests pass and `pytest tests/web -m "not browser"` passes

## 5. Indicator and panel

- [ ] 5.1 Test first (browser marker): in `tests/web/test_browser_imports.py`, with a test helper that appends journal lines to the served lake, add "Busy while importing", "Problem beats idle", "Busy beats a warning", "Static export", "Quarantine in the panel", "Owlet fix", "Keyboard", and an interrupted import shown as a warning; verify they fail
- [ ] 5.2 Add the polling (2 s visible, 15 s hidden, at once on becoming visible), the indicator and the panel to `shell.js` and `shell.css` (design D-h, D-j); verify 5.1 passes, every existing browser test passes, and `pre-commit run --all-files` is clean
- [ ] 5.3 Check the header at 1280 px and at phone width with the longest busy text ("Copying 69 files from NO NAME +1 more") and the panel holding 10 imports: no header wrap, no page scroll; verify with screenshots attached to the PR

## 6. Notices and desktop notifications

- [ ] 6.1 Test first (browser marker): "Clean import", "Problem stays", "Failed derive", "Only skipped files", "Opening the page later", at most 3 notices, and a notice kept while hovered; verify they fail
- [ ] 6.2 Add the notices to `shell.js` (design D-h); verify 6.1 passes
- [ ] 6.3 Test first (browser marker, with the Notification API stubbed and permission granted): "Hidden tab" (one notification, tag = import id, click opens the match), visible page sends none, the setting remembered across a reload, "Shared on the pit network" (served on a non-local address: disabled with the reason), and storage that throws (setting off, app works); then implement (design D-i); verify the tests pass

## 7. Views refresh in place

- [ ] 7.1 Test first (browser marker): "New match while Replay is open", "Open match rebuilt" (cursor, zoom, tracks and rails kept, rebuilt notice), the match list's filters and scroll kept, and NEW cleared when the match is opened; verify they fail
- [ ] 7.2 Add the shell's `refresh()` hook, clear `FP.indexData` and the rewritten match payloads, and reload the open match in place in `views/replay.js`; verify 7.1 passes and every existing Replay browser test passes
- [ ] 7.3 Test first, then implement: History and Anomalies re-read after a derive with filters and scroll kept, every nav badge refreshes ("Anomalies after a derive"), Setup re-runs its checks, and the robot-file save message points at the indicator ("Robot-file save" in `import-notices`); verify the tests and the existing History, Anomalies and Setup browser tests pass
- [ ] 7.4 Update the `match-reports` acquire-watch browser or e2e test to "New match reaches Replay" without a page reload; verify it passes

## 8. Docs

- [ ] 8.1 Add `docs/guide/reference/views/import-indicator.md` (states and their order, the panel, warnings with their thresholds and fixes, notices, desktop notifications and where they work, refresh in place) and link it from the views reference nav; verify `pytest tests/test_docs.py tests/test_docs_links.py` passes
- [ ] 8.2 Update `docs/guide/how-to/auto-import.md` and `import-from-usb.md` (watch imports in the app; drop "reload the page"), `troubleshooting.md` (the owlet, disk and watch-stopped warnings, an interrupted import), `cli-reference.md` (the journal at `meta/activity.jsonl`, its parts, and that it is safe to delete), and `back-up-the-lake.md` / `move-to-another-laptop.md` (the activity history travels with the lake); verify `pytest tests/test_docs_how_to.py tests/test_docs_troubleshooting.py` passes and no page under `docs/guide/` tells users to reload Replay after an import
- [ ] 8.3 Add screenshots `import-indicator-busy` and `import-notice` to `docs/media-manifest.toml` and steps to `tools/docs-media.py` (driving a test journal), and capture them; verify the docs-media check passes
- [ ] 8.4 Update `docs/rewrite/06-roadmap.md` §"Live import updates": polling, not an event stream (D-d); data problems and the one problem list move to the Import status view (#19); verify the section matches this change's proposal

## 9. Verify and hand over

- [ ] 9.1 Run the full suite (`PYENV_VERSION=flashpoint poetry run pytest`, `-m browser` with `env -u NODE_OPTIONS`, `-m corpus`), `ruff check .`, `mypy`, and `openspec validate live-import-updates --strict`; verify all pass
- [ ] 9.2 [HUMAN] Pit check with the robot, not before 2026-12-12 (the robot is out the week of 2026-12-05): `serve` and the acquire watch running on the pit laptop, play a match, and watch the robot pull. Verify the indicator goes pulling → importing → deriving → building Replay, one notice names the match, an open Replay lists it without a reload, and stopping the watch shows "watch stopped" within 2 minutes. Record the result on #13 "At the robot"
- [ ] 9.3 [HUMAN] Desktop notifications on macOS (Chrome and Safari) and Windows 11 (Edge): with the tab in the background, import corpus `2026-gacmp-q7` from a USB stick. Verify one notification per import and that clicking it opens the match. Record the result on #13
