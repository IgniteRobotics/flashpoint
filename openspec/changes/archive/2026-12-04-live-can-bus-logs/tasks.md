## 1. Tests first

- [x] 1.1 In `tests/web/test_browser_live.py`, add browser tests for "Events stay in their bus's log", "Restart shown on every bus", "Bus episode in its bus's log", "Log beside its bus" (1280 px) and "Log above its bus on a phone" (390 px), plus one that a bus's log keeps its scroll position and keyboard focus while snapshots arrive (design D-b). Update the tests that read the single log to the per-bus logs: "Marked shake test", "Reload drops marks", "Episode lines in the log", the keyboard-focus test, newest first with enabled tags, bus-wide event, unknown contract version, and dropout shown within a second. Verify the new and updated tests fail before 2.1 (`env -u NODE_OPTIONS PYENV_VERSION=flashpoint poetry run pytest -m browser tests/web/test_browser_live.py`)
- [x] 1.2 Extend `tests/test_docs_live_can.py`: the view reference says each bus has its own log and where it sits; verify it fails before 3.1

## 2. View

- [x] 2.1 In `web/static/views/live-can.js`, render one event log per bus section, newest first. Keep one log element per bus in one persistent panel per bus, and rebuild only the panel's other parts on each snapshot (design D-b). Route each event by its `bus`, put restart events in every bus's log, and apply the 500-event cap per bus (D-c). Remove the shared log column (D-d). Verify 1.1 passes and the other Live CAN browser tests still pass
- [x] 2.2 In `shell.css`, make each bus section two columns: grid and counts left, log right. Below the existing 960 px breakpoint, the log goes above its bus's cards. Verify "Log beside its bus" and "Log above its bus on a phone" pass, and `pre-commit run --all-files` (biome) is clean
- [x] 2.3 Label each bus's log for screen readers with its bus ("DriveTrain events, newest first") and keep every log reachable by keyboard; verify by the keyboard-focus test and a manual tab-through against the fake robot
- [x] 2.4 Check the layout at 1280 px and 390 px with Ignite's 2026 robot from the fake robot (13 DriveTrain cards, 10 rio): no card overflow, no sideways page scroll, each log level with its bus; attach the screenshots to the PR

## 3. Docs and media

- [x] 3.1 Update `docs/guide/reference/views/live-can.md`: the Layout table, the bus panels, and **EVENTS** become per-bus logs, beside each bus's cards or above them on a narrow screen, with a restart in every log and the cap per bus. Verify 1.2 and `pytest tests/test_docs.py tests/test_docs_live_can.py tests/test_docs_links.py` pass
- [x] 3.2 Update `docs/guide/how-to/live-can-health.md`: "Run a shake or drive test" (watch the log beside the bus you're working on), "Reading a shake test", and the marks paragraph; verify `pytest tests/test_docs_how_to.py` passes
- [x] 3.3 Update `tools/docs-media.py`'s Live CAN steps and ready selectors if they name the single log; verify `pytest tests/tools/test_docs_media.py` passes
- [x] 3.4 Run `env -u NODE_OPTIONS ... tools/docs-media.py capture`, check `live-can.png`, `live-can-episode.png` and `flow-live-can` show per-bus logs beside their buses (the animation within 6–20 s and 3 MB), and attach them to the PR
- [x] 3.5 Build the docs site strictly and run `docs-media.py check-site`; verify both pass

## 4. Wrap-up

- [x] 4.1 Run the full suite (`PYENV_VERSION=flashpoint poetry run pytest`, `-m browser`, `-m corpus`), `ruff check .`, `ruff format --check`, `mypy src tests tools`, and `openspec validate live-can-bus-logs --strict`; verify all pass
- [x] 4.2 [HUMAN] Pit check on the robot: a shake test with marks, checking each bus's log only shows its own events and sits beside its bus on the pit laptop. Record on #67 (and on #13 if still open at archive)
  - ✓ 2026-12-09 (Josh, at the robot): each bus log shows only its own events, a code restart shows once per bus, logs sit beside their cards. Recorded on #67
