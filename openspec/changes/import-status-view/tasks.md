## 1. Before starting

- [x] 1.1 Confirm `live-import-updates` (#23) is merged into `development` (or at least its implementation is on this branch's base), then rebase `feature/19-import-status-view` onto `development`; verify `git log` shows #23's activity journal below this branch and `openspec validate import-status-view --strict` passes
- [x] 1.2 Review the level table in "Audit checks" against the team lake (`/Volumes/DataVault/flashpoint-lake`): run the audit queries from a scratch script and count rows per level per event. If more than a third of GACMP's matches have a `warning`, bring the counts to Josh and adjust the levels before group 3; verify the decision is recorded in design.md D-b
- [x] 1.3 File a follow-up issue "Record owlet export size differences (#4 tail loss)" for the Import checks, labelled `enhancement`, linked from #19; verify the issue exists and is linked

## 2. Schedule from The Blue Alliance

- [x] 2.1 Test first: `acquire.toml` accepts `tba_key` (scenario "The Blue Alliance key"), `FLASHPOINT_TBA_KEY` wins over the file, and Setup's config view and `doctor` show "set" / "not set", never the value ("Key never shown"); verify they fail
- [x] 2.2 Add `tba_key` to `acquire/config.py` and mask it in `setup/config_api.py` and `doctor`; verify 2.1 passes and `pytest tests/acquire/test_config.py tests/setup` passes
- [x] 2.3 Test first, against a local HTTP test server standing in for The Blue Alliance: "Fetched when online", "Offline at the venue" (connection refused and a server that never answers, capped at 5 s), "No key" (no request made), "Finished event is not fetched again", refetch after an hour for an unfinished event, and a malformed answer (one line printed, earlier cache kept); verify they fail
- [x] 2.4 Add `src/flashpoint/meta/schedule.py` (design D-d2) and call it after a successful derive; verify 2.3 passes and `pytest tests/semantics tests/test_ingest_derive_failure.py` passes, with no test touching the real network

- [x] 2.5 Test first: "Restored offline" (back up a lake with a cached `2026gacmp` schedule to a local-directory remote, restore it with no network, rebuild, compare missing match rows); then copy `meta/schedule-*.json` into the metadata snapshot in `acquire/backup.py`; verify the test and `pytest tests/acquire/test_backup.py` pass

## 3. Audit queries

- [x] 3.1 Test first: `tests/views/test_audit.py` on synthetic lakes for every scenario in "Audit checks" (hoots without a wpilog, missing CANivore hoot, low alignment, unmapped devices, practice match with a wpilog only, "Two sessions for one match", the per-robot unmapped device warning in the event header), each check's pass case, and the file-name matching of design D-c (an `FRC_…_GADAL_Q11` name, an `EVENT_Q11_…` hoot name, an unknown event code, `bench-test.hoot`), and given-up pulls ("Given-up pull counts towards its match", "Copied by hand", a `pending` pull never counting); verify they fail
- [x] 3.2 Add `src/flashpoint/views/audit.py` with the per-check queries and the level table (design D-a, D-b, D-e); verify 3.1 passes
- [x] 3.3 Test first, then implement: missing match rows from a cached schedule ("Scheduled match with no logs", "No schedule" with each reason, unplayed scheduled matches not flagged), and "Restored offline" at the audit level (the same missing match rows after backup, restore and rebuild; 2.5 covers the cache's round trip); verify the tests pass
- [x] 3.4 Test first, then implement: the two groups ("File with no match in its name", a given-up pull with no match in its name, "Renamed TBD log", "Session without a match key"); verify the tests pass
- [x] 3.5 Test first (corpus marker): "Clean Q7", "Empty hoot counts towards its match", "Lost tail is info" on corpus lakes; verify they pass after 3.2–3.4
- [x] 3.6 Test first (perf marker), then tune: "Large lake" on a generated 300-match lake (under 2 s for all events, under 500 ms for one); verify it passes

## 4. API

- [x] 4.1 Test first: `/api/imports/activity` (paging; `problems` keeping `problems`, `failed`, `stopped` and interrupted imports; given-up pulls listed as files, `retry` pulls not), `/api/imports/audit` (shared filters, rows, lights, header counts, groups), and `/api/imports/match/<key>` (files with arrival per design D-f: robot pull, USB stick with label, manual, "arrival not recorded"); verify they fail
- [x] 4.2 Add the routes to `web/api.py` (design D-g); verify 4.1 passes and `pytest tests/web -m "not browser"` passes

## 5. Imports view

- [x] 5.1 Test first (browser marker): in `tests/web/test_browser_imports_view.py`, "In the navigation", "Event filter", "From the indicator" (in the `import-notices` delta), "Quarantine in the list", "Failed pull in the list", "Retried pull not listed", "Problems only", "Old lake", "Keyboard and screen reader", and refresh in place after a derive; verify they fail
- [x] 5.2 Add `web/static/views/imports.js`, its `<script data-needs-api>` tag in `index.html`, and styles in `shell.css` (design D-h); verify 5.1 passes, every existing browser test passes, and `pre-commit run --all-files` is clean
- [x] 5.3 Add the import panel's links to the Imports view and to each import (`import-notices` delta, "Import panel"), and open `#imports?import=<id>` with that import expanded; verify "From the indicator" passes and every existing import panel browser test passes
- [x] 5.4 Check the view at 1280 px and phone width with GACMP's audit expanded: no page scroll, lights readable; verify with screenshots attached to the PR

## 6. Import details in Replay

- [x] 6.1 Test first (browser marker): "Q7 from a USB stick", "Imported before the journal", the light's level matching the audit row, and the static export showing files without arrival or checks; verify they fail
- [x] 6.2 Add the import light and panel to `views/replay.js`; verify 6.1 passes and every existing Replay browser test passes

## 7. Docs

- [x] 7.1 Add `docs/guide/reference/views/imports.md` (the sections, every check with its level, meaning and fix, missing matches and the schedule, the two groups) and update `reference/views/replay.md` (the import light); verify `pytest tests/test_docs.py tests/test_docs_links.py` passes
- [x] 7.2 Add a how-to `docs/guide/how-to/check-an-event.md` (after an event: open Imports, read the lights, fix what can be fixed, find missing logs on the USB stick) and add `tba_key` to `reference/config/acquire.md` (how to get a read key on thebluealliance.com/account); verify `pytest tests/test_docs_how_to.py tests/test_docs_config_reference.py` passes
- [x] 7.3 Add the The Blue Alliance request to `docs/guide/privacy.md` (when it happens, what is sent, where to, and that nothing is sent without a key); verify `pytest tests/test_docs.py` passes and the page's table lists it
- [x] 7.4 Add screenshots `imports` (the name every view's shot must have: `test_every_view_has_a_reference_page`) and `replay-import-details` to `docs/media-manifest.toml` and steps to `tools/docs-media.py`; capture them; verify the docs-media check passes
- [x] 7.5 Update `docs/rewrite/06-roadmap.md` §"Import status view": missing matches from the TBA schedule fetched by derive (design D-d, D-d2), the data problems moved here from "Live import updates", and the owlet size follow-up from 1.3; also mark the TBA edge in `05-target-architecture.md`'s diagram as "after derive"; verify both sections match this change

## 8. Verify and hand over

- [x] 8.1 Run the full suite (`PYENV_VERSION=flashpoint poetry run pytest`, `-m browser` with `env -u NODE_OPTIONS`, `-m corpus`, `-m perf`), `ruff check .`, `mypy`, and `openspec validate import-status-view --strict`; verify all pass
- [x] 8.2 [HUMAN] With a real The Blue Alliance read key, derive the team lake while online and check the GACMP and GADAL schedules: every qualification match 6829 played that has logs shows a row, and any missing match row is one the team really has no logs for. Record the result on #13
- [ ] 8.3 [HUMAN] Pit check, not before 2026-12-12 (the robot is out the week of 2026-12-05): pull a match from the robot, then open Imports and the match's import details in Replay. Verify the match's row is `ok` or explains itself, and its files show "robot pull" with the robot's address. Record the result on #13 "At the robot"

## 9. Header room (added 2026-12-16, after #169's CI)

- [x] 9.1 Title bar: "// robot telemetry" under FLASHPOINT at every width, no taller than the tabs; remove the CRT toggle; the Setup theme preview matches (`team-branding` delta); verify `test_browser_theme.py`, the browser suite, and the header at 1280 px keeps the team name visible and 69 px tall
- [x] 9.2 Import indicator: a short `label` per warning from the server, no time on "Import interrupted" (idle keeps "Last import HH:MM"), the full text in its tooltip (`import-notices` delta); verify `test_browser_imports.py` and the activity tests pass unchanged
- [x] 9.3 Docs: Replay's header (no CRT), team name and colours, the CLI reference's header wording, the import indicator page and troubleshooting's "Import interrupted"; verify the docs tests pass
