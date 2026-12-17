## Why

After an event, a student should see in one screen which matches are missing logs, which imported with problems, and which have suspect clock alignment. Today that takes `doctor`, the ingest output and SQL. Most of the answers are already in the lake's meta snapshots, and `live-import-updates` (#23) adds the activity journal for what happened when. (Issue #19.)

Follow-up to roadmap phases **P3** and **P4** (docs/rewrite/06-roadmap.md §"Import status view"). It builds on `live-import-updates` and archives after it.

## What Changes

- **An Imports view** (served mode only) in the shell's navigation, with the shared season, robot and event filters.
- **Activity:** every import in the journal, newest first, expandable to its steps and files (including files the automatic import gave up pulling, as #23's panel lists them), with a "problems only" toggle (anything not `ok`, including stopped and interrupted imports).
- **An audit table per event:** one row per match, with a status light per check, and rows for missing matches:
  - **Logs:** the wpilog, a hoot for each bus the robot file uses, and qualification matches the team played with no logs at all;
  - **Import:** failed and quarantined files and given-up pulls (listed under their match when the file name names one; a pull still waiting for its retry is not a problem, as in #23), and short hoot coverage and lost tails, which are info, not problems;
  - **Timing:** hoot alignment confidence, and wpilogs anchored by a fallback instead of `systemTime`;
  - **Identity and framing:** unmapped devices, no CAN inventory, missing declared signals, and matches framed without robot-mode data.
  Each problem says what it means and what to do, with the CLI command where one helps. Rows link to Replay and AdvantageScope.
- **Missing matches from an optional schedule.** Gaps in Q numbers prove nothing (a team plays about 12 of 80), so with a The Blue Alliance read key in `acquire.toml`, derive fetches the team's qualification schedule when online and caches it in the lake. The cache is lake data, backed up and restored with it. Offline with no cache, or with no key, the check is skipped and the audit says so. The key is never shown.
- **Groups below the table:** files that never became part of a match (quarantined, failed or given-up pulls with no match in their name; pulls still waiting for a retry are not listed), and sessions with no match key.
- **Import details in Replay:** an import light in the match header opens the match's files, how and when each arrived (robot pull, USB stick, manual), and its checks.

## Non-goals

- Fixing anything from the app: imports and retries stay on the CLI.
- Fetching from the app, or any network call that blocks an import: the schedule is fetched by derive, opportunistically.
- Recording owlet export size differences (#4 tail loss). That needs an ingest change; file it separately.
- Missing playoff and practice matches: playoff numbering doesn't map to TBA keys (03-pitfalls-and-performance.md §6), and practice isn't in TBA.
- A nav badge: the import indicator from #23 already carries the alert.

## Capabilities

### New Capabilities

- `import-status`: the Imports view (activity list, audit table, the check rules and levels, the groups for unmatched files and sessions) and the import details in Replay.

### Modified Capabilities

- `acquisition-service`: "Configuration" accepts an optional `tba_key`.
- `import-notices`: "Import panel" links to the Imports view and to each import in it; "Import indicator" shows short warning labels, with the full message in its tooltip (added 2026-12-16 to make header room).
- `team-branding`: "Team display name": the header reads FLASHPOINT with "// robot telemetry" under it, and the team name stays visible at laptop width (added 2026-12-16).

## Impact

- `src/flashpoint/views/`: audit queries over the meta snapshots (`files`, `aliases`, `pulls`, `logs`, `hoot_logs`, `sessions`, `session_hoots`, `match_phases`, `unmapped_devices`, `missing_signals`) and the robot files; `web/api.py`: `/api/imports` endpoints; the activity reader from #23.
- `web/static/views/imports.js` (new), `index.html`, `shell.css`; `views/replay.js` (import details).
- `semantics/derive.py` or a new `meta/schedule.py`: the schedule fetch and cache; `acquire/config.py`: `tba_key`; `acquire/backup.py`: schedules in the snapshot.
- Docs: `docs/guide/reference/views/imports.md`, a how-to "Check an event's logs", the Replay and `acquire.toml` references, `privacy.md` (a new network call), media.
- No lake schema or ledger change. Pitfalls: none fixed by number; it makes the "Corrupt tails" domain pitfall (03-pitfalls-and-performance.md §6) visible per match.
