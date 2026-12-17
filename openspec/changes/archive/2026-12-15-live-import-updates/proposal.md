## Why

Imports run in other processes (`flashpoint ingest`, the `acquire` watch, the rebuild after a robot-file save), and `flashpoint serve` can't see them. The app says "reload this page when it finishes", nothing shows an import running, and problems (quarantined files, a failed derive, owlet missing at a venue with no internet, a full disk, a dead watch) show only in `doctor`, terminal output or log lines. The pit finds out a match is missing when they look for it. (Issue #23.)

Follow-up to roadmap phases **P3** and **P4** (docs/rewrite/06-roadmap.md §"Live import updates"). The Import status view (#19, `import-status-view`) builds on the activity record added here.

## What Changes

- **An activity journal in the lake.** Each import step (ingest and rebuild, derive, the Replay build, the acquire watch's pulls and cycles) appends what it starts, what happens to each file, and how it ends to one journal in the lake's `meta/` folder. A step started by another step is linked to it, so one import reads as one story: pulled 3 files → imported 3 → derived → Replay built for Q14. It is lake data: backup and restore carry it. A journal that can't be written never fails an import.
- **The served app reads it**, with the watch status and two machine checks, and the browser polls a current state plus recent imports. Read-only.
- **An import indicator in every view's header** (served mode only): busy (pulling from the robot, copying from a USB stick, importing N of M files, building Replay), else the most serious warning, else idle with the last import's time. It opens a panel with the current import, each warning and what to do, and the last 10 imports.
- **Warnings before they bite:** owlet not downloaded (the next hoot import needs internet; Setup has the fix), low space on the lake's disk, low space on the robot, and an auto-import watch that stopped.
- **A notice when an import finishes** and changed something: which matches, how many files, and any problem, with the command to run. Clean imports fade out; problems stay until dismissed. No notice when an import starts or only skipped files.
- **Desktop notifications, opt-in:** while the tab is in the background, notices also go to the operating system, where the browser allows it (the app opened on the laptop running `serve`).
- **Open views refresh in place.** Replay lists new matches (marked NEW), and an open match that was rebuilt reloads where the user was. History, Anomalies, nav badges and Setup checks refresh after a derive.

## Non-goals

- The Imports view, the per-event audit table, data problems (missing bus hoots, unmapped devices, suspect alignment) and per-match import details: `import-status-view` (#19).
- Starting an import or a retry from the app. Retries stay on the CLI.
- Byte-level pull progress (needs the robot, out this week), a "since you last looked" summary, chat messages, and anything in the static export.
- A macOS service for the watch (#111).

## Capabilities

### New Capabilities

- `import-activity`: the activity journal (what each step records, how steps link, interrupted runs, size limit) and the served activity state.
- `import-notices`: the header indicator and its panel, warnings, finish notices, desktop notifications, and views refreshing in place.

### Modified Capabilities

- `match-reports`: "Replay data kept current by the acquire watch" lists a newly built match in an open Replay without a reload.

## Impact

- New `activity.py`; journal writes in `ingest.py`, `cli.py`, `acquire/`, `web/server.py`; the journal in the backup snapshot (`acquire/backup.py`); the activity endpoint in `web/`.
- `shell.js`, `shell.css` and the Replay, History, Anomalies and Setup views.
- Docs: a how-to, the references, `docs/rewrite/06-roadmap.md` (data problems move to #19).
- No lake schema or ledger change. Pitfalls: none fixed by number.
