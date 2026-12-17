# import-notices Specification

## Purpose

Shows imports in the served app as they happen: an indicator in the header, a notice when an import finishes, optional desktop notifications, and open views that pick up new data without a reload.

## Requirements

### Requirement: Import indicator
In served mode, the header of every view SHALL show an import indicator built from the served activity state (see `import-activity`). It SHALL show, in this order of precedence:

1. **busy**, while any import is in progress: "Pulling N files from <host>", "Copying N files from <volume label>", "Importing D of N files", "Deriving" or "Building Replay", for the newest import in progress, with "+K more" when other imports are in progress, and "(robot file saved)" for an import with trigger `setup`;
2. the most serious **warning** (a `problem` before a `warning`), in the fault or warn colour, as a short label ("Auto-import stopped", "owlet missing", "Disk 3.0 GB free", "Robot disk low", "Last import: problems"), with a count when there are others;
3. **idle**: "Last import HH:MM" (local time), followed by "auto-import on" while the watch is running, or "No imports yet" on a lake with no journal.

An interrupted import SHALL show as a warning ("Import interrupted"), not as busy. The indicator's tooltip SHALL hold the whole text: the full warning message, or the time of the interruption (local time, HH:MM). The indicator SHALL be a button, reachable by keyboard, that opens the import panel. The browser SHALL ask for the activity state every 2 seconds while the page is visible and every 15 seconds while it is hidden, and at once when it becomes visible again. The static export SHALL NOT show the indicator.

#### Scenario: Busy while importing
- **WHEN** `flashpoint ingest` is processing corpus `2026-gacmp-q7` beside a running `serve`, and the History view is open
- **THEN** within 5 seconds the header shows "Importing" with files done and planned, and within 5 seconds of the Replay build ending it shows "Last import" with the current time

#### Scenario: Problem beats idle
- **WHEN** no import is running and the owlet cache is empty for a hoot format the lake holds
- **THEN** the indicator shows the owlet problem in the fault colour

#### Scenario: Busy beats a warning
- **WHEN** the lake's disk has 3 GB free and an import is running
- **THEN** the indicator shows the import, and the disk warning shows once the import ends

#### Scenario: Static export
- **WHEN** a static export is opened from disk
- **THEN** no import indicator is shown and no activity request is made

#### Scenario: Short warning label
- **WHEN** the acquire watch, with a 30 s poll interval, last completed a cycle at 20:48, five minutes ago, and has no import in progress
- **THEN** the indicator reads "Auto-import stopped" in the warn colour, and its tooltip reads "Auto-import stopped: last check 20:48"

### Requirement: Import panel
Opening the indicator SHALL show a panel with: each import in progress (step, trigger, phase, source, files done of planned, and the time it started); each warning with its message and its fix (a Setup action as a link to Setup, a command shown as copyable text, or a docs link); the last 10 imports, each with its time, trigger, outcome, file counts, each failed or quarantined file with its reason, and each match whose Replay data was written as a link that opens it in Replay; and the desktop notification setting. The panel SHALL also link to the Imports view, and each finished import in its list SHALL link to that import in the Imports view's activity section (see `import-status`, "Imports view"). The panel SHALL close with Escape, a second click on the indicator, or a click outside it, and return focus to the indicator.

#### Scenario: Quarantine in the panel
- **WHEN** an ingest of `2026-gadal-q11-empty` and `2026-gacmp-q7` has finished and the panel is opened
- **THEN** the newest import shows Q11's file as quarantined with reason `empty-file`, and `Q7` as a link that opens `2026gacmp_qm7` in Replay

#### Scenario: Owlet fix
- **WHEN** the owlet problem is active and the user follows its fix in the panel
- **THEN** the Setup view opens with the owlet check and its download action in view

#### Scenario: Keyboard
- **WHEN** a user tabs to the indicator, presses Enter, then Escape
- **THEN** the panel opens, then closes, and focus is back on the indicator

#### Scenario: From the indicator
- **WHEN** the user opens the import panel and follows the newest import's link
- **THEN** the Imports view opens with that import expanded in the activity section

### Requirement: Finish notices
When an import that the page did not already know as finished ends, and it ingested, failed or quarantined at least one file, wrote Replay data for at least one match, or had a failed derive or Replay build, the page SHALL show a notice. It SHALL name the matches whose Replay data was written (up to 5, then "+N more", each a link to Replay), the files ingested, and each problem with its reason. A failed derive or Replay build SHALL name the command that redoes it (`flashpoint derive --report` or `flashpoint report`). A notice with no problem SHALL disappear after 10 seconds unless the pointer or focus is on it; a notice with a problem SHALL stay until dismissed. At most 3 notices SHALL show at once, the oldest giving way first. Imports that finished before the page loaded SHALL NOT produce notices, and no notice SHALL be shown when an import starts.

#### Scenario: Clean import
- **WHEN** the acquire watch imports corpus `2026-gacmp-q7` while Replay is open
- **THEN** one notice names Q7 and the file count, links Q7 to Replay, and is gone 10 seconds later

#### Scenario: Problem stays
- **WHEN** an import quarantines `2026-gadal-q11-empty`
- **THEN** the notice names the file and `empty-file` in the warn colour, and is still shown a minute later until dismissed

#### Scenario: Failed derive
- **WHEN** an import's derive fails on an invalid robot file
- **THEN** the notice says derive failed, Replay data was not built, and shows `flashpoint derive --report`

#### Scenario: Only skipped files
- **WHEN** `flashpoint ingest` runs on files already in the lake
- **THEN** no notice is shown

#### Scenario: Opening the page later
- **WHEN** an import finished 5 minutes before the page was opened
- **THEN** no notice is shown, and the import is in the panel's list

### Requirement: Desktop notifications
The import panel SHALL offer desktop notifications, off by default. Turning them on SHALL ask the browser's permission, and the choice SHALL be remembered by that browser. While on and the page is hidden, each finish notice SHALL also be sent as a desktop notification with the same text, and clicking it SHALL bring the page forward and open the first named match in Replay. While the page is visible, no desktop notification SHALL be sent. Where the browser can't send them (no support, the app not opened at a local address such as `http://127.0.0.1`, or permission denied), the setting SHALL be disabled with the reason, and the rest of the app SHALL work as without it. Desktop notifications SHALL be sent from one open page per browser, not once per open tab.

#### Scenario: Hidden tab
- **WHEN** notifications are on, the Flashpoint tab is in the background, and an import of corpus `2026-gacmp-q7` finishes
- **THEN** one desktop notification names Q7, and clicking it shows the Flashpoint tab with Q7 open in Replay

#### Scenario: Shared on the pit network
- **WHEN** the app is opened from another laptop through `serve --host`
- **THEN** the setting is disabled and says notifications need the app opened on the laptop running `serve`

#### Scenario: Two tabs
- **WHEN** notifications are on, two Flashpoint tabs are open in one browser, both hidden, and an import finishes
- **THEN** one desktop notification is sent

### Requirement: Views refresh in place
In served mode, when an import's Replay build writes data for any match, the Replay view SHALL re-read its match list without a page reload: new matches SHALL appear marked NEW until opened or until the page is reloaded, and the list's filters, sort and scroll position SHALL be kept. When the open match's data is rewritten, Replay SHALL reload it in place, keeping the time cursor, zoom, selected tracks and side rails, and SHALL say "Q14 was rebuilt with new data" until dismissed. When an import's derive ends, the History and Anomalies views SHALL re-read their data with their filters and scroll position kept, every nav badge SHALL refresh, and the Setup view SHALL re-run its checks. A saved robot-file draft SHALL no longer tell the user to reload Replay; it SHALL point at the import indicator instead.

#### Scenario: New match while Replay is open
- **WHEN** Replay is open on Q7 with the cursor at 42 s, and an import adds match Q12
- **THEN** within 5 seconds of the Replay build ending, Q12 is in the match list marked NEW, Q7 stays open, and the cursor is still at 42 s

#### Scenario: Open match rebuilt
- **WHEN** Replay is open on a match that showed "No aligned samples", zoomed in, and its wpilog is then imported
- **THEN** the match reloads with its aligned data, the zoom and cursor are kept, and the rebuilt notice is shown

#### Scenario: Anomalies after a derive
- **WHEN** the Anomalies view is open with a filter, and an import's derive finds a new anomaly that matches it
- **THEN** the new anomaly is listed without a reload, the filter is unchanged, and the nav badge count includes it

#### Scenario: Robot-file save
- **WHEN** a robot file is saved from a draft in Setup
- **THEN** the message points at the import indicator, which shows "Deriving (robot file saved)", and Replay lists the rebuilt matches without a reload
