## MODIFIED Requirements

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
