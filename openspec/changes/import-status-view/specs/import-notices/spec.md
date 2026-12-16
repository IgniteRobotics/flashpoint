## MODIFIED Requirements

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
