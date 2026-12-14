## MODIFIED Requirements

### Requirement: Anomalies view
In served mode and in a static export, the app shell SHALL include an Anomalies view, built to the canvas board "Anomalies". It SHALL have:
- a header with the number of open anomalies, the number that are HIGH, and how far detection has scanned (the latest match judged);
- the shared filter bar, as defined by view filters;
- a queue with three tabs: OPEN (new and investigating), RESOLVED, and DISMISSED, each with its count. Items are ordered by severity, then by most recent last-flagged match;
- a GROUP control that lists the queue as one list or grouped by device;
- for each queue item: its severity glyph and label, subject, method, title, first-seen match, and triage state;
- a sensitivity control (relaxed, normal, strict), as defined by anomaly detection, that changes which anomalies are listed and counted;
- a legend explaining each method in one line;
- a detail panel for the selected anomaly: subject with slot, model, and serial; title; the facts (actual, expected, first seen, matches affected, confidence, method); the evidence chart with its expected band and flagged matches (and the peer line for SIBLING); why it was flagged; likely causes, labelled as suggestions, not a diagnosis; seen this before; and the outcome for closed anomalies.

The header counts, tab counts, and queue SHALL count only the anomalies that pass the shared filters. In a static export, the view SHALL show the anomalies and triage states as they were when the export ran, read-only, as "Static History and Anomalies" in match reports defines. The selected tab, sensitivity, grouping, and anomaly SHALL be kept in the URL like other view state.

#### Scenario: Queue from the corpus
- **WHEN** the app is served on a lake built from corpus `2026-gacmp-q7` with a test configuration that sets the brownout threshold to 8.5 V and the sag threshold to 9.0 V (above Q7's lowest battery proxy voltage), and Anomalies is opened
- **THEN** the OPEN tab lists the HIGH brownout anomaly for `power` first, and its detail panel shows its evidence and why it was flagged

#### Scenario: Queue in a static export
- **WHEN** the same lake and configuration are exported static, and the export is opened from disk with networking disabled
- **THEN** Anomalies lists the same HIGH brownout anomaly first, with the same evidence, and offers no triage action

#### Scenario: Sensitivity
- **WHEN** a lake has one strict-only LOW anomaly and one MED anomaly, and the user switches from normal to strict
- **THEN** the OPEN count goes from 1 to 2, and switching to relaxed shows only the MED anomaly

#### Scenario: Nothing open
- **WHEN** no anomalies are open at the current sensitivity
- **THEN** the queue says nothing is flagged, and says how many units are still building their baseline

#### Scenario: Nothing passes the filters
- **WHEN** anomalies are open, but none passes the shared filters
- **THEN** the queue says nothing passes these filters and offers to clear them

#### Scenario: Link keeps the selection
- **WHEN** the user copies the address of an open anomaly at strict sensitivity, and opens it in a new window
- **THEN** the same tab, sensitivity, and anomaly are selected

### Requirement: Navigation badge
In served mode and in a static export, the shell navigation SHALL show the number of open anomalies at normal sensitivity next to ANOMALIES. It SHALL be emphasised when any of them is HIGH. In served mode, the count SHALL refresh when the view changes and after a triage change. In a static export, it SHALL show the count as of the export.

#### Scenario: Badge count
- **WHEN** the lake has 2 open anomalies, one of them HIGH
- **THEN** the navigation shows 2 next to ANOMALIES in the emphasised style

#### Scenario: Badge in a static export
- **WHEN** that lake is exported static and opened from disk
- **THEN** the navigation shows 2 next to ANOMALIES in the emphasised style

### Requirement: Anomalies marked beta
In served mode and in a static export, the Anomalies view header SHALL show a BETA tag and a one-line note. The note SHALL:
- say that detection is tuned on one team's robots;
- say that findings are suggestions to check against the evidence;
- link the documentation's Anomalies page.

That page SHALL also be marked beta. It SHALL explain how to make findings more trustworthy:
- declaring a battery-proxy slot;
- declaring sibling groups;
- letting units build their baseline.

It SHALL link the robot-configuration documentation's sections on `battery_proxy` and `[[siblings]]`. The tag and note SHALL show whatever the counts, including when nothing is flagged. They SHALL NOT be dismissible in a way that hides them for other users of the lake.

#### Scenario: Beta tag on open
- **WHEN** the app is served on a lake built from corpus `2026-gacmp-q7` and Anomalies is opened
- **THEN** the header shows the BETA tag and the note, and the note's link opens the documentation's Anomalies page

#### Scenario: Beta tag in a static export
- **WHEN** a static export of that lake is opened from disk and Anomalies is opened
- **THEN** the header shows the BETA tag and the note

#### Scenario: Beta tag with nothing flagged
- **WHEN** Anomalies is opened on a lake with no open anomalies
- **THEN** the BETA tag and note still show above the "nothing is flagged" message

#### Scenario: Docs page marked beta
- **WHEN** the documentation's Anomalies page is read
- **THEN** it is marked beta, and its links to the `battery_proxy` and `[[siblings]]` sections resolve to headings that a docs test finds by anchor
