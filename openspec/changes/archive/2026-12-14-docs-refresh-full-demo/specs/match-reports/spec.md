## MODIFIED Requirements

### Requirement: Served and static modes
The app SHALL run in two modes:
- **served:** one command serves every view from a local lake over HTTP, bound to the local machine by default, with an option to share it on the pit network;
- **static:** an export command writes the Replay, History and Anomalies views and their data to a folder that opens by double-clicking its index page, with no server and no network.

Views that need a live server or robot (Setup and Live CAN) SHALL be absent from the navigation in static mode.

A static export SHALL NOT contain the lake's folder path or any other absolute path from the machine that made it, in its data files or on any page it shows. Served mode SHALL keep showing the lake's folder path. Exporting again into the same folder SHALL leave no lake path from an earlier export behind.

#### Scenario: Served
- **WHEN** the serve command is started on a corpus lake
- **THEN** Replay and History are reachable at the printed local address, and the command stops cleanly on interrupt

#### Scenario: Opened as a file
- **WHEN** a static export is opened directly from disk with networking disabled
- **THEN** the match list loads, a match's tracks render, History and Anomalies are in the navigation, and Setup and Live CAN are not

#### Scenario: Export holds no lake path
- **WHEN** a static export of a synthetic lake with two matches is written, with and without raw files
- **THEN** no file in the export contains the lake's folder path (History and Anomalies data included), the export's match index has no lake field, and the match list still loads from disk

#### Scenario: Served mode keeps the lake path
- **WHEN** the same lake is served after the export
- **THEN** the header shows the lake's folder path, and the lake's own match index still records it

#### Scenario: Served files stay inside the app
- **WHEN** the server receives a request for a path outside the app, data, or raw-download locations (such as `/../ledger.sqlite`)
- **THEN** it answers not-found, and no file outside those locations is returned

## ADDED Requirements

### Requirement: Static History and Anomalies
A static export SHALL include History and Anomalies for the matches it exports, as a snapshot of the lake when the export ran. Both views SHALL show what served mode shows for the same lake and the same filters: History's trend lines, device table, tiles and competition boundaries, and the Anomalies queue, counts, sensitivity levels, grouping and detail with its evidence. Every History and shared filter SHALL work offline.

These served-mode features SHALL be absent from a static export:
- triage actions (the view is read-only, as "Guarded triage writes" requires);
- "Open in AdvantageScope";
- windowed detail.

Both view headers SHALL say they are a snapshot and give the date the export ran.

The History and Anomalies data in a static export of one season SHALL be at most 5 MB uncompressed. The season used to check this is the synthetic one: 60 matches × 3 phases × 23 slots, with 50 anomalies.

A quarantined or incomplete file SHALL be left out of static History and Anomalies exactly as served mode leaves it out. A lake on which detection has never run SHALL export, and its static Anomalies SHALL say that detection hasn't run.

#### Scenario: Same answer as served
- **WHEN** a lake built from corpus `2026-gacmp-q7` and `2026-gacmp-e10` is exported static and also served, and the same set of filter combinations is applied in each (every metric; each value of each filter alone; and a season with an event)
- **THEN** History's trend points, device rows and tiles, and the Anomalies queue and counts at each sensitivity, are equal in the two modes

#### Scenario: Static History offline
- **WHEN** a static export is opened from disk with networking disabled, and the user picks a unit in History and filters to one event
- **THEN** the unit's line and right rail show, the table narrows to that event, and no request leaves the page

#### Scenario: Static Anomalies is read-only
- **WHEN** a static export is opened from disk, and an anomaly is selected
- **THEN** its detail and evidence show, no triage action is offered, and the header gives the snapshot date

#### Scenario: Static drill-through
- **WHEN** the user follows an anomaly's evidence link to History, and then a History point to Replay, in a static export
- **THEN** each view opens at the linked unit and match, from disk

#### Scenario: Season under budget
- **WHEN** the synthetic season is exported static
- **THEN** its History and Anomalies data total at most 5 MB uncompressed

#### Scenario: Detection never ran
- **WHEN** a lake with gold data, on which detection has never run, is exported static
- **THEN** the export succeeds, History works, and Anomalies says detection hasn't run

#### Scenario: Quarantined file left out
- **WHEN** a lake holding the corpus's empty hoot (quarantined) and Q7 is exported static
- **THEN** History and Anomalies show the same units and matches as served mode on that lake, and the quarantined file is in neither
