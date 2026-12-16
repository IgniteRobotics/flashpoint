## Purpose

Lets a student check, in one screen, whether every match of an event has its logs, imported clean, and lines up in time, and see what each import did, without the terminal or SQL.

## ADDED Requirements

### Requirement: Imports view
In served mode, the navigation SHALL list an Imports view. It SHALL NOT be listed in the static export. It SHALL show the shared season, robot and event filters (see `view-filters`), an **activity** section, and an **audit** section for the events the filters allow, newest event first. With the event filter on "all", the newest event SHALL be expanded and the others collapsed. A link to one import (from the import panel, see `import-notices`, "Import panel") SHALL open the view with that import expanded in the activity section. The view SHALL refresh in place when an import's derive ends, like the other views (see `import-notices`, "Views refresh in place").

#### Scenario: In the navigation
- **WHEN** the app is served and the user opens the navigation
- **THEN** Imports is listed, and in a static export it is not

#### Scenario: Event filter
- **WHEN** the lake holds corpus `2025-gadal-q30` and `2026-gacmp-q7`, and the user chooses event `2026gacmp`
- **THEN** the audit shows only the `2026gacmp` event, and History opened afterwards reads event `2026gacmp`

### Requirement: Activity list
The activity section SHALL list every import in the activity journal, newest first, 50 at a time with a control to show more. Each import SHALL show its start time, trigger, source (host or volume label, when pulled or copied), outcome, duration, and the counts of files ingested, failed and quarantined, and SHALL expand to its steps (each with its outcome and duration) and its files: each processed file with its result and reason, and its match when known, and each file the automatic import gave up pulling (pull result `failed`) with its source path and pull reason, as the import panel lists them (see `import-activity`, "Served activity state"). A pull that will be tried again on the next cycle (result `retry`) SHALL NOT be listed. A "problems only" toggle SHALL show only imports whose outcome is not `ok`: `problems`, `failed`, `stopped`, and imports reported as interrupted (see `import-activity`, "Interrupted runs"). The toggle SHALL apply to this view only. A lake with no journal SHALL show "No imports recorded yet" and the audit SHALL still be shown.

#### Scenario: Quarantine in the list
- **WHEN** an ingest of `2026-gadal-q11-empty` and `2026-gacmp-q7` is the newest import, and the user expands it
- **THEN** it shows outcome `problems`, the Q11 file as quarantined with reason `empty-file`, and the ingest, derive and Replay build steps

#### Scenario: Failed pull in the list
- **WHEN** a watch cycle verifies and ingests one file and gives up on another after its third failed copy, with reason `size-mismatch`, and the user expands that import
- **THEN** it shows outcome `problems`, the ingested file, and the given-up file as a failed pull with reason `size-mismatch`

#### Scenario: Retried pull not listed
- **WHEN** a watch cycle's `FRC_TBD_` log vanishes during the copy (result `retry`) and the cycle's other files are ingested
- **THEN** the import's outcome is `ok`, and the vanished file is not listed in it

#### Scenario: Problems only
- **WHEN** the journal holds 3 clean imports, 1 with a quarantined file, 1 stopped by SIGTERM and 1 interrupted, and the toggle is on
- **THEN** only the import with the quarantined file, the stopped import and the interrupted import are listed

#### Scenario: Old lake
- **WHEN** the lake was filled by a version without the activity journal
- **THEN** the activity section says "No imports recorded yet" and the audit lists the lake's matches

### Requirement: Audit table
For each event, the audit SHALL show one row per match with a match key, in match order (practice, then qualification, then playoff). When several sessions share a match key, the row SHALL cover all of them: its checks SHALL run on the session with the wpilog (with none, on every session), and each other session SHALL add a Logs `warning` saying that a second set of logs for this match isn't aligned to its wpilog, naming its files. Each row SHALL show the match label, the robot, and one status light per check group (**Logs**, **Import**, **Timing**, **Identity**), each light being the worst level of its group's checks: `ok`, `info`, `warning` or `problem`. A row SHALL expand to every check that is not `ok`, each with its level, what it means, and what to do. A row SHALL link to the match in Replay and, where the launch is available (see `match-reports`, "Open in AdvantageScope"), open its logs in AdvantageScope.

When the event has a cached qualification schedule (see "Qualification schedule from The Blue Alliance"), the audit SHALL add a **missing match** row, with a `warning` Logs light, for each qualification match the team played in it that has no session in the lake. A missing match row SHALL say that the team played that match by the schedule, that no log of it is in the lake, and point at the robot's USB stick and the robot pull. Without a cached schedule the audit SHALL add no missing match rows, and the event's header SHALL say "Missing matches not checked: no schedule" with the reason (no team number, no key, or not fetched yet). Practice and playoff matches SHALL NOT produce missing match rows.

The table header SHALL count the event's matches by their worst level. When any match of the event has hoot devices that its robot file doesn't map, the header SHALL show one `warning` per robot, naming the robot and the number of distinct unmapped devices, with a link to the robot file in Setup. A light SHALL carry its level as text for screen readers and on hover, not only as a colour.

#### Scenario: Clean Q7
- **WHEN** the lake holds corpus `2026-gacmp-q7` with the `2026-comp` robot file
- **THEN** the `2026gacmp` audit has a Q7 row whose Logs, Import and Timing lights are `ok` and whose Identity light is `info` (no CAN inventory, declared signals not logged), linking to `2026gacmp_qm7` in Replay

#### Scenario: Scheduled match with no logs
- **WHEN** a synthetic lake holds team 6829's qualification matches 4 and 19 of event `2026gacmp`, and its cached schedule lists 6829 in played matches 4, 11 and 19
- **THEN** the audit shows rows Q4, a missing match row Q11, and Q19, and no row for any other qualification number

#### Scenario: No schedule
- **WHEN** the same lake has no cached schedule
- **THEN** the audit shows rows Q4 and Q19 only, and the event header says missing matches were not checked and why

#### Scenario: Two sessions for one match
- **WHEN** the lake holds a session for `2026gacmp_e10` with its wpilog and aligned hoots, and a second session of hoots only with the same match key
- **THEN** the audit shows one E10 row, whose Logs light is `warning` for the second set of hoots, not `problem` for a missing wpilog

#### Scenario: Keyboard and screen reader
- **WHEN** a user tabs through the audit table
- **THEN** each row's expand control, Replay link and AdvantageScope launch are reachable, and each light's accessible name includes its group and level

### Requirement: Audit checks
The audit SHALL apply these checks to each match. The level in brackets is the check's level when it fails; a check that passes is `ok`.

**Logs**
- the match has a wpilog [`problem`: "No wpilog: hoots can't be aligned, so Replay shows only the raw logs"];
- the match has a hoot for each hoot bus (`rio`, or a CANivore) that a slot in its robot file is on [`warning`, naming the bus];
- a match with no robot file has at least one hoot [`warning`].

**Import**
- no file of the match failed to ingest (ledger stage `failed`, which the next ingest tries again) [`warning`, with the reason and "retried on the next import"];
- no pull of the match was given up (pull ledger status `failed`: three copies failed, and acquire won't try it again) [`warning`, with the source, the path, the reason, and "the log may still be on the robot or the stick: copy it by hand and `flashpoint ingest` it"]; a given-up pull SHALL stop counting once a file with the same file name is in the lake;
- no file of the match is quarantined [`problem`, with the reason, its meaning, and `flashpoint rebuild --quarantined` when the reason is not a file error];
- each hoot covers the session (no `short-coverage`: ingest's check for a hoot cut off early, which owlet converts without error) [`info`: the hoot's tail was lost, it ends well before the other logs of this match, and everything before it is imported];
- each hoot was read to its end (no `incomplete-read`), and each wpilog has no truncated bytes or orphan records [`info`: "The log's tail was lost, usually at power-off; everything before it is imported"].

**Timing**
- each hoot's alignment confidence is `high` [`warning` for `low` or `very-low`, with the method];
- the wpilog's time is anchored by `systemTime` [`warning` when it is anchored by its file name or not at all].

**Identity**
- every device on the match's hoots maps to a slot in its robot file [`info`, naming the devices, with a link to the robot file in Setup; the event header carries the `warning` once per robot, see "Audit table"];
- the wpilog has a CAN inventory [`info`: "Devices are identified by CAN id (legacy epochs), not serial number"];
- every signal the robot file declares was logged [`info`, with the count of missing signals];
- the match is framed from hoot robot-mode data [`info` when framed from Driver Station data, `warning` when it has no framing: "No auto and teleop bands"].

A quarantined file, a file that failed to ingest, or a given-up pull SHALL count towards a match when its original file name (for a pull, the file name of its robot or volume path) names that match's event and match (the `FRC_…_EVENT_Q7` and `EVENT_Q7_…` patterns). A pull still waiting for another try (pull ledger status `pending`) SHALL NOT count towards any match. Checks SHALL read the lake's meta snapshots and robot files only, never the raw logs.

#### Scenario: Hoots without a wpilog
- **WHEN** the lake holds only the hoots of corpus `2026-gacmp-q7`
- **THEN** the Q7 row's Logs light is `problem` and its detail says there is no wpilog

#### Scenario: Missing CANivore hoot
- **WHEN** the lake holds the Q7 wpilog and rio hoot but not its CANivore hoot, with the `2026-comp` robot file
- **THEN** the Logs light is `warning`, naming the CANivore bus

#### Scenario: Empty hoot counts towards its match
- **WHEN** the lake holds corpus `2026-gadal-q11-empty` and a wpilog for GADAL Q11
- **THEN** the Q11 row's Import light is `problem`, naming the empty file and `empty-file`

#### Scenario: Given-up pull counts towards its match
- **WHEN** the pull ledger holds a given-up pull of a `FRC_…_GACMP_Q7.wpilog` with reason `size-mismatch`, and the lake holds Q7's hoots but no wpilog
- **THEN** the Q7 row's Logs light is `problem` (no wpilog), and its Import light is `warning`, naming the given-up pull, its source and `size-mismatch`

#### Scenario: Copied by hand
- **WHEN** that wpilog is then imported from a USB stick
- **THEN** the given-up pull no longer counts, and the Q7 row's Logs and Import lights are `ok`

#### Scenario: Lost tail is info
- **WHEN** the lake holds corpus `2026-gacmp-e10-truncated` in place of the E10 rio hoot
- **THEN** the E10 row's Import light is `info`, not `warning`, and the detail says the tail was lost

#### Scenario: Low alignment
- **WHEN** a synthetic match's hoot aligned with confidence `low` by method `enable-edges`
- **THEN** its Timing light is `warning`, naming the confidence and the method

#### Scenario: Unmapped devices
- **WHEN** a match's hoots carry a device that no slot in its robot file maps
- **THEN** its Identity light is `info`, naming the device's bus, model and CAN id, with a link to the robot file in Setup, and the event header shows one `warning` for that robot naming 1 unmapped device

#### Scenario: Practice match with a wpilog only
- **WHEN** the lake holds corpus `2026-gacmp-p2` with the `2026-comp` robot file
- **THEN** the P2 row's Logs light is `warning` for each bus with slots, and no missing match row is added for practice matches

### Requirement: Qualification schedule from The Blue Alliance
When the configuration has a team number and a The Blue Alliance read key (`tba_key` in `acquire.toml`, or the `FLASHPOINT_TBA_KEY` environment variable, which wins), each derive SHALL fetch, for each event in the lake whose season is the current one, the team's matches at that event from The Blue Alliance, and cache the qualification matches the team was scheduled in, with whether each has been played, in the lake's `meta/` folder. A schedule SHALL be fetched again only when it is older than one hour and the event has a scheduled match that has not been played, so a finished event is fetched at most once more. The request SHALL send only the team number, the event key, the read key, and a `User-Agent` naming Flashpoint and its version (`flashpoint/<version>`; The Blue Alliance's Cloudflare front end refuses Python's default agent with HTTP 403). It SHALL time out after 5 seconds, try each event at most once per derive, and never fail the derive or change its exit code: a failure SHALL print one line naming the event and the reason, and keep any earlier cached schedule. With no key or no team number, nothing SHALL be fetched and nothing printed. A scheduled match counts as played once The Blue Alliance reports its actual time.

The cached schedules are lake data: the lake backup SHALL include them in the metadata snapshot, and a restore SHALL bring them back, so a lake restored with no network still checks for missing matches.

The read key SHALL never be shown in the app, in `doctor` output or in logs; where the configuration is shown, it SHALL read "set" or "not set".

#### Scenario: Fetched when online
- **WHEN** the configuration has team 6829 and a read key, derive runs on a lake holding event `2026gacmp`, and The Blue Alliance (a local test server) answers with 12 qualification matches for 6829
- **THEN** the lake's cached schedule for `2026gacmp` lists those 12 matches, and the derive exits 0

#### Scenario: Offline at the venue
- **WHEN** the same derive runs with the network unreachable
- **THEN** derive prints one line saying the schedule for `2026gacmp` was not fetched, keeps the earlier cache if any, and exits 0

#### Scenario: No key
- **WHEN** the configuration has no read key
- **THEN** derive makes no network request and prints nothing about schedules

#### Scenario: Finished event is not fetched again
- **WHEN** the cached schedule for an event was fetched after its last scheduled match was played
- **THEN** later derives make no request for that event

#### Scenario: Restored offline
- **WHEN** a lake with a cached schedule for `2026gacmp` is backed up to a local-directory remote, restored into a new lake with the network unreachable, and rebuilt
- **THEN** the new lake's audit for `2026gacmp` shows the same missing match rows as the original

#### Scenario: Key never shown
- **WHEN** a read key is set and the user opens Setup and runs `doctor`
- **THEN** neither shows the key's value, and each says the key is set

### Requirement: Files and sessions outside the audit
Below the event tables, the audit SHALL list two groups, collapsed by default and each with a count:
- **Not in any match:** quarantined files, files that failed to ingest, and given-up pulls (pull ledger status `failed`, with source and path) whose names don't name a match, each with its reason and what to do. Pulls still waiting for another try (status `pending`, such as a `FRC_TBD_` log the robot renamed during the copy) SHALL NOT be listed;
- **Not a match:** sessions with no match key (practice at home, tests), each with its start time, robot and files, and a link to Replay when it has Replay data.

#### Scenario: File with no match in its name
- **WHEN** a quarantined file is named `bench-test.hoot`
- **THEN** it is listed under "Not in any match" with its reason, and under no event

#### Scenario: Renamed TBD log
- **WHEN** the pull ledger holds a `pending` pull of a `FRC_TBD_` wpilog with reason `vanished`, and the robot's renamed copy of that log is in the lake under its match name
- **THEN** the TBD pull is listed under no group and on no match row

#### Scenario: Session without a match key
- **WHEN** the lake holds corpus `2025-nofms`
- **THEN** its session is listed under "Not a match" with its start time

### Requirement: Import details in Replay
In served mode, the Replay match header SHALL show an import status light, the worst level of the match's audit checks. Opening it SHALL show a panel listing each of the match's files with its name, kind, bus, size, when it first reached the lake, how it arrived (`robot pull` with the host, `USB stick` with the volume label, or `manual import`, from the pull ledger and the activity journal), and its import result and warnings; then the match's checks that are not `ok`, as in the audit; and a link to the match's row in Imports. A file whose arrival is not recorded SHALL say "arrival not recorded". The static export SHALL show the files without arrival or checks.

#### Scenario: Q7 from a USB stick
- **WHEN** corpus `2026-gacmp-q7` was imported by an acquire cycle from a volume labelled `NO NAME`, and the user opens the import light on Q7 in Replay
- **THEN** the panel lists Q7's wpilog and two hoots, each arriving by `USB stick` from `NO NAME`, and links to Q7's row in Imports

#### Scenario: Imported before the journal
- **WHEN** Q7 was imported with `flashpoint ingest` by a version without the activity journal
- **THEN** each file shows "arrival not recorded" and its first time in the lake

### Requirement: Audit budget
The audit for one event SHALL answer in under 500 ms, and for a lake of 300 matches with the event filter on "all" in under 2 s, measured on the served app. It SHALL NOT read raw logs or silver data.

#### Scenario: Large lake
- **WHEN** a synthetic lake holds 300 matches across 6 events
- **THEN** the audit with all events answers in under 2 s and one event in under 500 ms
