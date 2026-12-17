# import-activity Specification

## Purpose

Records what every import step does, as it happens, in one journal in the lake, and serves the current import state to the app, so users can see imports running, finishing and failing without a terminal.

## Requirements

### Requirement: Activity journal
Each lake SHALL hold an activity journal at `meta/activity.jsonl`: UTF-8 text, one JSON object per line, appended in the order events happen. Every line SHALL carry the format version (`v`, 1), the UTC time (`at`, ISO 8601 with milliseconds), the step (`step`: `ingest`, `rebuild`, `derive`, `report` or `acquire`), the run id (`run`, unique per run of a step), the parent run id (`parent`, or null), what started the run (`trigger`: `manual`, `acquire` or `setup`), and the event kind (`kind`). The steps SHALL write these kinds:

- every step: `run-start` when it starts, and `run-end` when it ends, with `outcome` (`ok`, `problems`, `failed` or `stopped`); and `alive` while it runs (see "Interrupted runs");
- `ingest` and `rebuild`: after hashing, `run-start` carries the number of files to process and the number skipped; one `file` event per processed file with its original name, content hash, kind, result (`success`, `failed` or `quarantined`), reason, warnings, and the match key when one is known; `run-end` carries the counts of the summary line;
- `derive`: `run-end` carries the number of sessions rebuilt, or the error;
- `report`: `run-end` carries the match keys whose Replay data was written, or the error;
- `acquire`: `run-start` when a cycle finds work (files to pull or copy, inbox files, or an owed derive or Replay build), never for a cycle with nothing to do; `pull-start` per source with its kind (`robot` or `volume`), its host or volume label, and the files planned; `pull-file` per transferred file with its result (`verified`, `retry` or `failed`) and reason; `pull-end` per source with its counts; `eject-ok` when a volume is safe to eject; and `run-end` after the cycle's Replay build step.

Files skipped because they are already in the lake SHALL be counted, not listed one per line.

An `acquire` run SHALL end with outcome `problems` when a file failed to pull (`failed`: no automatic retry), a file was quarantined, a step failed, or the cycle recorded an error. A pull with result `retry` is tried again on the next cycle and SHALL NOT by itself make the outcome `problems`.

#### Scenario: Manual ingest of Q7
- **WHEN** `flashpoint ingest` runs on corpus `2026-gacmp-q7` in a new lake
- **THEN** the journal holds an `ingest` run with one `run-start`, one `file` event with result `success` per Q7 file, and a `run-end` with outcome `ok`; a `derive` run and a `report` run whose `run-end` lists match key `2026gacmp_qm7`; and every line parses as JSON with the fields above

#### Scenario: Quarantined file
- **WHEN** `flashpoint ingest` runs on a folder holding corpus `2026-gadal-q11-empty` and `2026-gacmp-q7`
- **THEN** the Q11 file's `file` event has result `quarantined` and reason `empty-file`, and the ingest run ends with outcome `problems`

#### Scenario: Pull retried next cycle
- **WHEN** a watch cycle pulls two files from the robot, one is copied and verified, and the other vanishes during the copy (a `FRC_TBD_` log renamed by the robot)
- **THEN** the vanished file's `pull-file` event has result `retry` and reason `vanished`, the verified file is ingested, and the cycle's `acquire` run ends with outcome `ok`

#### Scenario: Nothing new
- **WHEN** the same ingest runs a second time
- **THEN** the second `ingest` run's `run-start` carries 0 files to process and the skipped count, no `file` events follow, and no `derive` or `report` run is recorded

#### Scenario: Idle watch cycles
- **WHEN** the acquire watch runs 10 cycles that find no robot, no volume and an empty inbox
- **THEN** the journal gains no lines

### Requirement: The journal belongs to the lake
The journal and its older parts SHALL live only in the lake's `meta/` folder, never in the configuration root, the download cache or a temporary folder, so a lake copied or moved to another laptop keeps its activity history. The lake backup SHALL include the journal and its parts in the metadata snapshot, each copied whole while no writer is appending (under the journal's lock), and a restore SHALL bring them back with the rest of the metadata. A lake restored from a backup made before this change SHALL simply start a new journal.

#### Scenario: Backup and restore keep the history
- **WHEN** a lake holding an ingest of corpus `2026-gacmp-q7` in its journal is backed up to a local-directory remote and restored into a new lake
- **THEN** the new lake's `meta/activity.jsonl` holds the same lines, and the served activity state lists the Q7 import

#### Scenario: Backup during an import
- **WHEN** a backup snapshots the metadata while `flashpoint ingest` is writing to the journal
- **THEN** every line in the backed-up journal parses as JSON

#### Scenario: Lake moved by copying the folder
- **WHEN** a lake folder is copied to another path and `flashpoint serve` is pointed at the copy
- **THEN** the import panel lists the same recent imports

### Requirement: Linked steps
A step started by another step SHALL record the starting step's run id as its `parent` and inherit its `trigger`. A run with no parent is the **root** of an import, and an import is its root run with every run descended from it. The ingest that the acquire watch starts, and the derive and Replay build that follow, SHALL be descendants of the cycle's `acquire` run. The derive and Replay build that the Setup view starts after a robot-file save SHALL be a root run with trigger `setup`. A manual `flashpoint ingest`, `rebuild`, `derive` or `report` SHALL be a root run with trigger `manual`. A root run's `run-end` SHALL be written after every run it started has ended.

#### Scenario: One import from the watch
- **WHEN** an acquire cycle copies corpus `2026-gacmp-q7` from a test volume, ingests it, derives and builds Replay data
- **THEN** the journal holds one root `acquire` run with trigger `acquire`, and the `ingest`, `derive` and `report` runs each name it (directly or through their parent) as their root, and the `acquire` run's `run-end` is the last of their lines

#### Scenario: Robot-file save
- **WHEN** a robot file is saved from a draft in the Setup view
- **THEN** the journal holds a root `derive` run with trigger `setup`, and the `report` run that follows names it as its parent

### Requirement: Interrupted runs
While a run is in progress, its writer SHALL write an `alive` event whenever 15 seconds pass without another event from that run, also during a long step such as one hoot conversion. A run that has no `run-end` and has not shown life for 60 seconds SHALL be reported as interrupted. A run stopped by a stop signal SHALL end with outcome `stopped`.

#### Scenario: Killed ingest
- **WHEN** `flashpoint ingest` is killed with SIGKILL while converting a hoot
- **THEN** 60 seconds later the served activity state reports that ingest run as interrupted, not as running

#### Scenario: Long conversion is not interrupted
- **WHEN** one hoot conversion takes 90 seconds and writes no event
- **THEN** the run is reported as running for the whole conversion

#### Scenario: Watch stopped
- **WHEN** the acquire watch is stopped with SIGTERM during an ingest
- **THEN** the cycle's run and the ingest it started end with outcome `stopped`

### Requirement: Journal writes never fail an import
Lines from processes writing at the same time SHALL NOT interleave: every line SHALL be one whole JSON object. When the journal can't be written (no space, no permission, a lock held longer than 2 seconds), the step SHALL print one warning naming the journal path, and its results, output and exit code SHALL be the same as without a journal. A malformed or partial line SHALL be skipped by readers, and every other line still read. A dry run (`flashpoint acquire --dry-run`) SHALL write nothing.

#### Scenario: Concurrent writers
- **WHEN** two `flashpoint ingest` processes and an acquire cycle write to the same journal at once
- **THEN** every line parses as JSON, and each run's lines are in order

#### Scenario: Read-only journal
- **WHEN** `meta/activity.jsonl` is made read-only and `flashpoint ingest` runs on corpus `2026-gacmp-q7`
- **THEN** the ingest prints one warning naming the journal, ingests every file, and exits 0

#### Scenario: Torn line
- **WHEN** the journal ends with half a line from a killed writer, and another run then appends
- **THEN** readers skip the half line and read the new run

### Requirement: Journal size limit
When the journal passes 5 MB, the next writer SHALL rename it to `meta/activity.1.jsonl` (moving older parts up to `.2` and `.3`) and start a new one. At most 3 older parts SHALL be kept. Readers SHALL treat the parts and the current file as one journal, oldest first.

#### Scenario: Rotation
- **WHEN** a write would add to a 5 MB journal
- **THEN** the old journal is `activity.1.jsonl`, the new line is in a new `activity.jsonl`, and the served state still lists imports from both

### Requirement: Served activity state
`flashpoint serve` SHALL answer `GET /api/activity` with the lake's activity state, read from the journal, the acquire watch's status and the machine checks below. It SHALL hold:

- **current**: each import in progress, with its root step and trigger, its phase (`pulling`, `copying`, `importing`, `deriving` or `building`), the source label while pulling or copying, and progress as files done of files planned while pulling, copying or importing;
- **recent**: the last 10 finished or interrupted imports, newest first, each with a stable id, start and end times, trigger, outcome, the files ingested, failed and quarantined, each failed or quarantined file's name and reason (a file whose pull failed counts as failed, with its pull reason; a pull to be retried is not listed), whether a derive ended successfully in it, the match keys whose Replay data was written, and the error of a failed derive or Replay build;
- **warnings**: the active warnings below, each with a level (`warning` or `problem`), a message, and a fix (a Setup action, a command, or a docs page);
- **watch**: whether the acquire watch is running and the time of its last cycle, or null when no watch has run on this lake.

The browser SHALL be able to tell which imports finished since its last request from the ids and end times. A lake with no journal SHALL answer with empty lists. The answer SHALL take under 500 ms on a journal of 5 MB, measured on the Linux CI runner. The static export SHALL NOT include the endpoint or any activity data.

The warnings SHALL be:
- **owlet**: a hoot format the lake holds (or, on an empty lake, the newest the registry knows) has no downloaded, verified owlet: `problem` when the lake holds that format, else `warning`, with the Setup fix that downloads it;
- **lake disk**: the free space on the lake's disk is under 5 GB (`warning`) or under 1 GB (`problem`), with the free space in the message;
- **robot space**: the watch's last cycle saw a robot below its free-space threshold, with the host and free space;
- **watch stopped**: the watch ran a cycle in the last 24 hours, has not completed a cycle for three poll intervals or 2 minutes (whichever is longer), and has no import in progress;
- **last import**: the newest import had failed or quarantined files, or a failed derive or Replay build, until a later import of the same files succeeds.

The owlet and disk checks SHALL run at most once a minute, and SHALL NOT download anything.

#### Scenario: Import in progress
- **WHEN** `flashpoint ingest` is converting the third of corpus `2026-gacmp-q7`'s files
- **THEN** `GET /api/activity` shows one current import with phase `importing`, 2 files done, and the number of files to process as planned

#### Scenario: Finished import
- **WHEN** an ingest of corpus `2026-gacmp-q7` and its derive and Replay build finish
- **THEN** the newest recent import has outcome `ok`, the Q7 file count, and match key `2026gacmp_qm7`, and nothing is current

#### Scenario: Failed pull
- **WHEN** a watch cycle verifies and ingests one file and gives up on another after its third failed copy, with reason `size-mismatch`
- **THEN** the newest recent import has outcome `problems`, 1 file ingested and 1 failed, and lists the failed file with result `failed` and reason `size-mismatch`

#### Scenario: Owlet missing
- **WHEN** the owlet cache is empty and the lake holds hoots from corpus `2026-gacmp-q7`
- **THEN** the warnings hold an owlet `problem` whose fix is the Setup action that downloads owlet

#### Scenario: Low disk
- **WHEN** the lake's disk reports 800 MB free
- **THEN** the warnings hold a lake disk `problem` naming 800 MB

#### Scenario: Watch died
- **WHEN** the watch, with a 30 s poll interval, last completed a cycle 5 minutes ago and has no import in progress
- **THEN** the watch is not running and the warnings hold "watch stopped" with the time of its last cycle

#### Scenario: Never used the watch
- **WHEN** no acquire watch has ever run on the lake
- **THEN** watch is null and no watch warning is shown

#### Scenario: Static export
- **WHEN** `flashpoint report --static` exports a folder
- **THEN** the folder holds no activity data, and no file in it requests `/api/activity`

#### Scenario: Five-megabyte journal
- **WHEN** the lake's journal is just under 5 MB of finished single-file ingests and the browser requests `GET /api/activity` on the Linux CI runner
- **THEN** the answer holds the 10 newest imports and arrives in under 500 ms
