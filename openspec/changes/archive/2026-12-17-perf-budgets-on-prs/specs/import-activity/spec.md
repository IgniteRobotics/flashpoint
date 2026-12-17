## MODIFIED Requirements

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
