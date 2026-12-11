## MODIFIED Requirements

### Requirement: Active files are not pulled by default
A file SHALL be pulled only once it is stable. Stable means its size and modification time are unchanged across two observations at least a settle interval apart (default 5 s, within the same cycle). A robot file SHALL be treated as active when a process on the robot holds it open. The system SHALL learn which files are open by asking the robot once per connection and cycle. It SHALL NOT judge activity from file timestamps or folder names when the answer is usable, because the robot clock can reset between boots.

The system SHALL fall back to the timestamp rule in these cases: the newest `.wpilog` in each directory, and every `.hoot` in each root's newest hoot session directory, are active. The fallback applies:
- to every file, when the robot can't list its open files, or the listing is empty, and
- to the hoots under one root, when that root has hoots but the listing shows none of them open (robot code stopped, or a hoot writer that can't be seen).

When the listing is usable and shows no wpilog open under a root, that root's wpilogs SHALL be treated as closed: robot code writes them as the same user acquisition logs in as, so an open one would be listed.

The first time in a connection that the fallback is used, and why, SHALL be logged once. An explicit include-active option SHALL pull active files immediately, and every file pulled that way SHALL be marked `incomplete-read` in the ledger.

#### Scenario: Log still being written
- **WHEN** a wpilog that is not open grows between the two observations of a cycle
- **THEN** it is not pulled in that cycle, and it is pulled in the first cycle where both observations agree

#### Scenario: Current hoot session
- **WHEN** the newest hoot session directory holds a rio hoot and a CANivore hoot that robot code holds open
- **THEN** neither hoot is pulled while they stay open

#### Scenario: Finished hoots from earlier boots after a clock reset
- **WHEN** one hoot session folder holds finished hoots from two earlier boots and the current boot's open rio and CANivore hoots, and a finished hoot's modification time is later than the open hoots'
- **THEN** the finished hoots are pulled once stable, and only the two open hoots are skipped as active

#### Scenario: Finished wpilog is the newest in its folder
- **WHEN** the newest `.wpilog` in a folder by modification time is closed and an older-looking one is open
- **THEN** the closed one is pulled once stable, and the open one is skipped as active

#### Scenario: Open-file listing unavailable
- **WHEN** the robot's open-file listing fails or returns nothing
- **THEN** the newest wpilog per folder and every hoot in each root's newest hoot folder are treated as active, and one log line for that connection says the open-file listing was unavailable

#### Scenario: Robot code stopped
- **WHEN** the listing works but shows no log file open under a root that holds both wpilogs and hoots
- **THEN** that root's wpilogs are treated as closed and pulled once stable, its hoots use the fallback rule, and one log line says no open hoot was seen there

#### Scenario: Hoot writer not visible
- **WHEN** the listing shows the current wpilog open but no hoot open under a root that holds hoot session folders
- **THEN** that root's hoots use the fallback rule, and its wpilogs use the open-file rule

#### Scenario: Log root reached through a symlink
- **WHEN** the configured root `/u/logs` is a symlink on the robot and robot code holds the file open by its real path
- **THEN** the file under `/u/logs` is treated as active

#### Scenario: Include-active
- **WHEN** acquisition runs with include-active and the robot is mid-match
- **THEN** the current wpilog and hoots are pulled and ingested, and their ledger entries carry `incomplete-read`

#### Scenario: Completed copy after an active pull
- **WHEN** a file pulled with include-active later becomes stable at a larger size
- **THEN** the complete file is pulled as a new entry, and the earlier partial entry is kept and still marked `incomplete-read`

## ADDED Requirements

### Requirement: A file that changes during its copy is not a failed attempt
When a robot file's size or modification time changes between the listing and the end of its verification, and it was not pulled as active, the copy SHALL be discarded and retried on a later cycle. It SHALL NOT count as one of the 3 attempts, and it SHALL NOT be recorded as `failed`. The cycle's transfer results SHALL show it as a retry with a reason saying the file changed during the copy.

#### Scenario: Hoot grows during the copy
- **WHEN** a hoot that was treated as not active grows while it is being copied, and the robot's hash no longer matches the copied bytes
- **THEN** no file appears in the inbox, the file's attempt count is unchanged, and it is pulled in a later cycle once it is stable

#### Scenario: Three growing cycles
- **WHEN** the same file grows during its copy in three cycles in a row
- **THEN** it is not recorded as `failed`, and it is pulled once it stops changing

#### Scenario: Real hash mismatch
- **WHEN** a file whose size and modification time did not change fails its hash check three times
- **THEN** it is recorded as `failed`, as before

### Requirement: Warning for logs robot code will delete
WPILib names a wpilog `FRC_TBD_<random>.wpilog` until the Driver Station has connected and the robot clock is set, and deletes every `FRC_TBD_` wpilog when robot code starts. When an active wpilog's name starts with `FRC_TBD_`, the system SHALL warn that robot code will delete it on restart. The warning SHALL say to connect the Driver Station so the log is renamed, or to pull it with include-active before restarting robot code. The warning SHALL appear in the watch log once per file, in the dry-run output, and in the health report while the file is still active. A `FRC_TBD_` log seen as active in one cycle and missing from a later cycle's listing, without having been pulled, SHALL be reported once by name and host in the watch log as deleted by robot code before it could be pulled. The health report SHALL show these losses since the watch started, newest first, up to 10.

#### Scenario: Open TBD log during a watch
- **WHEN** the robot holds `FRC_TBD_fe4731cded486e3e.wpilog` open across 10 watch cycles
- **THEN** the watch log warns once that it will be deleted when robot code restarts and says what to do, and the health report shows the warning after each of those cycles

#### Scenario: Dry run with an open TBD log
- **WHEN** acquire runs with dry-run and the robot holds an open `FRC_TBD_` wpilog
- **THEN** the output names that file with the warning, it is not counted as a file to copy, and the dry run exits 0

#### Scenario: TBD log renamed
- **WHEN** the Driver Station connects and the open `FRC_TBD_` log is renamed to `FRC_20261209_231512.wpilog`
- **THEN** the warning clears from the health report, no loss is reported, and the renamed log is handled like any other wpilog

#### Scenario: TBD log deleted before it was pulled
- **WHEN** a watch cycle saw `FRC_TBD_fe4731cded486e3e.wpilog` open, robot code restarts, and the next cycle's listing doesn't have it
- **THEN** the watch log says once that `FRC_TBD_fe4731cded486e3e.wpilog` on that robot was deleted by robot code before it could be pulled, and the health report lists it

#### Scenario: TBD log pulled with include-active before the restart
- **WHEN** an open `FRC_TBD_` log was pulled with include-active and is later deleted by robot code
- **THEN** no loss is reported for it

#### Scenario: Closed TBD log
- **WHEN** robot code was stopped without a restart, so a `FRC_TBD_` log is no longer open
- **THEN** it is pulled once stable like any finished wpilog, and no warning is shown for it
