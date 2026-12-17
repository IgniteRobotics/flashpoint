## ADDED Requirements

### Requirement: The lake's own drive is never scanned
The system SHALL NOT scan a removable volume that holds the lake folder or the configuration folder. A volume holds a folder when the folder, or the nearest of its parent folders that exists, is on the same filesystem as the volume's mount point. Symlinks SHALL be followed when deciding where the folder lives. No setting is needed for this. When the system skips such a volume, it SHALL log once per insertion that the volume holds the lake (or the configuration) and was not scanned. A skipped volume SHALL never get a safe-to-remove notice.

#### Scenario: Lake on a USB drive
- **WHEN** the lake is at `/Volumes/DataVault/flashpoint-lake`, the `DataVault` volume is detected as removable, and it holds `.wpilog` files under `flashpoint-lake/raw/` and other folders
- **THEN** a cycle copies nothing from `DataVault`, the log says once that `DataVault` holds the lake and was not scanned, and no safe-to-remove notice names `DataVault`

#### Scenario: Robot stick next to the lake's drive
- **WHEN** the lake is on removable volume `DataVault` and a robot stick `ROBOTLOGS` with two new logs is plugged in too
- **THEN** both logs on `ROBOTLOGS` are copied and `ROBOTLOGS` gets its safe-to-remove notice, and nothing is copied from `DataVault`

#### Scenario: Lake reached through a symlink
- **WHEN** the configured lake path is a symlink on the internal disk that points into a folder on removable volume `DataVault`
- **THEN** `DataVault` is not scanned

#### Scenario: Configuration folder on a USB drive
- **WHEN** the configuration folder is on removable volume `PITKIT` and the lake is on the internal disk
- **THEN** `PITKIT` is not scanned

#### Scenario: Lake not created yet
- **WHEN** the configured lake folder does not exist yet and its parent folder is on removable volume `DataVault`
- **THEN** `DataVault` is not scanned

#### Scenario: Lake on the internal disk
- **WHEN** the lake and the configuration folder are on the internal disk and a robot stick is plugged in
- **THEN** the stick is scanned as before

#### Scenario: Watch running for several cycles
- **WHEN** the lake's drive stays mounted for ten watch cycles
- **THEN** the not-scanned message is logged once, not every cycle, and is logged again only after the drive is removed and plugged back in

### Requirement: Excluded volumes
The system SHALL NOT scan a removable volume whose label or volume ID matches an entry in the `exclude_volumes` setting. Matching SHALL ignore case and SHALL compare whole values, not prefixes. The setting SHALL default to an empty list. An entry that is not a non-empty string SHALL be a configuration error naming the key, and acquire SHALL stop before any transfer.

#### Scenario: Excluded by label
- **WHEN** `exclude_volumes = ["DataPort"]` and a removable volume labelled `DATAPORT` holding logs is mounted
- **THEN** nothing is copied from it, and it gets no safe-to-remove notice

#### Scenario: Excluded by volume ID
- **WHEN** `exclude_volumes` holds the volume ID of a mounted removable volume whose label is `UNTITLED`
- **THEN** that volume is not scanned, and another volume also labelled `UNTITLED` with a different ID is scanned

#### Scenario: Partial label does not match
- **WHEN** `exclude_volumes = ["Data"]` and a removable volume labelled `DataPort` is mounted
- **THEN** `DataPort` is scanned

#### Scenario: Bad entry
- **WHEN** `acquire.toml` has `exclude_volumes = [""]` or `exclude_volumes = "DataPort"`
- **THEN** acquire exits non-zero with a message naming `exclude_volumes`, and nothing is transferred

#### Scenario: Removable media turned off
- **WHEN** `removable_media = false` and `exclude_volumes` lists a volume
- **THEN** no volume is scanned and no skipped volume is reported

### Requirement: Skipped volumes are reported
Every volume that is detected but not scanned SHALL be reported with its label, volume ID, and reason: it holds the lake, it holds the configuration, or it is listed in `exclude_volumes`. When more than one reason applies, the lake comes first, then the configuration, then the exclusion. The dry run SHALL list each skipped volume with its reason. The acquire status SHALL hold the volumes skipped in the last cycle, and the health report SHALL show them. A skipped volume SHALL NOT count as a source with an error.

#### Scenario: Dry run with the lake on a USB drive
- **WHEN** acquire runs with dry-run, the lake is on removable volume `DataVault`, and `DataPort` is in `exclude_volumes`
- **THEN** the output names `DataVault` as skipped because it holds the lake and `DataPort` as skipped because it is excluded, counts no files from either, and the dry run exits 0

#### Scenario: Health report
- **WHEN** the last watch cycle skipped `DataVault` because it holds the lake
- **THEN** `flashpoint doctor` shows `DataVault` as not scanned because it holds the lake

#### Scenario: Status file from an older version
- **WHEN** the health report reads an acquire status written before this change, with no skipped volumes in it
- **THEN** it shows the rest of the status as before, with no error
