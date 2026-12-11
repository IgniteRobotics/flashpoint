# removable-media-acquisition Specification

## Purpose
Copy logs from a robot USB stick (or any removable drive) plugged into the pit machine into the inbox, on macOS, Linux, and Windows, without touching internal or network disks and without modifying the drive.

## Requirements

### Requirement: Removable volume detection
The system SHALL detect currently mounted removable volumes on macOS, Linux, and Windows. A volume is removable when the operating system reports it as ejectable, removable, or attached over USB, SD, or MMC. Internal disks, disk images, and network filesystems SHALL NOT be treated as removable. Detection SHALL be on by default and SHALL be possible to disable.

#### Scenario: USB stick on macOS
- **WHEN** the OS reports a volume at `/Volumes/ROBOTLOGS` as ejectable, external, and physical
- **THEN** it is detected as removable

#### Scenario: Mounted disk image on macOS
- **WHEN** a `.dmg` is mounted under `/Volumes`
- **THEN** it is not detected as removable

#### Scenario: USB SSD on Linux reporting non-removable
- **WHEN** a block device reports `removable = 0` but is attached through the USB bus and mounted under `/media/<user>/`
- **THEN** it is detected as removable

#### Scenario: USB drive on Windows
- **WHEN** drive `E:` is on a disk whose bus type is USB
- **THEN** it is detected as removable, and the internal `C:` drive is not

#### Scenario: Network share
- **WHEN** an SMB or NFS share is mounted
- **THEN** it is not detected as removable on any OS

#### Scenario: Detection disabled
- **WHEN** removable-media acquisition is turned off
- **THEN** no volume is scanned, even if a robot stick is mounted

### Requirement: Log discovery on a volume
The system SHALL find `.wpilog` and `.hoot` files on each removable volume, up to 4 directory levels deep. Hidden directories and operating-system metadata directories SHALL be skipped.

#### Scenario: Robot stick layout
- **WHEN** a volume holds `logs/FRC_20260314_102233_GACMP_Q7.wpilog` and `logs/2026-03-14_10-22-33/rio_2026-03-14_10-22-33.hoot`
- **THEN** both files are found

#### Scenario: Too deep
- **WHEN** a `.wpilog` sits 6 directories deep
- **THEN** it is not found

#### Scenario: OS metadata
- **WHEN** a volume has a `.Spotlight-V100` or `System Volume Information` directory containing `.wpilog`-named files
- **THEN** those files are not found

### Requirement: Verified copy from a volume
Each file SHALL be copied to a temporary name, then its SHA-256 compared with a hash of the source computed in the same cycle. On a match, the copy is atomically moved into `inbox/usb-<volume label>/<path relative to volume root>`. Stability, deduplication, retry, and failure rules SHALL be the same as for robot pulls. The source is identified by the volume's unique identifier, or by its label when no identifier exists.

#### Scenario: Stick removed mid-copy
- **WHEN** the volume disappears while a file is being copied
- **THEN** no file appears in the inbox under its final name, the temporary file is removed, and the cycle continues with other sources

#### Scenario: Stick plugged in twice
- **WHEN** the same stick is inserted, copied, ejected, and reinserted with no new files
- **THEN** the second insertion copies zero bytes

### Requirement: Never modify the volume
The system SHALL NOT delete, rename, or write any file on a removable volume.

#### Scenario: After a copy
- **WHEN** all logs on a stick have been copied and ingested
- **THEN** the stick's listing and file contents are unchanged

### Requirement: Safe-to-eject notice
After a cycle has copied every eligible file from a volume, the system SHALL log a notice naming the volume as safe to remove. A volume with any file still pending or failed SHALL NOT be reported as safe.

#### Scenario: All copied
- **WHEN** every log on `ROBOTLOGS` is copied and verified
- **THEN** the log contains a safe-to-remove notice for `ROBOTLOGS`

#### Scenario: One file failed
- **WHEN** one file on the volume has failed verification
- **THEN** no safe-to-remove notice is logged, and the failed file is named in the status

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
