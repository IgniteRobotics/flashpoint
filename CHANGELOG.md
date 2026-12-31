# Changelog

## Unreleased

### Changed

- The README and the docs home page open with the definition of "flashpoint" and the lead-in from the original Flashpoint README. (#180)

## 0.3.0 - 2026-12-18

Known limits (2027 hoots, Systemcore, beta and experimental features, known issues) are listed on the [support matrix](https://igniterobotics.github.io/flashpoint/0.3/support-matrix/#known-limits).

### Added

- One install command that brings its own Python: `uv tool install --python 3.13 flashpoint`. pipx is the alternative. Python 3.14 is now supported (3.11 to 3.14). (#70)
- A documentation site at <https://igniterobotics.github.io/flashpoint/>, with a version for each minor release: install pages for macOS, Linux and Windows, a Quickstart with a sample-log bundle, a CLI reference generated from `--help`, references for every view and config file, how-to guides, a support matrix and troubleshooting. Docs links in the app and in `doctor` open the page for the installed version, and the package's Homepage and Documentation links point at the site. (#82, #72)
- The first `derive` on a season with no robot file drafts one, so Replay isn't empty on a new lake. There is one draft per project, unnamed slots are marked and warned about, and `--no-robot-draft` skips it. Saving a draft in the Setup view rebuilds Replay data in the background. (#72)
- `seasons/2027.toml` ships. `init` copies only past and current season files, and the robot-season check is a warning until the lake has logs from the current season. (#73)
- Derive warns about sessions that have hoots but no wpilog, and a new `hoot-only` check in `doctor` warns when a whole season has no wpilogs. (#8)
- Imports view (served mode): an audit of each event, one row per match, with LOGS, IMPORT, TIMING and IDENTITY checks, what each finding means and the command that fixes it. Replay's match header gains an IMPORT light that lists the match's files and how each arrived. (#19)
- Missing matches: with a team number and a The Blue Alliance read key (`tba_key` in `acquire.toml`, or `FLASHPOINT_TBA_KEY`), a successful derive fetches the team's qualification schedule and the Imports view lists matches with no logs. Without a key, Flashpoint makes no request to The Blue Alliance. (#19)
- Imports show up live. `ingest`, `rebuild`, `derive`, `report` and the `acquire` watch write an activity journal to `<lake>/meta/activity.jsonl`. In served mode, a header indicator shows a running import and warnings (owlet missing, low disk space on the lake or the robot, a stopped watch), a notice appears when an import finishes, and views refresh in place. Desktop notifications are opt-in. (#23)
- Static exports (`report --static`) include History and Anomalies, read-only, marked with the export date. (#164)
- Live CAN dropout episodes: a device or bus that keeps dropping out reads INTERMITTENT, and SUSTAINED once it has been silent for a set share of the window. The window and thresholds are set per `[[bus]]` in the robot file (`episode_window_s`, `intermittent_dropouts`, `sustained_percent`). (#125)
- A per-bus `dropout_window_ms` in the robot file ignores dropouts shorter than the window, so timing jitter on a fast bus isn't counted. Live CAN and after-match CAN health use the same rule. Run `flashpoint derive --all` after changing it. (#66)
- `exclude_volumes` in `acquire.toml` lists USB drives the `acquire` watch skips, by label or volume ID. (#150)
- Issue forms for bugs and features, Q&A in GitHub Discussions, and `CONTRIBUTING.md`, `SECURITY.md` and `CODE_OF_CONDUCT.md`. The README says where to ask for help. (#79)
- Non-Pro hoots are expected input. History reads **NEEDS PRO** for a motor whose hoots aren't Phoenix Pro-licensed, and **N/A** for a gyro or CANcoder, where it used to read NO DATA. Replay names each bus without temperature. Detection skips missing temperature and counts what it skipped. `flashpoint doctor` and the Setup view report Phoenix Pro coverage, as information only. (#75, #10)
- AdvantageKit logs: `/DriverStation/` FMS fields, `akit_…` filenames and the epoch-time entry are read, so an AdvantageKit wpilog gets its match identity and pairs with its hoots. When a wpilog has no identity, the hoots' filenames give it. (#76)
- The Anomalies view shows a BETA tag and a note linking its guide page. (#77)
- Acquire warns when the robot's open wpilog is still named `FRC_TBD_`, which robot code deletes when it next starts: once in the watch log, and in the dry run and `flashpoint doctor`. It says how to keep the log (connect the Driver Station, or `flashpoint acquire --include-active` before restarting robot code). The watch reports one deleted before it could be pulled, and `doctor` lists the last 10. (#151)
- `exclude_volumes` in `acquire.toml` lists removable drives, by label or volume ID, that the watch never scans. (#150)

### Changed

- Robot pull and service mode are labelled "beta, tested on one robot". The checksum on the roboRIO runs at the lowest CPU priority (`nice -n 19`). (#74)
- First-run messages: `init` names `ingest` and then `serve` as the next steps; an unconfigured backup is reported as optional, and a configured backup without rclone says to install it; an empty Replay says why (no sessions, no match key, or data not built); "No aligned samples" names its cause. (#72)
- Live CAN: each bus has its own event log beside its device cards. Robot files are read on each Live CAN connection, so an edit applies without restarting `serve`. (#67, #125)
- The `acquire` watch's `cycle done` line prints plain counts (`transfers 3 verified; inbox 3 success`) instead of Python dictionaries. (#12)
- Header: "// robot telemetry" sits under the FLASHPOINT name, and the CRT toggle is gone. The scanlines stay on, except when the system asks for reduced motion or forced colours. (#19)
- CAN-gap DRIFT, STEP and SIBLING floors scale with a device's frame rate above 125 frames/s, so normal timing jitter on a 250 Hz CANivore no longer raises findings. roboRIO-rate devices are unchanged. A brownout judged on the median fallback (no `battery_proxy`) is at most MED. The first `derive` after upgrading rebuilds every session, and Replay data is rebuilt. (#77)
- The Live CAN view carries an EXPERIMENTAL label by its title, with one line on why (it needs robot code that publishes CAN health, and can report false dropouts on fast buses) and a link to the Live CAN health guide. It shows whether or not a robot is connected. (#68, #22)
- The missing-`ml`-extra warning gives the pipx, uv, pip and Poetry commands. (#77)
- When the derive that `flashpoint ingest` or `flashpoint rebuild` runs afterwards fails, the command now says Replay data was not built, names `flashpoint derive --report` as the retry, and exits 1, even if every file imported. It used to exit 0. Scripts that call `ingest` may see the new exit code. (#107)
- Flashpoint now requires duckdb 2 and polars 2 (`duckdb >=2.0,<3`, `polars >=2.0,<3`). pipx, uv and pip pick them up on upgrade. An environment that must keep duckdb 1 or polars 1 can't run this version. Lakes are unchanged: Parquet written by either version reads in the other. (#56, #57)

### Fixed

- Acquire skips only the robot files robot code holds open (it asks the roboRIO), so finished hoots are pulled even when a reset clock put several boots in one hoot folder. When robot code is stopped, its wpilogs are pulled. If the roboRIO can't list open files, the old newest-file rule applies, as it still does for hoots when none shows open. A file that changes while being copied is retried next cycle and no longer counts as a failed copy. (#152, #151)
- The acquire watch no longer scans the removable drive that holds the lake or the config folder, which copied the lake's own files back into the inbox. Skipped drives show in the dry run and `flashpoint doctor`. (#150)
- A relative lake path (`--lake lake`, `FLASHPOINT_LAKE`, or `lake` in `acquire.toml`) no longer crashes detection or the Anomalies view. Every command turns the lake into an absolute folder, taken from the folder it runs in, and `~` is expanded from every source. (#107)
- Phoenix 6 `DeviceEnable`, which hoots log as text, is kept as a 0/1 `device_enable` metric. Before, every row was dropped. The first `derive` after upgrading rebuilds every session. (#5)
- The `acquire` watch no longer scans the drive the lake or the config folder is on. It used to copy the lake's own files back into its inbox. `doctor` and `--dry-run` list the skipped drives. (#150)
- The owlet download uses the operating system's certificate store, so it works on Pythons with no CA bundle of their own (MacPorts, python.org on macOS). A certificate failure is explained in plain words. Adds the `truststore` dependency. (#160)
- A static export no longer contains the lake's folder path from the laptop that made it. (#112)

## 0.3.0rc1 - 2026-12-17

Release candidate for 0.3.0, published as the outside-mentor beta. Its changes are the ones listed under 0.3.0.

## 0.2.0 - 2026-11-13

### Added

- Live CAN health view (`#view=live`, served mode): bus utilisation and errors, a device grid by slot, and live events for dropped, rebooted, and faulted devices. `flashpoint serve --robot-host` picks the robot; it defaults to the `acquire` hosts. Needs the robot to publish CAN health over NetworkTables; see `docs/guide/live-can-health.md`. Adds the `pyntcore` dependency. (#35)
- Team name and colours: `theme.toml` with a preset or custom colours, checked for contrast, set with `init --team-name --palette` or the Setup view's Appearance section. The default `amber` preset is the previous look. (#42)
- A team setup guide (`docs/guide/team-setup.md`) for running Flashpoint for another team. (#42)

### Changed

- Every runtime dependency now has an upper version bound. duckdb and polars stay below 2: duckdb 2 removed calls Flashpoint makes, and 0.1.0 let a fresh install pick it up. (#59)
- Ingest quarantines only files that are bad. Machine errors (owlet can't be downloaded, crashes, or times out) leave the file `failed`, and the next `ingest`, `rebuild`, or acquire cycle retries it. A file that crashes owlet or times out 3 times is quarantined. Lakes from earlier versions are fixed on first open: files quarantined for a machine error become `failed`. (#14)
- Re-runs report a file quarantined earlier as `quarantined earlier (<reason>)` instead of `skipped`. `flashpoint rebuild --quarantined` retries quarantined files from the lake's raw copies. (#14)
- `flashpoint ingest` and `flashpoint rebuild` rebuild Replay data after derive. `--no-report` turns it off. (#15)

### Downgrading

An older Flashpoint can't read the new `failed` stage, and its acquire watch errors on those files. Before going back to an older version, run this on the lake's `meta/flashpoint.sqlite`:

```sql
UPDATE files SET stage = 'received' WHERE stage = 'failed';
```
