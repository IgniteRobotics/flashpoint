## 1. Tests first

- [x] 1.1 In `tests/acquire/test_config.py`, add tests for `exclude_volumes`: default `[]`; a list of labels and IDs loads; `[""]`, `"DataPort"` and `[1]` each raise `AcquireConfigError` naming `exclude_volumes`. Verify they fail on the current code with `PYENV_VERSION=flashpoint poetry run pytest tests/acquire/test_config.py -k exclude`.
- [x] 1.2 In `tests/acquire/test_removable.py`, add a test per scenario in "The lake's own drive is never scanned". Use a fake `detect` that returns `Volume`s whose mounts are `tmp_path` folders. Make "same filesystem" controllable by injecting the device-number lookup (a `dev_of` callable defaulting to `os.stat(...).st_dev`), so the tests don't need real drives. Cover: lake on the volume; robot stick next to it still copied and announced; lake through a symlink (a real symlink in `tmp_path`, `dev_of` keyed on the resolved path); configuration folder on the volume; lake folder not created yet; lake on another device; the not-scanned message logged once across 10 `select()` calls and again after the volume disappears and returns with a new mount time. Verify they fail.
- [x] 1.3 In `tests/acquire/test_removable.py`, add a test per scenario in "Excluded volumes": by label with different case, by ID with two volumes sharing a label, a partial label not matching, and `enabled=False` with an exclusion reporting nothing. Verify they fail.
- [x] 1.4 In `tests/acquire/test_cycle.py` and `tests/acquire/test_watch.py`, add tests for "Skipped volumes are reported": the cycle result's `skipped_volumes` (reason order lake > config > excluded when several apply); the dry-run output names each skipped volume with its reason, counts no files from it, and exits 0; the status file holds `skipped_volumes`; `describe_status` prints a `not scanned (holds the lake)` line; and an old status dict without the key describes with no error. Verify they fail.

## 2. Configuration

- [x] 2.1 Add `exclude_volumes: list[NonEmptyStr] = []` to `AcquireConfig` in `src/flashpoint/acquire/config.py`. Verify the 1.1 tests pass.

## 3. Skip before the scan

- [x] 3.1 In `src/flashpoint/acquire/removable.py`, add the skip decision (design §1, §2, §4): a `SkippedVolume` record (volume, reason), a same-filesystem check by device number with the nearest existing parent for a missing folder, and casefolded whole-value matching for `exclude_volumes`. Verify with the unit tests from 1.2 and 1.3 that cover the decision itself.
- [x] 3.2 Wire it into `RemovableMedia`: `from_config` takes the lake root and the configuration root, and `select()` returns the selections and the skipped volumes. Log the not-scanned line once per `(volume ID, mount time)` and prune the key set as `_announced` is pruned (design §3). Update the callers in `cycle.py` and `watch.py`. Verify the 1.2 and 1.3 tests pass.

## 4. Reporting

- [x] 4.1 Add `skipped_volumes` to `CycleResult` and fill it in `_volume_step` (`src/flashpoint/acquire/cycle.py`). Write it to the status file and print it in `describe_status` (`src/flashpoint/acquire/watch.py`), reading it with a default so older status files still work. Print one line per skipped volume in `_dry_run`. Verify the 1.4 tests pass.
- [x] 4.2 Run `PYENV_VERSION=flashpoint poetry run pytest tests/acquire tests/live`, `poetry run ruff check .`, and `poetry run mypy`. Verify all pass.

## 5. Docs

- [x] 5.1 Add `exclude_volumes` to the TOML block and the key table in `docs/guide/reference/config/acquire.md`. Say what it matches (label or volume ID, ignoring case, whole names), where to find a volume's ID (Disk Utility "Volume UUID" on macOS, `lsblk -o NAME,LABEL,UUID` on Linux, `Get-Volume` on Windows), and that the drive with the lake or the configuration is never scanned anyway. Verify with `PYENV_VERSION=flashpoint poetry run pytest tests/test_docs_config_reference.py tests/test_docs_links.py`.
- [x] 5.2 In `docs/guide/how-to/auto-import.md`: under "What it does" step 2, say the lake's own drive is never scanned. Add a troubleshooting row for "volume X holds the lake; not scanned" (expected; logs kept on the lake's drive need `flashpoint ingest` or the inbox). Add a row for a drive you never want scanned (`exclude_volumes`). Verify with `PYENV_VERSION=flashpoint poetry run pytest tests/test_docs*.py`.
- [x] 5.3 Add a sentence to `docs/rewrite/06-roadmap.md` § P3 "Removable media": the lake's drive and `exclude_volumes` volumes are skipped (`acquire-volume-exclusions`, #150). Verify `poetry run pytest tests/test_docs_links.py` passes.

## 6. Check

- [x] 6.1 Run `env -u NODE_OPTIONS openspec validate acquire-volume-exclusions --strict` and the full suite (`PYENV_VERSION=flashpoint poetry run pytest`, then `-m browser`). Verify both pass.
- [ ] 6.2 [HUMAN] On the pit Mac with the lake at `/Volumes/DataVault/flashpoint-lake`, plug in a robot stick and run `flashpoint acquire --dry-run`, then one watch cycle. Verify: `DataVault` is listed as not scanned because it holds the lake, the stick's logs are listed and copied, `doctor` shows the skip, and no `DataVault` files appear in the inbox. Add `exclude_volumes = ["DataPort"]` and verify `DataPort` is reported as excluded. Record the result on #150.
