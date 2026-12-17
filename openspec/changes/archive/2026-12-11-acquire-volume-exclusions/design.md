## Context

`RemovableMedia.select()` (`src/flashpoint/acquire/removable.py`) takes every volume that `volumes.detect()` reports and scans it up to 4 folders deep. Detection finds removable volumes per OS and doesn't know where the lake is. The dry run and the watch both go through `select()`, and `cycle.py` turns each selection into a `SourceOutcome` that ends up in the status file (`watch.py`) and in `doctor` (`describe_status`).

Decisions: no D1–D11 decision is touched. D9 (deploy as a per-user service) is why the fix has to be automatic: the service runs unattended, so nobody is there to notice the drive being copied.

Seen for real on 2026-12-09 (#150 comment): lake at `/Volumes/DataVault/flashpoint-lake` on an APFS USB drive. A second drive, `DataPort`, was also listed as a volume source.

## Goals / Non-Goals

**Goals:**
- No scan, copy, or hash of the lake's drive, with no configuration.
- One place that decides "skip", so the watch, the dry run, and `doctor` can't disagree.
- Nothing changes for a lake on an internal disk.

**Non-Goals:**
- Changing how volumes are detected per OS. The skip runs after detection.
- Guessing which other drives are "not robot sticks". Only the lake, the configuration, and explicit exclusions are skipped.

## Decisions

### 1. Same filesystem, by device number, not by path prefix

A volume holds the lake when `os.stat(<lake>).st_dev == os.stat(<mount>).st_dev`. When the lake folder doesn't exist yet, use its nearest existing parent folder. The same check runs for the configuration root.

- `os.stat` follows symlinks, so a lake reached through a symlink resolves to the drive it really lives on.
- It works with case-insensitive paths, Windows drive letters, and `/Volumes/X 1` renames, where comparing path strings goes wrong.
- On macOS each APFS volume has its own `st_dev`, so a second APFS volume in the same container is not mistaken for the lake's.
- On Windows, `st_dev` is the volume serial number. The check is the same.

*Alternative:* `Path(lake).resolve().is_relative_to(mount.resolve())`. Simpler, but it breaks on case-folding and on Windows mount points, and it misses a lake on a bind mount of the same filesystem on Linux. It is kept only as a fallback when `stat` of the mount fails. In that case, scanning that mount would fail too, and the existing "cannot read volume" warning applies.

The lake and configuration paths are resolved once per cycle. The watch keeps the same lake for its whole life, but a drive can be plugged in or out between cycles.

### 2. Skip in `RemovableMedia`, before the scan

`RemovableMedia` gets the lake root, the configuration root, and the `exclude_volumes` list (from `from_config`). `select()` splits detected volumes into selections and skips. A skip is a small record: volume, reason (`lake`, `config`, `excluded`). The skipped list goes on the cycle result next to `sources`. The lake reason wins over config, and config wins over excluded, so a volume gets one reason.

*Alternative:* filter inside `volumes.detect()`. Rejected: detection is per-OS parsing and is tested that way. Putting lake knowledge there spreads one rule across three parsers.

### 3. Log once per insertion

The skip message uses the same key as the safe-to-remove notice: `(volume ID, mount time)`. The skipped key set is pruned when the volume disappears, as `_announced` is today. So the message appears once when the watch starts (or when the drive is plugged in) and again after a re-plug, not every 30 s. Level: info, `volume <label> (<mount>) holds the lake; not scanned`, with `the configuration` or `is in exclude_volumes` for the other reasons.

### 4. `exclude_volumes` is matched by casefolded label or ID

`exclude_volumes: list[str]` on `AcquireConfig`, default `[]`. Each entry must be a non-empty string (a pydantic constraint), so `""` or a bare string fail with the key named, as other bad keys do. Matching is `entry.casefold()` against `volume.label.casefold()` and `volume.id.casefold()`. Labels on FAT drives come back upper-case, and UUID case differs between OSes. It matches whole values only, so `Data` doesn't exclude `DataPort`.

There's no command-line flag. `--no-usb` already turns everything off for one run.

### 5. Reporting

- **Cycle result:** `skipped_volumes: list[SkippedVolume]` (`id`, `label`, `mount`, `reason`). It is not a `SourceOutcome`, so the `cycle done` line, the transfer counts, and the dry-run exit code don't change.
- **Status file:** a `skipped_volumes` list of `{id, label, reason}`. `describe_status` prints `volume <label>: not scanned (holds the lake)` and uses `.get` with a default, so older files without the key still read. `STATUS_VERSION` stays the same because the key is additive.
- **Dry run:** one line per skipped volume before the totals: `volume DataVault: not scanned (holds the lake)`.

## Risks / Trade-offs

- [A team keeps robot logs on the same drive as the lake, such as a `frclogs/` folder on the lake's drive] → They're no longer imported automatically. That is the point: the 2026-12-09 cycle copied that folder too. The how-to says to drop such files in the inbox or run `flashpoint ingest` on them.
- [`stat` of a lake on a slow or sleeping USB drive delays the cycle] → It is one `stat` per path per cycle, much cheaper than the scan it replaces.
- [A network lake (SMB) is never on a removable volume] → Nothing to skip, and nothing changes.
- [The configuration folder check surprises someone who keeps `acquire.toml` on a stick] → That stick is then never scanned, and the log line says why. That's what we want: copying the stick the configuration lives on is the same bug.

## Migration Plan

No data migration. The new key is optional. After upgrading, a running watch keeps the old behaviour until it is restarted (it reads `acquire.toml` once at start). The how-to already says so.

Time and memory: no full-log work. The added cost is two `stat` calls per detected volume per cycle.
