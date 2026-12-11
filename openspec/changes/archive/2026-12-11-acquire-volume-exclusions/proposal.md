## Why

The acquire watch scans every removable volume for logs. A lake on a USB or external drive is itself a removable volume, so the watch treats the lake's own drive as a robot stick (#150). On 2026-12-09 one cycle copied 198 files (about 7.3 GB) from the drive holding `/Volumes/DataVault/flashpoint-lake` back into its own inbox, including two files the robot pull had just written there. Ingest deduplicated everything by hash, so nothing was corrupted, but every cycle pays the copy and the hash, and the watch tells the user the lake's drive is "safe to remove". The only way out today is `removable_media = false`, which also stops imports from robot sticks. Outside teams who keep their lake on an external drive will hit this on day one.

Roadmap phase: follow-up to P3 (Acquire & automate), `docs/rewrite/06-roadmap.md` § P3, "Removable media". Milestone M3 of the MVP release (#68). No pitfall in `03-pitfalls-and-performance.md` covers it; this is a new defect.

## What Changes

- The watch never scans the volume that holds the lake or the configuration folder. No setting is needed. It logs once per insertion that the volume holds the lake and was not scanned, and never calls it safe to remove.
- A new `exclude_volumes` list in `acquire.toml` names other drives that are never scanned (a backup drive, a research drive), by volume label or volume ID. Matching ignores case.
- Skipped volumes, with the reason, show in `flashpoint acquire --dry-run`, in the acquire status file, and in `flashpoint doctor`.
- The `acquire.toml` reference and the auto-import how-to describe both.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `removable-media-acquisition`: adds requirements for volumes that are never scanned (the lake's own drive and excluded volumes) and for reporting them.
- `acquisition-service`: the Configuration requirement lists the new `exclude_volumes` setting.

## Impact

- Code: `src/flashpoint/acquire/removable.py` (skip before the scan), `src/flashpoint/acquire/config.py` (new key), `src/flashpoint/acquire/cycle.py` and `watch.py` (skipped volumes in the cycle result, status file, dry run, and `doctor`).
- Status file: a new `skipped_volumes` list. Older status files without it still read. No version bump.
- Docs: `docs/guide/reference/config/acquire.md`, `docs/guide/how-to/auto-import.md`.
- Tests: `tests/acquire/test_removable.py`, `test_config.py`, `test_cycle.py`, `test_watch.py`, and the docs config-reference test.
- No new dependency. No change for anyone whose lake is on an internal disk.

## Non-goals

- Fixing the exFAT `._*` sidecar problem that breaks DuckDB globs on a lake on exFAT (separate, not yet filed).
- An include list ("only scan these drives"). Teams can exclude, not whitelist.
- Excluding folders within a volume. A volume is scanned whole or not at all.
- A Setup view control for `exclude_volumes`; it is edited in `acquire.toml`.
- Removing copies that a cycle already made from the lake's drive. Ingest deduplicated them and the inbox is already cleared.
