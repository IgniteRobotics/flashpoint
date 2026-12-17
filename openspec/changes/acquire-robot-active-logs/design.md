## Context

`select_robot_files` (`src/flashpoint/acquire/transfer.py`) lists the robot over SFTP, marks files active with `active_files()`, drops what the ledger already has, and runs the settle check on the rest. `active_files()` marks the newest wpilog per directory (by file mtime) and every hoot in each root's newest hoot directory (by directory mtime). `RobotClient` (`robot.py`) already runs shell commands over the same SSH transport (`sha256sum`, `df`, the `nice` probe), and the fake robot (`tests/acquire/fake_robot.py`) emulates them.

`verified_copy` counts a hash mismatch as an attempt, and the third one makes the pull `failed`. `_RobotHash.expected` already avoids that for files pulled as active: if the file changed it accepts the copy on size. A file wrongly judged *not* active has no such guard.

Field facts (P3 design "Live rio results", #151 and #152 bodies, 2026-12-09): robot code runs as `lvuser`, the same user acquire logs in as. The rio has coreutils (`sha256sum`, `chrt`, `ionice`). The clock read Apr 5 after a reboot without the DS. WPILib `DataLogManager` (GradleRIO 2026.2.1) renames a log from `FRC_TBD_` only once the DS has been attached about 1 s and the system time is valid, and deletes all `FRC_TBD_` logs on start.

Decisions: no D1–D11 decision is touched. The rule "never delete logs on the robot" holds: everything added here is read-only.

## Goals / Non-Goals

**Goals:**
- Pull finished files whatever their names and timestamps, and skip only what is open.
- Never do worse than today. Every case the new rule can't see falls back to today's rule, with one exception: wpilogs under a root where a usable listing shows none open are pulled (decided 2026-12-11, see decision 2).
- Make `FRC_TBD_` loss visible before and after it happens.

**Non-Goals:**
- Saving open `FRC_TBD_` logs automatically (#157).
- Process names or PIDs. Only "is this path open by anyone we can see" matters.

## Decisions

### 1. One listing command per cycle, parsed for open log paths

`RobotClient.open_logs()` runs, in one exec:

```sh
for r in <roots>; do printf 'root\t%s\t%s\n' "$r" "$(readlink -f -- "$r" 2>/dev/null)"; done
ls -l /proc/[0-9]*/fd/ 2>/dev/null
```

- `ls -l` prints `... <fd> -> <target>` for every fd of every process we may read, and works the same in coreutils and busybox. Its exit status is ignored: it is non-zero whenever some other user's process is unreadable, which is always true.
- Targets are kept when they end in `.wpilog` or `.hoot` (case-insensitive) and sit under a root's real path. A ` (deleted)` suffix marks a file already gone, and those are dropped.
- Each root's real path comes from `readlink -f`, so `/u/logs` reached through a symlink still matches. An empty real path (no such root) is ignored, like a missing root in the listing.
- The result is a set of `(root, relpath)` that is open, or `None` when the listing is unusable.

**Usable** means at least one `->` line came back. The listing shell's own standard streams are always there, so zero lines means `/proc` couldn't be read at all.

*Alternatives:* `lsof` or `fuser` aren't guaranteed on the rio. `find /proc -lname` depends on findutils. Reading `/proc` over SFTP is one round trip per process (hundreds), which is too slow on a CPU-bound rio (about 675 KB/s while robot code runs).

The listing runs once per cycle, after `list_logs()` and before the settle wait. A file that opens between the two is new, and the settle check sees it grow.

### 2. Active = open, with a fallback per root for hoots

`active_files(files, dir_mtime_ns, open_paths)`:

- `open_paths is None` → today's rule for everything. Log once per connection: `robot <host>: cannot list open files; using the newest-file rule`.
- For each root: if it has hoots but none of them is in `open_paths`, use today's rule for that root's hoots. Log once per connection: `robot <host>: no open .hoot seen under <root>; using the newest-file rule there`.
- Otherwise a file is active if it is in `open_paths`. That includes every wpilog: with a usable listing, a wpilog that isn't listed is closed.

Why hoots only: the worry is a hoot writer that `lvuser` can't see (for example a CANivore hoot written by a root-owned process). Then the wpilog shows open and no hoot does, and hoots keep today's behaviour instead of being pulled while open. Wpilogs are written by robot code itself, as `lvuser`, the same user that runs the listing, so a usable listing (it shows the listing shell's own fds) would show an open one. When robot code is stopped nothing is open: hoots fall back, and wpilogs are pulled once stable. That saves a stopped program's `FRC_TBD_` log before the next start deletes it (#151), which a wpilog fallback would leave to be deleted (decided 2026-12-11).

Accepted gap: if robot code's open wpilog can't be seen after all, it is pulled while open. It grows continuously, so the settle check skips it, and if a copy starts anyway, decision 3 retries it without counting an attempt. The field check (task 7.1) confirms the wpilog shows as open.

Accepted gap: if the rio hoot is visible but the CANivore hoot isn't, the CANivore hoot counts as closed. The settle check skips it while it grows (hoots are written continuously). If it gets through, decision 3 keeps it from being failed. The field check (task 7.1) confirms both hoots show up as open. If they don't, apply stops and the design is revised.

### 3. A file that changed during the copy is retried, not counted

`_RobotHash.expected` already re-stats a file pulled as active. It now re-stats every file before hashing. If `(size, mtime)` differs from the listing, it raises a new `_ChangedDuringCopyError`. `verified_copy` catches it, removes the `.part`, does **not** call `record_failure`, and returns `RETRY` with reason `changed-during-copy`. For active pulls (include-active), the old accept-on-size path stays.

The pull ledger key includes size and mtime, so the next cycle sees the grown file as a new key. The old key never reached the ledger, so nothing is left behind.

*Alternative:* lean only on the settle check. Rejected: the settle wait is 5 s and a large hoot copy takes minutes at about 675 KB/s.

### 4. TBD warnings and losses live in the watch's status writer

- `RobotSelection` gains `tbd_active: list[RemoteFile]`: active wpilogs whose basename starts with `FRC_TBD_`. This is computed from whichever active rule applied.
- `SourceOutcome` carries `tbd_active` paths. The dry run prints `  WARNING <path>: still named FRC_TBD_; robot code deletes it on restart. Connect the Driver Station so it is renamed, or run flashpoint acquire --include-active before restarting robot code.`
- The status writer (`watch.py`) keeps per-process memory, like the low-space warnings:
  - `tbd_seen: dict[(host-independent remote path), first-seen]`. A path is logged at warning level the first time it shows up as active. It is added to the status `warnings` as `{"kind": "tbd-active", "host", "path"}` while it is still active.
  - In each cycle that has a robot listing: a remembered path that is not in the listing and was never pulled (the pull ledger has no success for that path) becomes a loss. It is logged once at warning level, `robot <host>: <path> was deleted by robot code before it could be pulled`, and pushed to `tbd_lost` (most recent 10). A path that is still listed but no longer active (renamed files are new paths, so in practice this is a stopped robot program) is just forgotten.
  - The status gets `tbd_lost: [{host, path, seen}]`. `describe_status` prints both kinds. Older status files lack the keys, so they're read with defaults and `STATUS_VERSION` is unchanged.
- Cycles where the robot is unreachable change nothing. A robot that was off isn't a deletion.
- Only the watch detects losses. A one-shot `flashpoint acquire` has no previous cycle, so it only warns. Restarting the watch forgets what it saw: a loss across a watch restart isn't reported. That's an accepted gap, and the docs say the watch should run all session.

## Risks / Trade-offs

- [`/proc` listing is slow on a busy rio] → About 150 processes with tens of fds each is a few thousand short lines, much cheaper than one `sha256sum`. Task 7.1 records the time.
- [busybox `ls` prints a different column layout] → Parse only the text after the last ` -> `. Don't rely on columns.
- [A file is closed between the listing and the copy] → It's treated as open for that cycle and pulled the next. That's harmless.
- [A file is opened between the listing and the copy] → It's new and still growing, so the settle check or decision 3 catches it.
- [A false TBD loss when a TBD log is renamed] → A rename changes the path. The old path vanishes and the new `FRC_yyyyMMdd_…` path appears in the same listing, which would read as a loss. Guard: before reporting, check whether a new wpilog appeared in the same directory with size ≥ the last seen size of the TBD file. If so, treat it as a rename and report nothing. The "TBD log renamed" scenario covers this.

## Migration Plan

No data migration. The new behaviour starts with the next watch restart. If the field check fails, setting the listing to "unavailable" (one constant) brings back today's rule exactly, while the TBD warnings and the changed-during-copy guard stay.

Time and memory: no full-log work. One extra SSH exec per cycle and one re-stat per pulled file.
