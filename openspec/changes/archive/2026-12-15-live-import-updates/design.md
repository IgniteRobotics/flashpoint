## Context

An import is a chain of processes. `flashpoint ingest` runs in its own process, then starts `derive` and `report` as child processes (`cli._derive_and_report`, `_report_after`), so peak memory stays at the largest step. The acquire watch runs ingest (`--no-derive`), derive and report as subprocesses from `acquire/cycle.py`, and writes `meta/acquire-status.json` after every cycle. `serve` starts `derive --report` after a robot-file save (`_start_rebuild`). Nothing records the chain as it runs: `Ingestor.log` prints lines, `acquire-status.json` is written only at a cycle's end, and the ledger's `files.updated` changes only once a file is final.

`serve` is a stdlib `ThreadingHTTPServer` (ADR-0013, D7). It reads gold and the meta Parquet snapshots, never the SQLite ledger. The front end loads Replay's match list once (`FP.loadIndex` caches `FP.indexData`) and match data once per key (`FP.loadMatch`), so new data needs a page reload. Live CAN added a server-sent-event stream (ADR-0016), one long-lived connection per open Live CAN view.

The ADRs that apply: ADR-0013 / D7 (one local, read-only app), ADR-0017 (Setup writes and actions; unchanged here), D9 (per-user services; the macOS gap is #111). This change keeps all of them. D1–D11 are unchanged.

## Goals / Non-Goals

**Goals:**
- Writers stay simple: one function to append an event, used the same way from every step.
- `serve` stays read-only, and works with no journal (an old lake, or a lake only touched by a version without this change).
- The journal is the only new shared state between processes.

**Non-Goals:**
- Replacing `acquire-status.json` or the ledger. The journal records activity; the ledger stays the truth about a file's stage.
- A history of every import forever. The journal is bounded (5 MB plus 3 parts); the audit view in #19 reads the meta snapshots for the full picture.

## Decisions

**D-a. One append-only JSON Lines file in `meta/`, guarded by a lock.** Writers open `meta/activity.jsonl` in append mode, take an OS lock on `meta/activity.lock` (the same `fcntl.flock` / `msvcrt.locking` helpers as `AcquireLock`, but blocking with a 2 s timeout), write one line with one `write()` call, and close. Rotation happens under the same lock: a writer that finds the file over 5 MB renames `.2` → `.3`, `.1` → `.2`, the file → `.1`, dropping the old `.3`.
- *Alternative: one file per process run.* No lock is needed, but an event-day watch makes four files per cycle with work (acquire, ingest, derive, report), and `serve` would list a growing directory every poll. Rejected.
- *Alternative: a table in the SQLite ledger.* ADR-0013 keeps the app off the ledger, and a locked ledger during ingest would stall the app. Rejected.
- *Alternative: rely on `O_APPEND` atomicity without a lock.* Works for short lines on POSIX local disks but not on Windows, where append is emulated. Rejected.

**D-b. Steps are linked through the environment.** A writer reads `FLASHPOINT_ACTIVITY_PARENT` and `FLASHPOINT_ACTIVITY_TRIGGER` when its run starts, and sets them to its own run id and trigger for every subprocess it starts. The acquire cycle sets trigger `acquire`, `serve`'s robot-file rebuild sets `setup`, and a step with neither variable is a `manual` root. Run ids are `<UTC yyyymmddThhmmss>-<6 hex>` (the format `Ingestor.run_id` already uses, plus a random suffix so two processes started in the same second differ).
- *Alternative: pass `--activity-parent` flags.* More surface on the CLI for something users should never type. Rejected.

**D-c. `alive` events, not file times, show a run is alive.** A daemon thread in each writer appends `alive` for its run when 15 s pass without another event from it. The reader marks an import interrupted when its root has no `run-end` and none of its runs wrote an event in the last 60 s, judged from the events' `at` times against the reader's clock (amended in apply: the reader can't have watched a run it first reads cold, such as yesterday's killed ingest, so a monotonic "since I last saw it" clock doesn't work). A file's modification time can't say which run is alive. An `alive` line every 15 s costs at most 4 lines a minute per running step. A CLI run also catches SIGTERM (SIGBREAK on Windows) to write `run-end` `stopped` before the signal's usual effect; the acquire watch keeps its own signal handling and ends its cycle's run itself.

**D-d. The browser polls; no new event stream.** `GET /api/activity` every 2 s while visible and every 15 s while hidden. Imports take tens of seconds to minutes, so 2 s is enough. An event stream per tab would hold one server thread and one of the browser's 6 HTTP/1.1 connections per host for each open tab, on top of Live CAN's stream: four tabs with Live CAN open would stall the app. Issue #23 suggested reusing the Live CAN stream; this decision replaces that.

**D-e. `serve` tails the journal incrementally.** An `ActivityReader` remembers each part's size and identity (inode or creation time and size), reads only new bytes up to the last newline, and folds events into an in-memory model of runs grouped by root. A rotation (the current file shrinks or its identity changes) re-reads all parts. The model keeps the 200 newest roots. The response is built from the model on request. A cold read of 5 MB (about 25 000 lines) parses in about 100 ms; a warm poll reads a few lines.

**D-f. Watch running, from data the watch already writes.** Running means `acquire-status.json`'s `last_cycle` is within max(3 × poll interval, 2 min), or an `acquire` run is open and alive. `serve` doesn't test the watch's lock: taking `acquire.lock` even briefly could make a watch that starts at that moment exit with "another acquire is running". "Watch stopped" needs a cycle in the last 24 hours, so a one-off `acquire` from last month doesn't warn forever.

**D-g. Machine checks reuse Setup's.** The owlet warning reuses the `owlet:*` check from `setup/checks.py` (no download), and the lake disk check is `shutil.disk_usage(lake.root)`. Both are cached for 60 s and re-run when an import ends. The thresholds (5 GB warning, 1 GB problem) are constants: an event is about 12 matches × 4 files × 30–80 MB of raw logs, plus derived data, so 5 GB leaves room for about one more event.

**D-h. Notices and refresh are driven by finished imports.** The browser keeps the ids of imports it has seen finish. On load it records every finished import as seen without a notice. On each poll, a newly finished import produces a notice (by the rule in the spec) and refresh signals: Replay re-reads `matches.js` (clearing `FP.indexData`) when the import wrote Replay data, and drops the cached match payload for each rewritten key, reloading the open one in place. History, Anomalies, badges and Setup refresh when the import has `derived: true`. Each view registers an optional `refresh()` with the shell, and the shell calls it.

**D-i. Desktop notifications use the import id as the tag.** `new Notification(text, { tag: importId })`: a browser shows one notification per tag, so two tabs sending the same import's notification show it once. Only secure contexts may notify, and `http://127.0.0.1` and `localhost` count; a pit-network address does not, so the setting explains that. The on/off choice is in `localStorage` (wrapped in try/catch; it falls back to off).

**D-k. The journal is lake data, so the backup carries it.** `acquire/backup.py`'s `snapshot_meta` copies the SQLite image, `meta/*.parquet` and the status file; it would miss the journal. It gains a step that takes the journal lock and copies `activity*.jsonl`. `restore` already moves every file in the snapshot into `meta/` (dropping only the status file), so restore needs no change, only a test. The journal is small (at most about 20 MB with its parts), so it adds little to a backup.

**D-j. Files.** `src/flashpoint/activity.py` holds the writer (`Run`: `start`, `event`, `note`, `end`, the `alive` thread, rotation), the environment linking (`child_env`, `trigger_env`), and the reader (`ActivityReader`). `src/flashpoint/web/activity.py` holds `ActivityService` (the reader plus the watch status and the machine checks), and `web/server.py` adds `GET /api/activity`. `shell.js` adds the indicator, panel, notices, polling and the `refresh()` hook; `shell.css` styles them with the existing tokens.

## Risks / Trade-offs

- [A slow disk makes the lock wait] → The 2 s timeout, then a warning and the import goes on without that line (spec: journal writes never fail an import).
- [Clock changes on the laptop] → Order comes from the file, not `at`. Interrupted-run detection compares `at` with the clock, so a clock jumped forward by over a minute can show a running import as interrupted until its next `alive` (15 s).
- [A run killed between `run-start` and its first event looks busy for up to 60 s] → Accepted; the indicator then says "Import interrupted".
- [Replay reloading under the user's cursor] → Only the open match reloads, and only when its own data changed; the cursor, zoom and tracks are restored, and a notice says why.
- [The owlet check hashes a large binary] → Cached for 60 s and keyed on the binary's modification time.
- [Budget] → No full logs are read. A journal write is one locked append (under 1 ms). A warm poll is under 5 ms; the 200 ms cold-read limit is tested on a generated 5 MB journal. Memory in `serve`: at most 200 roots of summaries, under 1 MB.

## Migration Plan

Nothing to migrate: a lake without a journal gets one on its first import, and the app shows "No imports yet" until then. Older Flashpoint versions ignore the file. Rollback is reverting the PR; the journal files can stay or be deleted.
