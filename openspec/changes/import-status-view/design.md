## Context

Everything the audit needs already sits in the lake's meta Parquet snapshots, which the ledger exports after every ingest and derive: `files` (stage, reason, warnings, first seen), `aliases` (original paths), `pulls` (acquire's pull ledger: source, path, status), `logs` (anchor source, truncated bytes, orphan records), `hoot_logs` (bus, read status, integrity), `sessions` (match key, robot, kind), `session_hoots` (alignment method and confidence), `match_phases` (framing source: `hoot-robot-mode`, `ds` or `none`), `unmapped_devices` and `missing_signals`. History already queries these through DuckDB views (`views/queries.py`), within ADR-0013's rule that the app never reads the SQLite ledger. `live-import-updates` (#23) adds the activity journal and its reader in `serve`. As #23 shipped (34e9ec8), a pull that fails is either `retry` (ledger status `pending`: the next cycle tries it again; a `FRC_TBD_` log the robot renames mid-copy stays `pending` for good) or `failed` (given up after three copies, never retried). Only `failed` is a problem there, and the import panel lists given-up pulls as failed files. This change follows both rules, so the panel and the Imports view never disagree.

Measured on the team's lake (2026-12-05): 42 of 184 files carry `incomplete-read` (tails lost at power-off), 5 `short-coverage`, 17 sessions have unmapped devices, and `missing_signals` holds 831 rows. A check that turns each of these into a warning would paint most rows yellow, so the levels below are chosen to keep warnings rare.

The ADRs that apply: ADR-0013 / D7 (one local, read-only app; a new view is one file plus a registration), D8 (AdvantageScope for deep dives, via the guarded launch of ADR-0014), D11 (serial identity; logs with no inventory use legacy epochs). This change keeps all of them.

## Goals / Non-Goals

**Goals:**
- One query module that answers the audit from snapshots and robot files, testable without a browser.
- Levels that match what a student should act on: `problem` means data is missing or unusable, `warning` means look at it, `info` means expected and harmless.

**Non-Goals:**
- Caching audit results on disk. The snapshots are small; the queries run on request.
- Editing robot files from the audit. It links to Setup, which already does that (ADR-0017).

## Decisions

**D-a. A new `views/audit.py`, beside `views/queries.py`.** It opens the same kind of DuckDB connection over the meta snapshots and adds per-check queries, each returning `(match_key, group, check, level, detail)` rows. The route layer folds them into rows per match and lights per group. Robot files come from the same resolver derive uses, read per request (as Live CAN does since #125), so a saved robot file shows at once.
- *Alternative: compute the audit in derive and store it as a snapshot.* Faster to serve, but every rule change would need a re-derive, and a robot-file save would show stale lights until then. Rejected.

**D-b. Levels.** As in the spec. Checked against the team lake on 2026-12-16 (task 1.2): as first drafted, 13 of GACMP's 18 sessions were `warning` or worse, and 11 of those 13 came from one check, unmapped devices, which came down to 2 TalonFXs (one on the CANivore in 12 sessions, one on the rio in 5). Josh chose (1) unmapped devices as one `warning` per robot in the event header and `info` on each row, since it is one cause with one fix in Setup; and (2) one row per match key when sessions share it (GACMP E10 has the wpilog session and an unaligned hoot-only one), checks run on the wpilog session and each extra session a Logs `warning`, not a false "no wpilog" `problem`. With both, the four events count GACMP 17 matches: 15 info, 1 warning, 1 problem; GADAL 6: 4/1/1; GASUW 10: 8/2/0; JOHNSON 10: 9/0/1 (info/warning/problem; no match is `ok`, because 60 of 64 wpilogs have no CAN inventory and every match has missing declared signals, both `info`). `incomplete-read`, truncated wpilog bytes, orphan records, no CAN inventory, missing declared signals and DS framing are `info`. A missing wpilog and a quarantined file are `problem`. Everything else that fails is `warning`, including a given-up pull: when it was the wpilog, the Logs light already carries the `problem`, and the pull check says why. A file that failed to ingest is retried by the next ingest; a given-up pull is not retried by anything, so its fix is a copy by hand. The level of a quarantine's fix hint follows the reason kind table that `ingest-retry-and-refresh` added (file errors vs machine errors), so "run `flashpoint rebuild --quarantined`" is offered only where a retry can help.

**D-c. Matching an unattached file to a match by its name.** Quarantined and failed files never reach bronze, so they have no session. Their original names (from `aliases`) are parsed with the patterns match identity already uses for filenames (`FRC_yyyyMMdd_HHmmss_EVENT_{P|Q|E}n` and hoot names `EVENT_{P|Q|E}n_…`). The event code is mapped to the event key's suffix in the lake (`GACMP` → `2026gacmp`) using the file's season from its name date. A name that matches no event in the lake goes to "Not in any match". Given-up pulls (pull ledger status `failed`) are matched the same way, by the file name of their remote path; `pending` pulls are ignored. A given-up pull stops counting once a file with the same file name is in `aliases` (copied by hand or from a stick), since a hash is never recorded for a pull that failed.

**D-d. Missing matches need the team's schedule.** A team plays about 12 of 80 qualification matches, so gaps between its Q numbers say nothing. The only offline evidence of a missing match is partial (a hoot with no wpilog, a pull that never landed), which the other checks cover. With a schedule, a played qualification match with no session is a real finding. Josh chose (2026-12-05) an optional The Blue Alliance fetch over dropping the check or using Statbotics (no key, but a third party that may not stay free).
- *Alternative: gaps in the Q sequence.* Drafted first, rejected: about 60 false rows per event.
- *Alternative: a schedule typed in by the user.* Nobody will do it at an event.

**D-d2. Derive fetches and caches; the app only reads.** After a successful derive, a new `src/flashpoint/meta/schedule.py` runs `GET /api/v3/team/frc{team}/event/{event_key}/matches/simple` with `X-TBA-Auth-Key`, using `urllib.request` with a 5 s timeout (no new dependency), for each event in the lake in the current season (the newest season the lake has match sessions for; not the newest season file, because the bundled defaults carry next season's file, `2027.toml`, before its first event: decided with Josh 2026-12-16). It writes `meta/schedule-{event_key}.json` (flat files, not a folder, because `restore` moves each snapshot entry into `meta/` with a rename, which can't replace a non-empty folder): fetch time, and the team's `qm` matches with `match_number` and whether `actual_time` is set. It refetches only when the cache is over an hour old and a scheduled match is unplayed. Event keys in the lake already use TBA's form (`2026gacmp`; 05-target-architecture's data model calls `match_key` the TBA key). A failed fetch prints one line and keeps the cache. The schedules are lake data: `snapshot_meta` copies `schedule-*.json` beside the journal (as `live-import-updates` D-k does), and `restore` needs no change. The architecture diagram's "TBA -.optional enrich.-> ING" edge lands here, after derive rather than in ingest, so ingest stays offline.
- *Alternative: fetch in `serve`.* Breaks ADR-0013's read-only app (a cache write), and a slow request would stall a page. Rejected.
- *Alternative: a `flashpoint schedule` command only.* Students would forget to run it. Derive runs after every import anyway. A manual command can come later if asked for.
- Budget: one request per unfinished event per hour, at most 5 s each when offline. On a laptop with no network, a DNS failure returns at once in practice; the 5 s cap holds for a captive portal.

**D-e. Expected buses.** The hoot buses of the robot file's slots: `rio`, and each CANivore (a slot's bus resolves to a hoot bus through the robot file's `[[bus]]` entries, as in derive). A match is checked against the robot its session resolved to. A session with no robot gets only "has at least one hoot".

**D-f. Arrival from two sources.** A file's arrival is the pull ledger's row for its hash when there is one (`robot` with host, `volume` with the label recorded by the journal's `pull-start`, or the volume id when the journal has no label), else the activity journal's `file` event with trigger `manual`, else "arrival not recorded".

**D-g. API.** `GET /api/imports/activity?offset=&limit=&problems=` (from the #23 reader; each import's files include its given-up pulls as the served state's recent imports do, and `problems` keeps every outcome but `ok`, interrupted included), `GET /api/imports/audit?season=&robot=&event=` (rows, lights, counts and the two groups), and `GET /api/imports/match/<key>` (Replay's import panel). Filters use the shared filter parsing in `web/api.py`.

**D-h. Front end.** `web/static/views/imports.js` registers the view with `needsApi`, so the static export leaves it out. Replay's import light and panel are added to `views/replay.js` behind `FP.mode.static === false`. The view opens one import from `#imports?import=<id>`; the import panel in `shell.js` gains that link and one to the view (the `import-notices` delta). Lights use the existing level tokens (`--ok`, `--info`, `--warn`, `--fault`) with text labels.

## Risks / Trade-offs

- [Event-code mapping guesses wrong (two events with the same code in one season)] → The file goes to "Not in any match" rather than to a wrong match; the test covers a name with an unknown event.
- [The schedule is stale or wrong (a replayed match, a late schedule change)] → Missing rows only for matches TBA reports as played, and the row says the evidence is The Blue Alliance's schedule, with the fetch time.
- [The read key leaks through the config view or the pit network] → The key is shown as "set" or "not set" in Setup, `doctor` and the API, and is never logged. It is a read-only key for public data, so a leak costs little, but it is still the team's.
- [A new network call surprises teams] → `privacy.md` lists it (what is sent: team number, event key, read key; to `www.thebluealliance.com`), and nothing is sent without a key.
- [Levels tuned on one team's lake] → The level table lives in one place in `views/audit.py` with a test per check; the reference page lists it, so outside teams can report noise.
- [Budget] → No raw logs or silver data are read. The snapshots for a season are a few MB; one event's audit is about 15 queries over them, measured under 100 ms on the team lake. The 300-match synthetic lake test guards the 2 s limit.

## Migration Plan

Nothing to migrate. Old lakes show the audit with "arrival not recorded" and an empty activity list. Rollback is reverting the PR.
