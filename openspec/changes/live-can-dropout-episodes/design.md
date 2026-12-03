## Context

The live detector (`live/detector.py`) runs once per NetworkTables update the server reads: robot code flushes about every 100 ms, and the service polls every 20 ms. Per device it sees only the running `Dropouts` total (robot loops with a stale signal, counted at the plain 2.5× rule) and `MaxAgeMs`, the oldest that signal got since the previous update. It has no frame counts and no loop period. `can-dropout-window` (#66, merged in #143) adds a per-bus minimum dropout length on `[[bus]]`. The bus-wide check counts every rise. The window then drops isolated rises under it, and a bus-wide group in which every rise is under it records nothing. This change works only on what that leaves: recorded isolated dropouts and recorded bus-wide dropouts.

Robot files are read once, when `serve` starts (`web/server.py` builds `load_resolver(config_dir)`). A `_Connection` (and its `Detector`) is created each time the live connection opens, and the detector calls the resolver once per published project.

The ADRs that apply: ADR-0016 (one subscribe-only connection; detection in tested Python; group by received update) and ADR-0013 / D7 (one local app). This change keeps both and doesn't touch D1–D11.

## Goals / Non-Goals

**Goals:**
- Episodes and stats that need nothing new from robot code (contract version 1).
- All judgement in the Python detector. The view only renders.
- Episode timings that are deterministic under test: every rule takes the update's `at` time, never the wall clock.

**Non-Goals:**
- Making the existing per-update dropout grouping more precise (a dropout spanning two updates still counts twice, as the reference already says).
- A persistent episode history. Episodes live and die with the connection, like device totals.

## Decisions

**D-a. Share of time from `MaxAgeMs`, capped at the update interval.** A dropout update adds `min(MaxAgeMs, at − previous update's at)` of silent time. A stall spanning several updates is then counted once per interval, not once per update on top of a growing age.
- *Alternative: share of updates with a dropout.* Rejected. ntcore drops unchanged values, so updates aren't a steady clock, and the denominator would drift.
- *Alternative: dropout loops × an assumed 20 ms loop period.* Rejected. It needs the loop period, which isn't in the contract, and an overrun loop would make it wrong.
- What it costs: `MaxAgeMs` includes the signal's normal age (a few ms), so silent time is slightly high. At a 5 s window that error is under 1 %.

**D-b. Two levels, one gate.** Both levels need at least N dropout updates in the window, and sustained adds the share. One long stall (a single update reporting 2 s) stays one dropout event with a 2000 ms age. That is visible and accurate. Calling it "sustained" would claim a pattern that isn't there. The share's span is the shorter of the window and the time since the device's baseline. A device that drops from its first updates on is therefore sustained at once, which is true.

**D-c. Hysteresis: an episode ends one full quiet window after its last dropout.** Ending it as soon as the count falls below N would make a device dropping every 2 s flap between open and closed. An episode that reached sustained stays sustained until it ends, so the log reads start, escalate, end, never a downgrade.

**D-d. Dropouts inside an episode fold into it.** The log keeps the first N−1 dropouts as plain events and replaces the Nth with the episode's start. After that the episode only reports escalation and its end. Device totals keep counting every dropout. This keeps the 500-line browser log useful during a sustained fault (about 10 lines per second otherwise).
- *Alternative: keep every event and collapse runs in the browser.* Rejected. It moves judgement into JavaScript and doesn't shrink the stream.

**D-e. Bus episodes run the same rule on bus-wide updates.** A bus dropout update is a *recorded* bus-wide dropout: a group whose rises were all under the window isn't one, for the bus or its devices. Device episodes count isolated dropouts only. Because #66 decides bus-wide first, jitter on siblings in the same update can turn a device's real dropout into a bus-wide one; it then counts towards the bus's episode, not the device's. A bus-wide dropout stays charged to the bus, as `can-health`'s sibling rule does. A failing CANivore cable shows as BUS SUSTAINED, not as 13 device episodes.

**D-f. Severity ladder and highlighting.** DROPPED moves from the fault colour to warn, and INTERMITTENT and SUSTAINED use fault. Cards in an open episode get a highlight class (`.mech--episode`, a fault-coloured outline). Cards that have dropped since connecting get a `data-dropped-since` attribute and a hot dropout total. Cards don't move: re-sorting the grid during a shake test would move the card the crew is watching.

**D-g. Thresholds live on `Bus` beside `dropout_window_ms`.** Three optional pydantic fields with range validation. The defaults (5 s, 3, 20 %) are constants in `semantics/robot_config.py`, which the guide's drift test reads. `RobotSlots` hands the detector a per-bus `Thresholds` (window, count, percent, plus #66's dropout window) by robot-code bus name. A live bus with no `[[bus]]` entry gets the defaults.

**D-h. Robot files are read when the connection opens, not when `serve` starts.** `load_resolver` returns a resolver that loads `robots/` on each call. The detector calls it once per project per connection, so an edit takes effect on the next connection, and the cost is one small TOML parse per connection. #66 merged with the guide saying "restart `serve` after an edit" (robots.md, "The dropout window"). This decision makes that unnecessary, so task 6.4 rewrites that sentence.

**D-i. Per-device state.** A deque of `(at, silent_s, age_ms)` for the dropout updates in the window, pruned on each update, plus the open episode's running totals and `worst_age_ms`, `last_dropout_at`, `silent_total_s` and `first_at` since connecting. The `view()` JSON gains `share_window`, `share_total`, `worst_age_ms`, `last_dropout_s` (seconds ago), `dropped_since_connect` and `episode` (null, or the level). Event JSON gains the kinds `episode-start`, `episode-escalate` and `episode-end`, with `level`, `dropout_updates`, `share` (0–1), `max_age_ms` and `duration_s`.

**D-j. Docs and media.** The fake robot's `shake` scenario gains a seeded phase: after the lone dropouts it runs an intermittent device (3 dropouts about 1 s apart), then a sustained device (dropouts in every step for about 6 s: 3 s at 80–150 ms, which opens an intermittent episode, then 3 s at 300–500 ms). At `LIVE_PERIOD_S` 0.5, that crosses 20 % of a 5 s window and escalates. (Amended in apply: 3 s at 80–150 ms alone is about 14 %, under the threshold.) `docs-media.py` gets a step `live-can-episode` that waits for `.mech[data-state='sustained']`. The manifest gets a screenshot `live-can-episode`. `live-can` and `flow-live-can` keep their ids and are re-captured. The docs drift test checks every `STATES` key and event kind in `live-can.js` against the reference page.

## Risks / Trade-offs

- [The defaults are guesses until a pit check] → They're per bus in the robot file, and task 7.3 [HUMAN] tunes them on the robot. The guide marks them provisional.
- [Folded dropouts lose their individual marks] → The start and end events carry the mark, and an episode usually belongs to one wiggle. The guide says to set the mark before wiggling.
- [The DROPPED colour change surprises people who know the old view] → It's documented in the reference. The view is still marked experimental.
- [Spec conflicts] → "Live events" here is #66's merged version (re-synced 2026-12-02) plus the fold rule, so this archives after `can-dropout-window`. `live-can-bus-logs` (#67) also modifies "Live CAN view", so whichever archives second re-syncs it by hand.
- [Budget] → No full logs are touched. The per-update cost is O(devices + dropout updates in the window), under 1 ms for 30 devices. Memory is bounded by the window: at most 60 s ÷ 20 ms = 3000 entries per device, about 100 KB in the worst case.

## Migration Plan

Nothing to migrate. Robot files without the new keys behave as the defaults say. Rollback means reverting the PR; a robot file that already uses the keys must drop them, or the old version rejects them as unknown.
