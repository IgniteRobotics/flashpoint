## 1. Before starting

- [x] 1.1 Confirm `can-dropout-window` (#66) is merged into `development` (or at least its implementation is on this branch's base), then rebase `feature/125-live-can-dropout-episodes` onto `development`; verify `git log` shows #66's implementation below this branch and `openspec validate live-can-dropout-episodes --strict` passes
  Done 2026-12-02: #66 merged as #143 (35b770f); branch rebased onto it (78af0bc).
- [x] 1.2 Re-copy #66's final "Live events" text into this change's MODIFIED "Live events" block if #66 changed it during apply, keeping only the fold sentence and the "Dropouts fold into an open episode" scenario as this change's additions; verify with a diff against `openspec/specs/live-can-health/spec.md` (or #66's delta if not yet archived)
  Done 2026-12-02: the dropout bullet now has the merged bus-wide-first wording; "Dropout episodes" counts only recorded bus-wide dropouts, plus the scenario "Whole-bus jitter opens no bus episode".
- [x] 1.3 File a follow-up issue "After-match CAN health: % frames lost and dropout episodes" (Replay/History, from hoot frame counts), labelled `enhancement`, linked from #125; verify the issue exists and is linked
  Done 2026-12-02: #144, labelled `enhancement`, linked from #125 in a comment.

## 2. Episode thresholds in the robot file

- [x] 2.1 Test first: add robot-config tests for "Defaults", "One threshold set" and "Bad threshold" (each of `sustained_percent = 150`, `0`, `episode_window_s = 0`, `61`, `intermittent_dropouts = 1`, `1.5`, a string), checking the error names the file, bus and key; verify they fail
- [x] 2.2 Add `episode_window_s`, `intermittent_dropouts` and `sustained_percent` to `Bus` in `semantics/robot_config.py`, with the default constants (design D-g); verify 2.1 passes and the "Valid 2026 configuration" test still passes
- [x] 2.3 Test first: a slots test that `RobotSlots` returns per-bus thresholds by robot-code bus name (with #66's dropout window), and defaults for a bus with no `[[bus]]` entry; then implement in `live/slots.py`; verify the test passes

## 3. Robot files read per connection

- [x] 3.1 Test first: a service test for "Edit applies on the next connection" (write a robot file, open and close a live connection against the fake robot, edit the file, open again, check the detector's thresholds), and one that an unreadable robot file on reconnect maps nothing without stopping the service; verify they fail
- [x] 3.2 Make `load_resolver` read `robots/` on each call (design D-h), leaving `serve` startup unchanged; verify 3.1 passes and `pytest tests/live tests/web/test_live_api.py` passes

## 4. Episodes in the detector

- [x] 4.1 Test first: detector tests with explicit `at` times for every "Dropout episodes" scenario (lone dropout, intermittent, intermittent becomes sustained, episode ends, just connected and already dropping, thresholds from the robot file, jitter under the dropout window, whole-bus jitter opens no bus episode, missing age, bus episode, restart during an episode) and for "Dropouts fold into an open episode"; verify they fail
- [x] 4.2 Add the per-device and per-bus windows, silent time (design D-a), and opening, escalating and ending episodes (D-b, D-c) to `live/detector.py`, emitting `episode-start`, `episode-escalate` and `episode-end` events (D-i); verify the episode tests from 4.1 pass
- [x] 4.3 Fold dropouts and bus-wide dropouts into open episodes (D-d, D-e), keeping device totals; verify the fold test and every existing `tests/live` test pass (`test_detector.py`, `test_service.py`, `test_lake_unchanged.py`)
- [x] 4.4 Add the view stats to `Detector.view()` (`share_window`, `share_total`, `worst_age_ms`, `last_dropout_s`, `dropped_since_connect`, `episode`; for buses `share_window` and `episode`) and the new state order (disconnected, sustained, intermittent, dropped, rebooted, faulted, ok/unmapped); add view-JSON tests for each; verify they pass and a 30-device update stays under 1 ms in a quick timing test

## 5. Live CAN view

- [x] 5.1 Test first (browser marker): in `tests/web/test_browser_live.py`, add "Sustained device highlighted", "Lone dropout is a warning", "Earlier dropout stays marked" and "Episode lines in the log" against the fake robot; verify they fail
- [x] 5.2 In `web/static/views/live-can.js` and `shell.css`, add the SUSTAINED and INTERMITTENT states, move DROPPED to warn, add the `.mech--episode` highlight and the `data-dropped-since` mark, the card stats (share now, share since connecting, worst age, last dropout), the bus episode pills and share, and the episode event lines (D-f); verify 5.1 passes, the existing live browser tests pass, and `pre-commit run --all-files` (biome) is clean
- [x] 5.3 Check the layout at 1280 px and at phone width with 13 DriveTrain cards: no card overflow, no header wrap; verify with a browser screenshot attached to the PR
  Checked 2026-12-02 (13 DriveTrain cards, 1280 px and 390 px: no card overflow, no page scroll, bus title rows don't wrap); screenshots attached to PR #145 on 2026-12-03.

## 6. Fake robot, docs and screenshots

- [x] 6.1 Test first: a fake-robot test that the seeded `shake` scenario, at `LIVE_PERIOD_S` and `LIVE_SEED`, produces at least one lone dropout, one intermittent episode and one sustained episode within 60 s (detector driven directly); then add the episode phases to `_shake` (design D-j); verify the test passes
- [x] 6.2 Update `docs/guide/reference/views/live-can.md`: the new states and their colours, highlighting and the dropped-since mark, the card stats and what "share of time dropped" means (from `MaxAgeMs`, not frames), the bus pills, the episode events, the thresholds and their defaults (marked provisional), and the new screenshot; remove the line that says DROPPED uses the fault colour; verify `pytest tests/test_docs.py tests/test_docs_links.py` passes
- [x] 6.3 Update `docs/guide/how-to/live-can-health.md`: a "Reading a shake test" section (lone dropout vs intermittent vs sustained, set the mark before wiggling, what to do next for each), and how to tune the thresholds in the robot file (applies on the next connection); verify `pytest tests/test_docs_how_to.py` passes
- [x] 6.4 Update `docs/guide/reference/config/robots.md`'s `[[bus]]` table with `episode_window_s`, `intermittent_dropouts` and `sustained_percent` (with #66's `dropout_window_ms`), plus their ranges and defaults, and in "The dropout window" replace "restart `serve` after an edit" with: Live CAN reads robot files each time its connection opens, so an edit applies once every Live CAN view has been closed for about 30 seconds (design D-h); verify `pytest tests/test_docs_config_reference.py` passes and no page under `docs/guide/` still says to restart `serve` for a robot-file edit
- [x] 6.5 Test first: a docs drift test that every `STATES` key and episode event kind in `live-can.js` appears in the Live CAN view reference ("Reference matches the view"), and the threshold defaults in the guide match the code constants; verify it fails before 6.2–6.4 and passes after
- [x] 6.6 Add the `live-can-episode` screenshot to `docs/media-manifest.toml` (alt "Live CAN view: a device in a sustained dropout episode, highlighted, with its share of time dropped") and the `live-can-episode` step to `tools/docs-media.py`, waiting for `.mech[data-state='sustained']`; update the `live-can` alt text to name episodes; verify `pytest tests/tools/test_docs_media.py` passes and `docs-media.py placeholders` writes the new file
- [x] 6.7 Run `tools/docs-media.py capture` locally (with `env -u NODE_OPTIONS`) and check `live-can.png`, `live-can-episode.png` and `flow-live-can` show lone, intermittent and sustained cards and episode lines; verify by viewing the images, attaching them to the PR, and checking the animation stays within 20 s and 3 MB
  Captured 2026-12-02: 16 of 16; live-can.png shows lone + INTERMITTENT + EPISODE line, live-can-episode.png SUSTAINED + EPISODE/NOW SUSTAINED/EPISODE END lines, flow-live-can 7.6 s, GIF 2.4 MB. The shake step now holds the first dropout when paced (the flow measured 5.9 s of the 6 s minimum). Images attached to PR #145 on 2026-12-03.
- [x] 6.8 Build the docs site strictly and run `docs-media.py check-site`; verify both pass

## 7. Wrap-up

- [x] 7.1 Update `docs/rewrite/06-roadmap.md`'s Live CAN health section with one line on dropout episodes and the per-bus thresholds (and D-h, robot files read per connection); verify `pytest tests/test_docs.py` still passes
- [x] 7.2 Run the full suite (`PYENV_VERSION=flashpoint poetry run pytest`, then `-m browser`), `ruff check .`, `ruff format --check`, `mypy src tests tools` and `openspec validate live-can-dropout-episodes --strict`; verify all pass
  Done 2026-12-02: 2159 passed + 3 skipped (default), 280 passed (browser), 126 passed + 3 skipped (corpus); ruff, ruff format, mypy src tests tools, openspec validate --strict clean.
- [x] 7.3 [HUMAN] At the pit, with Robot-2026 publishing and #66's DriveTrain window set: a disabled, untouched minute shows no episode; wiggling one harness gives INTERMITTENT, then SUSTAINED when held loose; the card stats look believable. Tune the defaults in the robot file if needed and record the values and findings on #125
  - ✓ 2026-12-09 (Josh, at the robot) on the defaults (episode_window_s 5.0, intermittent_dropouts 3, sustained_percent 20.0; DriveTrain dropout_window_ms 35): quiet untouched minute, INTERMITTENT then SUSTAINED on a wiggle, believable stats. Recorded on #125
  Open at archive (2026-12-03): tracked on #13, "At the robot".
