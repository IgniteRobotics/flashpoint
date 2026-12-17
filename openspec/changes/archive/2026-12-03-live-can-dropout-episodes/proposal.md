## Why

Live CAN treats every dropout the same way. One stale loop and a harness that drops a device a quarter of the time both show as a DROPPED card for 5 seconds and one log line per update. In a shake test the pit crew has to count lines to tell a loose connector from noise, a device that keeps dropping fills the 500-line log in minutes, and the cards show only a total. (Issue #125.)

This follows Live CAN health (docs/rewrite/06-roadmap.md, a follow-up to P4 and CAN health). It builds on `can-dropout-window` (#66, merged in #143), which filters out jitter first.

## What Changes

- **Dropout episodes.** Over a rolling window per device (default 5 s):
  - **INTERMITTENT**: at least N separate dropouts in the window (default 3);
  - **SUSTAINED**: that, plus the device silent for at least X % of the window (default 20 %).

  A lone dropout stays a plain dropout. Bus-wide dropouts go through the same rule per bus.
- **Share of time dropped.** Live has no frame counts, so "%" is silent time: each dropout update adds its `MaxAgeMs`, capped at the time since the previous update. The robot side doesn't change.
- **Events.** An episode logs one line when it starts, one when it becomes sustained, and one when it ends (duration, dropouts, share, worst age). Dropouts inside an open episode fold into it.
- **Cards.** New INTERMITTENT and SUSTAINED states, and DROPPED moves to the warn colour (DROPPED < INTERMITTENT < SUSTAINED). Cards in an episode are highlighted. Each card shows its share of time dropped (now and since connecting), its worst age and its last dropout. A device that has dropped since connecting stays marked. Bus panels gain episode pills and a share.
- **Thresholds per bus in the robot file.** Optional `[[bus]]` keys `episode_window_s`, `intermittent_dropouts` and `sustained_percent`. Live CAN reads robot files each time its connection opens, so an edit applies without restarting `serve`. Today they're read once at startup, so #66's guide says to restart `serve`; this change replaces that advice.
- **Docs and screenshots.** Updated: the Live CAN view reference, the how-to ("Reading a shake test"), and the robot-file reference. A new sustained-episode screenshot, and the Live CAN screenshot and animation re-captured. The fake robot's `shake` scenario gains an intermittent and a sustained device.

## Non-goals

- A true "% of frames lost". That needs frame counts from robot code (contract version 2), and robot-side changes are post-MVP (#68).
- After-match CAN health (derive, Replay, History). A follow-up issue covers it.
- Changing what a dropout is. That belongs to #66 and the robot's 2.5× rule.
- Thresholds set in the view or per device.
- Any write to the lake, ledger or configuration from the live service.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `live-can-health`: a new "Dropout episodes" requirement. "Live events" (#66's version) folds dropouts into open episodes, and "Live CAN view" gets the states, highlighting, stats and the reference's screenshot.
- `robot-config`: buses gain optional episode thresholds, checked on load and read per live connection.

## Impact

- `live/detector.py`, `live/slots.py`, `live/fake_robot.py`; `semantics/robot_config.py`.
- `web/static/views/live-can.js`, `shell.css`.
- `docs/guide/reference/views/live-can.md`, `docs/guide/how-to/live-can-health.md`, `docs/guide/reference/config/robots.md`, `docs/media-manifest.toml`, `tools/docs-media.py`.
- No contract, lake schema or robot-code change.
- Archives after `can-dropout-window` (#66, merged). `live-can-bus-logs` (#67) also modifies "Live CAN view", so whichever archives second re-syncs it.
- Pitfalls: fixes none. It keeps #14/#38 avoided: windows use server receive time, never robot timestamps.
