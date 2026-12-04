## Why

LIVE CAN has a single event log for every bus. In the 2026-11-14 pit session, the rio and the CANivore produced bursts within the same seconds, and the mixed log made it hard to see which bus a run of events belonged to during a shake test. Dropout episodes (#125) make the log more useful, but a bus episode on the CANivore and a device episode on the rio still interleave in one column. (Issue #67.)

## What Changes

- **One event log per bus, beside its devices.** Each bus section becomes two columns: the bus's counts and device grid on the left, its own event log on the right. On a narrow screen, each bus's log sits above its cards. (Today one shared log sits beside all the buses, and comes first on a phone.)
- **Every event goes to its bus's log:**
  - dropouts, disconnects and reconnects, reboots and faults;
  - the bus's own events: bus-wide dropouts, bus errors and bus episodes;
  - device episode start, escalation and end lines.
- **A robot code restart belongs to no bus,** so it appears in every bus's log.
- **Each log keeps at most 500 events,** counted per bus.
- **Marks work as before:** a mark is attached to every event that follows, on every bus.
- **Docs:** the Live CAN view reference and the how-to describe the per-bus logs, and the three Live CAN screenshots and animation are re-captured.
- **Unchanged:** the service, the event stream, the detector and the robot-side contract. Events already carry their bus.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `live-can-health`: "Live CAN view" shows one event log per bus, beside that bus's devices, instead of one shared log. Based on the version archived by `live-can-dropout-episodes` (#125).

## Impact

- `web/static/views/live-can.js` and `web/static/shell.css`: each bus section gets its own log and a two-column layout, and the 500-event cap applies per bus.
- `tests/web/test_browser_live.py`: tests for the event log, marks, reload, keyboard focus and episode lines move to per-bus logs.
- `tools/docs-media.py`: the Live CAN steps and their ready selectors, if they name the single log.
- `docs/guide/reference/views/live-can.md` (layout and the EVENTS section) and `docs/guide/how-to/live-can-health.md` (running a test, reading a shake test, marks).
- Media: `live-can`, `live-can-episode` and `flow-live-can` are re-captured.
- No contract, service, detector or lake change.
