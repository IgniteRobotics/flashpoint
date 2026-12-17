## Context

The Live CAN view (`web/static/views/live-can.js`) renders a server-sent stream of snapshots (at most 2 per second) and events. Today the page is one two-column grid (`.live-layout`): every bus panel on the left (`#live-buses`), and one shared log on the right (`#live-log`, 500 lines, newest first). Below 960 px the grid becomes one column and the log moves first. `render()` rebuilds `#live-buses` with `FP.fill` on every snapshot. The log lives outside it, so its lines, scroll position and keyboard focus survive. Lines are added one by one as events arrive (`addEvent`).

Every event the server sends already carries its `bus`, except `restart`. That includes episode events from `live-can-dropout-episodes` (#125): a device episode carries its device's bus, and a bus episode carries only the bus. Nothing on the server changes here (see proposal.md, "What Changes").

## Goals / Non-Goals

**Goals:**
- Each bus's log sits next to its own cards at every width, and is never pushed below another bus's grid.
- A log keeps its lines, scroll position and focus while snapshots re-render the cards.
- The selectors docs-media and the tests rely on keep working where they can (`.live-event[data-event=...]`).

**Non-Goals:**
- Filtering, collapsing or searching a log.
- Changing what an event says, or the order of events within a bus.
- Any server, stream or detector change.

## Decisions

**D-a. Each bus's log beside its device grid (Josh, 2026-12-03).** Each bus section becomes its own two-column grid: counts and cards on the left, the bus's log on the right, the same 2 : 1 split as today's `.live-layout`. Below the existing 960 px breakpoint, the section is one column and the log goes above its cards (`order: -1`). That keeps today's "the log is what a shake test watches" rule, once per bus.
- *Alternative: under each grid* (the first draft). Rejected. The DriveTrain log would sit below 13 cards, off-screen during a shake test, and on a phone below 13 stacked cards. The rio section would start after the DriveTrain log.
- *Alternative: every log in one row at the top.* Rejected. Every log is visible, but each one is away from its cards, and two log columns get narrow.

**D-b. One persistent log element per bus.** The view keeps a map from bus name to its log element and its events (`ui.logs[bus] = { el, events }`). A log is created the first time its bus appears, in a snapshot or an event. Each bus also keeps one panel (`ui.panels[bus]`) that holds its log. On each snapshot, the panel's other parts (heading, counts, notes, cards) are rebuilt as today and inserted before the log, which never moves. Panels move only when the set or order of buses changes. Lines are still inserted one at a time as events arrive, and each log trims to 500 on its own.
- *Alternative: move the existing log into a freshly built panel* (this design's first draft). Rejected during apply: in Chromium, moving a node in the DOM blurs it and resets its scroll position (checked 2026-12-03; only the newer `moveBefore` keeps them, and not every browser has it).
- *Alternative: rebuild every log from `ui.events` on each snapshot.* Rejected. It resets scroll position and focus twice a second, and rebuilds up to 500 lines per bus each time.

**D-c. Routing.** An event goes to `ui.logs[event.bus]`, and a `restart` goes to every log that exists. An event for a bus that has no panel yet still gets a log: it's held and appears with its panel. Each copy of a restart carries the mark set at that moment, like any other event.

**D-d. Selectors and labels.** The shared `#live-log` and its section are removed. Each log is a `div.log` with `data-bus-log="<bus>"`, `role="log"`, `tabIndex=0`, and `aria-label` "<bus> events, newest first". Bus names come from robot code and can hold characters that aren't safe in an id, so a log is found by its attribute, not an id. Event lines keep `.live-event` and their `data-event`, `data-device`, `data-slot` and `data-bus` attributes, so `tools/docs-media.py`'s `DROPOUT` selector still matches. Each empty log reads "No events on this bus yet."

**D-e. The mark control stays in the band,** one for the whole view, as today (spec: "on every bus").

## Risks / Trade-offs

- [When the contract version is unsupported, the view shows no bus panels, so the logs are hidden too] → The events stay in `ui.logs`, and the logs come back with their panels. Today's test that nothing is recorded while unsupported still holds, because the server sends no events then.
- [A restart is shown once per bus, so a two-bus robot shows it twice] → Intended (spec, "Restart shown on every bus"). The reference page says so.
- [A bus in a log but not in the snapshot (it stopped reporting) has no panel to hold its log] → The log stays held in `ui.logs` and isn't shown until the bus reports again. The device and bus panels already work the same way.
- [Two columns per bus make each log narrower than today's 280 px minimum on a 1024 px laptop] → Keep `minmax(280px, 1fr)` for the log column, so the cards give way first. Task 2.4 checks 1280 px and 390 px.

## Migration Plan

None. Browser-only, and marks and logs are already per page. Rollback is reverting the PR.
