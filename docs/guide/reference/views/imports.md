# View: Imports

After an event, the Imports view answers three questions in one screen: are any matches missing logs, did every log import cleanly, and do the clocks line up? It has an audit table for each event, two lists for files and sessions that aren't part of any match, and every import the lake has recorded. It needs `flashpoint serve`: a [static export](../../how-to/replay-on-a-usb-stick.md) has no Imports view.

![Imports view: an event's audit, one row per match with a light for logs, import, timing and identity](../../assets/media/imports.png)

It reads what the imports wrote into the lake. It never changes anything: fixes run on the command line, and the view shows the command where one helps. [Check an event's logs](../../how-to/check-an-event.md) walks through using it after an event.

## Filters

The **SEASON**, **ROBOT** and **EVENT** filters are the ones every view shares ([History](history.md#filters)): an event you pick here is picked in History and Replay too. With **EVENT** on all events, the newest event is open and the others are closed. Open or close one with the button next to its name.

## The audit

Each event has a header and a table, newest event first.

The header shows:

- the number of matches at each level, such as "1 problem · 1 warning · 15 info";
- where missing matches come from: "Qualification schedule from The Blue Alliance, fetched 2026-04-12 09:30Z", or "Missing matches not checked: no schedule" with the reason (see [Missing matches](#missing-matches));
- a warning for each robot whose robot file doesn't cover every CAN device on its buses, with a link to the robot file in Setup. It's shown once here rather than on every match, because it's one fix.

The table has one row per match: practice, then qualification, then playoff matches. Each row has a light for each group of checks: **LOGS**, **IMPORT**, **TIMING** and **IDENTITY**. A light shows the worst level among its checks:

| Light | Level | Means |
|---|---|---|
| ● OK | ok | Every check passed |
| ○ INFO | info | Expected and harmless; nothing to do |
| ▲ WARN | warning | Look at it |
| ✕ PROBLEM | problem | Data is missing or unusable |

Press **+** on a row to see every check that isn't OK: its level, what it means, and the command that fixes it, when there is one. **REPLAY** opens the match in Replay, and **AS** opens its logs in AdvantageScope on the laptop running Flashpoint ([Open a match in AdvantageScope](../../how-to/open-in-advantagescope.md)).

When two sets of logs share one match key (the robot restarted mid-match, say), they share a row. The checks run on the set with the wpilog, and the other set is a Logs warning.

## The checks

**Logs**

| Check | Level when it fails | What to do |
|---|---|---|
| The match has a wpilog | problem: "No wpilog: hoots can't be aligned, so Replay shows only the raw logs" | Look for the wpilog on the robot's USB stick and import it. Without one, turn on WPILib data logging ([DataLog](../../robot-side/datalog.md)) |
| There's a hoot for each bus the robot file has slots on (the rio, and the CANivore) | warning, naming the bus | Look for that bus's hoot on the stick ([Signal logging](../../robot-side/signal-logging.md)) |
| A match with no robot file has at least one hoot | warning | Import the hoots, or add a robot file ([Set up a robot file](../../how-to/set-up-a-robot-file.md)) |
| A second set of logs for this match lines up with the wpilog | warning, naming its files | Usually nothing: the robot code restarted. The other set is still in the lake |
| The team played this qualification match (by the schedule) and a log of it is in the lake | warning, for a [missing match](#missing-matches) row | Look on the robot's USB stick, and check that the robot pull ran |

**Import**

| Check | Level when it fails | What to do |
|---|---|---|
| No file failed to import | warning, with the reason | Nothing: the next import tries it again. If it keeps failing, see [Troubleshooting](../../troubleshooting.md) |
| No file was quarantined | problem, with the reason and what it means | Usually nothing: an empty or damaged file has nothing to read. When a retry can help, the row shows `flashpoint rebuild --quarantined` ([A file was quarantined](../../troubleshooting.md#a-file-was-quarantined)) |
| The automatic import didn't give up copying a log | warning, with where it came from and why | The log may still be on the robot or the stick: copy it by hand and `flashpoint ingest` it. Once a file with the same name is in the lake, the warning goes away |
| No log lost its tail | info: "The log's tail was lost, usually at power-off; everything before it is imported" | Nothing ([A file was imported as incomplete](../../troubleshooting.md#a-file-was-imported-as-incomplete)) |

A lost tail is ingest's `incomplete-read` or `short-coverage` warning, or a wpilog with truncated bytes or orphan records. It's what a robot powered off mid-write leaves behind, so it's info, not a warning.

**Timing**

| Check | Level when it fails | What to do |
|---|---|---|
| Each hoot is aligned to the wpilog with high confidence | warning, naming the confidence and the method | Check events against AdvantageScope before trusting their timing |
| The wpilog's clock comes from `systemTime` | warning, when it comes from the file name or nothing | Wall-clock times may be off; match times inside the log are still right |

**Identity**

| Check | Level when it fails | What to do |
|---|---|---|
| Every device on the hoots maps to a slot in the robot file | info, naming each device's model, CAN id and bus (the event header carries the warning) | Add the devices in Setup, then run `flashpoint derive` |
| The wpilog has a CAN inventory | info: "Devices are identified by CAN id (legacy epochs), not serial number" | Optional: log the [CAN inventory](../../robot-side/can-inventory.md) |
| Every signal the robot file declares was logged | info, with how many weren't | Nothing, unless you expected them ([Signal logging](../../robot-side/signal-logging.md)) |
| Auto and teleop come from the hoots' robot mode | info when they come from Driver Station data; warning "No auto and teleop bands" when there are none | Nothing for Driver Station data. With none, Replay shows the whole log |

A failed, quarantined or given-up file counts toward a match when its file name says which match it is: `FRC_<date>_<time>_GACMP_Q7.wpilog`, or a hoot named `GACMP_Q7_rio_...hoot`. A file whose name doesn't is listed under [Not in any match](#not-in-any-match-and-not-a-match).

## Missing matches

A team plays about 12 of an event's 80 qualification matches, so a gap in your Q numbers doesn't mean a log is missing. To list the matches you played that have no logs, Flashpoint needs your qualification schedule from The Blue Alliance:

1. Put your team number and a The Blue Alliance read key in [`acquire.toml`](../config/acquire.md) (`tba_key`), or set `FLASHPOINT_TBA_KEY`.
2. The next `flashpoint derive` that runs while the laptop is online fetches the schedule for each event of your current season and keeps it in the lake. It fetches again only while the event still has unplayed matches, at most once an hour.

The schedule is backed up and restored with the lake, so a lake restored at a venue with no internet still checks. Only qualification matches are checked: practice matches aren't in the schedule, and playoff numbering doesn't map to it. [Privacy and network](../../privacy.md) says what the request sends.

Without a schedule, the event header says "Missing matches not checked: no schedule" and why: no team number, no key, or not fetched yet.

## Not in any match, and Not a match

Below the tables, two lists (closed until you open them), each with a count:

- **Not in any match**: failed and quarantined files whose names don't name a match of an event in the lake, and logs the automatic import gave up copying. Each shows its reason and what to do. A pull that will be tried again on the next cycle (such as a `FRC_TBD_` log the robot renamed while it was being copied) isn't listed.
- **Not a match**: sessions with no match key, such as practice at home or bench tests, with their start time, robot and files.

## Activity

Every import the lake has recorded, newest first, 50 at a time (**SHOW 50 MORE** for the rest). Each shows when it started, what started it (**Manual import**, **Auto-import** or **Robot file saved**), the robot or USB stick it came from, its result (OK, PROBLEMS, FAILED, STOPPED, INTERRUPTED or RUNNING), how long it took, and how many files it imported, failed or quarantined.

Open one to see its steps (ingest, derive, Replay build), each with its result and time, and its files, each with its result, reason, and a link to its match in Replay. A log the automatic import gave up copying is listed as a failed pull.

**Problems only** keeps the imports whose result isn't OK. It applies to this view only. A lake imported before this list existed says "No imports recorded yet"; the audit still works.

The [import indicator](import-indicator.md)'s panel links here: **All imports and the audit**, and **Details in Imports** under each import, which opens that import.

## Updates

The view updates by itself when an import's derive finishes, keeping your filters and the rows you opened.
