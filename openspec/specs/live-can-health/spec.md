# live-can-health Specification

## Purpose

Show the pit crew, while they shake-test or drive-test the robot, which CTRE device dropped out, rebooted or faulted, and whether the problem was one device or the whole bus, from running totals the robot code publishes over NetworkTables.

## Requirements

### Requirement: Robot-side contract
Flashpoint SHALL accept live CAN health from robot code that publishes the following NetworkTables topics, all under `/Flashpoint/Live/CANHealth/`:

- `Version` (integer): the contract version, `1` for this change;
- `Project` (string): the robot code's project name, as in the wpilog metadata (such as `Robot-2026`);
- `Enabled` (boolean): whether the robot is enabled;
- for each CTRE device, under `<bus>/<Model>-<id>/`, where `<bus>` is the bus name the robot code uses (such as `rio` or `DriveTrain`) and `<Model>-<id>` matches the hoot device name (such as `TalonFX-11`):
  - `Connected` (boolean): whether the device is currently heard;
  - `Dropouts` (integer): the number of robot loops, since the robot code started, in which the device's watched status signal was older than 2.5 times its update period;
  - `MaxAgeMs` (number): the oldest that signal was in any loop since the previous update;
  - `Resets` (integer): the number of device resets the robot code has seen since it started;
  - `Faults` (integer bit set): faults seen at any point since the previous update: bit 0 under-voltage, bit 1 boot during enable, bit 2 hardware, bit 3 bridge brownout, bit 4 bad magnet;
  - `MinSupplyV` (number): the lowest supply voltage since the previous update;
- for each bus, under `<bus>/Bus/`: `Utilization` (number, 0–1), `BusOffCount`, `TxFullCount`, `ReceiveErrorCount` and `TransmitErrorCount` (integers).

The guide SHALL document every topic in this list, with its type and meaning, and a suggested Java sample SHALL publish all of them.

#### Scenario: Contract accepted
- **WHEN** the fake robot publishes contract version 1 with three devices on `DriveTrain` and two on `rio`
- **THEN** the Live CAN view shows five devices under two buses, and the connection reads connected

#### Scenario: Unknown contract version
- **WHEN** the fake robot publishes `Version` 2
- **THEN** the view shows a message naming the published and supported versions, shows no devices, and records no events

#### Scenario: Guide matches the contract
- **WHEN** the documentation checks run
- **THEN** every topic the service reads appears in the guide's contract table, and every topic in the table is read by the service

### Requirement: Connection to the robot
`flashpoint serve` SHALL open one NetworkTables connection to the robot while at least one Live CAN view is open, shared by every open view, and SHALL close it within 30 seconds after the last one closes. It SHALL try the robot addresses from the `acquire` configuration unless the serve command names an address. The view SHALL show the connection state: connecting, connected, connected but robot code not publishing the contract, or contract version not supported. A missing or unreachable robot SHALL NOT stop or slow the other views.

#### Scenario: No robot
- **WHEN** a Live CAN view is opened and no robot is reachable
- **THEN** the view reads connecting and keeps retrying, and Replay and History still respond normally

#### Scenario: Shared connection
- **WHEN** two browsers open the Live CAN view at the same time
- **THEN** the server holds one robot connection, and both views show the same devices and events

#### Scenario: Robot code without the publisher
- **WHEN** the robot is reachable but publishes nothing under `/Flashpoint/Live/CANHealth/`
- **THEN** the view reads that the robot code is not publishing live CAN health, and names the guide (`docs/guide/live-can-health.md`); the app links to no remote host, so the guide is named rather than linked

### Requirement: Devices mapped to slots
Each reported device SHALL be mapped to a slot of the robot configuration whose `project` matches the published `Project`, choosing the latest season when several match. A device's bus SHALL be matched through the configuration's bus list, which ties each robot-code bus name to a hoot bus. A reported device with no slot SHALL be shown as unmapped. A configured slot that the robot does not report SHALL be shown as missing. When no robot configuration matches the project, every device SHALL be shown unmapped and the view SHALL say which project name it could not find.

#### Scenario: Mapped device
- **WHEN** the fake robot publishes `Project` `Robot-2026` and device `DriveTrain/TalonFX-11`
- **THEN** the view shows it as slot `drive-fl` (front-left drive) on the CANivore

#### Scenario: Missing slot
- **WHEN** the fake robot reports every 2026 slot except `steer-fl`
- **THEN** `steer-fl` is shown as missing

#### Scenario: Unknown project
- **WHEN** the fake robot publishes `Project` `Robot-2099`
- **THEN** every device is shown unmapped, and the view names `Robot-2099` as not found

### Requirement: Live events
The service SHALL compare each device's and bus's values with its previous update and record an event when:
- **dropout:** a device's `Dropouts` rose, carrying how many it rose by and the device's `MaxAgeMs`. When the robot configuration sets a dropout window for the device's bus (see `robot-config`), a rise whose `MaxAgeMs` is under the window SHALL NOT be an isolated dropout event and SHALL NOT count in the device's totals, but SHALL still count in the bus-wide check (see "Isolated and bus-wide dropouts"). A rise without a valid `MaxAgeMs` SHALL be kept. While the device has an open dropout episode (see "Dropout episodes"), a kept rise SHALL count in the device's totals and in the episode, and SHALL NOT be recorded as a separate dropout event; likewise a recorded bus-wide dropout while its bus has an open episode;
- **disconnected / reconnected:** a device's `Connected` changed;
- **reboot:** a device's `Resets` rose;
- **fault:** a fault bit was set in a device's `Faults` that was clear in its previous update;
- **bus errors:** a bus's `BusOffCount`, `TxFullCount`, `ReceiveErrorCount` or `TransmitErrorCount` rose.

The first update from a device or bus SHALL be its baseline and SHALL NOT record an event. Each event SHALL carry the time the server received the update, the bus, the device and slot (when it has one), and whether the robot was enabled according to `Enabled` in that update. Events SHALL be shown within 1 second of the update reaching the server.

#### Scenario: Shake-test dropout while disabled
- **WHEN** the fake robot, disabled, raises `DriveTrain/TalonFX-11` `Dropouts` from 0 to 2 with `MaxAgeMs` 48
- **THEN** one dropout event is shown for `drive-fl`, counting 2, with 48 ms, marked disabled

#### Scenario: Drive-test reboot while enabled
- **WHEN** the fake robot, enabled, raises `rio/TalonFX-2` `Resets` from 0 to 1 and sets its boot-during-enable bit
- **THEN** a reboot event and a boot-during-enable fault event are shown for that device, both marked enabled

#### Scenario: Baseline is not an event
- **WHEN** the view connects to a fake robot whose devices already report `Dropouts` 40 and `Resets` 1
- **THEN** no event is recorded until a value rises

#### Scenario: Jitter under the bus window
- **WHEN** the robot configuration gives `DriveTrain` a 35 ms dropout window, and the fake robot raises `DriveTrain/TalonFX-11` `Dropouts` by 1 with `MaxAgeMs` 15
- **THEN** no dropout event is recorded, and `drive-fl`'s dropout total does not change

#### Scenario: Dropout over the bus window
- **WHEN** the same robot raises `DriveTrain/TalonFX-11` `Dropouts` by 1 with `MaxAgeMs` 48
- **THEN** one dropout event is shown for `drive-fl`, with 48 ms

#### Scenario: Bus without a window
- **WHEN** the fake robot raises `rio/TalonFX-2` `Dropouts` by 1 with `MaxAgeMs` 15, and `rio` has no dropout window
- **THEN** one dropout event is shown for that device

#### Scenario: Dropouts fold into an open episode
- **WHEN** `drive-fl` has an open intermittent episode and the fake robot raises its `Dropouts` by 2
- **THEN** no dropout event is recorded, and `drive-fl`'s dropout total rises by 2

### Requirement: Isolated and bus-wide dropouts
A dropout SHALL be classified by the other devices reporting on the same bus in the same update: **bus-wide** when at least half of them also had a dropout in that update, **isolated** otherwise. Every rise robot code reported SHALL count in this check, including rises under the bus's dropout window. A bus-wide dropout SHALL be shown as one bus event naming every device whose `Dropouts` rose in it, only when at least one of those rises is at or over the window or has no valid `MaxAgeMs` (always, on a bus without a window), and SHALL NOT be charged to any device. Updates SHALL be grouped by the update in which the server received them, never by matching exact timestamps.

#### Scenario: One device drops
- **WHEN** one of eight `DriveTrain` devices has a dropout in an update and the other seven do not
- **THEN** one isolated dropout is shown for that device, and the bus has no bus-wide event

#### Scenario: Whole bus drops
- **WHEN** five of eight `DriveTrain` devices have a dropout in the same update
- **THEN** one bus-wide event is shown for `DriveTrain`, naming the five devices, and none of them is shown with an isolated dropout

#### Scenario: Short silences make a long one bus-wide
- **WHEN** `DriveTrain` has a 35 ms dropout window, and in one update of eight `DriveTrain` devices `TalonFX-11` rises with `MaxAgeMs` 48 while five others rise with `MaxAgeMs` 15
- **THEN** one bus-wide event is shown for `DriveTrain`, naming the six devices, and no isolated dropout is shown

#### Scenario: Whole-bus jitter under the window
- **WHEN** `DriveTrain` has a 35 ms dropout window, and five of eight `DriveTrain` devices rise in one update, each with `MaxAgeMs` 15
- **THEN** no event is recorded and no total changes

### Requirement: Robot code restarts and bad values
When a device's or bus's running total (`Dropouts`, `Resets`, or a bus count) is lower than in its previous update, the service SHALL treat it as a robot code restart: it SHALL record one restart event and take the new values as a fresh baseline, with no dropout, reboot or bus event from that comparison. A topic with the wrong type, or a negative count, SHALL be ignored, and the device SHALL be shown with a note naming the topic, without stopping the service or affecting other devices.

#### Scenario: Robot code restarts
- **WHEN** the fake robot's totals reset to 0 after reading `Dropouts` 12 and `Resets` 1
- **THEN** one restart event is shown, and no dropout or reboot event comes from the drop to 0

#### Scenario: Wrong type
- **WHEN** the fake robot publishes `rio/TalonFX-8/Dropouts` as a string
- **THEN** that device shows a note naming `Dropouts`, and the other devices keep updating

### Requirement: Live CAN view
The app SHALL have a Live CAN view, registered with the shared shell and present only in served mode. It SHALL show:
- the connection state, and whether the robot is enabled;
- for each bus, its utilisation and error counts, its bus-wide dropouts, its share of time dropped over its episode window, and the level of its open episode when it has one;
- for each bus, a grid of its devices by slot, each shown as ok, sustained, intermittent, dropped (a dropout in the last 5 seconds), rebooted, faulted, disconnected, missing or unmapped, taking the first that applies in the order disconnected, sustained, intermittent, dropped, rebooted, faulted, then ok or unmapped. Sustained, intermittent, disconnected and rebooted SHALL use the fault colour, and dropped and faulted the warn colour. A device with an open episode SHALL be highlighted beyond its state colour;
- for each device: its dropout and reset totals since the server's robot connection opened, its last `MinSupplyV`, its share of time dropped over the episode window and since the connection opened, its oldest `MaxAgeMs` in a dropout update since the connection opened, and how long ago its last dropout was. A device that has had a dropout since the connection opened SHALL stay marked as such in every later state;
- for each bus, its own event log, newest first, holding at most 500 events, in which episode start, escalation and end events show their level, dropout updates, share of time dropped and oldest age, and end events also their duration. Each event SHALL appear only in its bus's log, a device's events and a bus's own events (bus-wide dropouts, bus errors, bus episodes) alike; a robot code restart, which has no bus, SHALL appear in every bus's log;
- each bus's log beside that bus's device grid when the view is wide enough for both, and above that bus's devices when it is not, so that a bus's log is always next to its own cards;
- a mark control: a short text label ("now wiggling: FL module") attached to every event that follows, on every bus, until it is changed or cleared.

Marks and the event logs SHALL exist only in the browser that made them: they SHALL be lost when that view is reloaded, and SHALL NOT be shared with other viewers.

The Live CAN view reference SHALL describe every device state, bus pill, device statistic and event kind the view shows, and where each bus's log sits, and SHALL include a screenshot of a sustained episode.

#### Scenario: Marked shake test
- **WHEN** a user sets the mark "FL module", and the fake robot then raises `drive-fl`'s `Dropouts`
- **THEN** the dropout event in the `DriveTrain` log carries the mark "FL module"

#### Scenario: Static export
- **WHEN** a static export is opened from disk
- **THEN** the Live CAN view is not in the navigation

#### Scenario: Reload drops marks
- **WHEN** a user sets a mark, events are recorded, and the page is reloaded
- **THEN** every bus's event log is empty and no mark is set, while the device totals still show

#### Scenario: Events stay in their bus's log
- **WHEN** the fake robot raises `DriveTrain/TalonFX-11` `Dropouts` and, in the same update, `rio/TalonFX-2` `Resets`
- **THEN** the dropout appears only in the `DriveTrain` log, and the reboot only in the `rio` log

#### Scenario: Restart shown on every bus
- **WHEN** the fake robot's totals reset to 0 (a robot code restart)
- **THEN** one restart event appears in the `DriveTrain` log and one in the `rio` log

#### Scenario: Bus episode in its bus's log
- **WHEN** most `DriveTrain` devices drop out together in three updates within 5 seconds
- **THEN** the bus-wide dropout lines and the `DriveTrain` bus's episode line appear in the `DriveTrain` log, and nothing appears in the `rio` log

#### Scenario: Log beside its bus
- **WHEN** the view is 1280 px wide
- **THEN** each bus's log is to the right of that bus's device grid, starting level with that bus's section

#### Scenario: Log above its bus on a phone
- **WHEN** the view is 390 px wide
- **THEN** each bus's log is above that bus's first device card and below the previous bus's devices, and no part of the page scrolls sideways

#### Scenario: Sustained device highlighted
- **WHEN** `drive-fl` is in a sustained episode
- **THEN** its card reads SUSTAINED in the fault colour, is highlighted, and shows a share of time dropped over the window of at least 20 %

#### Scenario: Lone dropout is a warning
- **WHEN** `drive-fl` had one dropout 2 seconds ago and no episode is open
- **THEN** its card reads DROPPED in the warn colour and is not highlighted

#### Scenario: Earlier dropout stays marked
- **WHEN** `drive-fl` had a 48 ms dropout 30 seconds ago and nothing since
- **THEN** its card reads OK, is marked as having dropped, and shows its oldest age as 48 ms and its last dropout as 30 s ago

#### Scenario: Episode lines in the log
- **WHEN** `drive-fl`'s sustained episode ends
- **THEN** the `DriveTrain` log shows its start line, its escalation line and its end line, the end line showing sustained, its duration, its dropout updates, its share of time dropped and its oldest age

#### Scenario: Reference matches the view
- **WHEN** the documentation checks run
- **THEN** every device state, bus pill and event kind the view renders appears in the Live CAN view reference, and the reference's screenshot list includes the sustained-episode screenshot

### Requirement: Nothing written to the lake
The live service SHALL NOT write to the lake, the ledger or configuration.

#### Scenario: Live session leaves the lake unchanged
- **WHEN** a Live CAN view runs against the fake robot through dropouts, reboots, faults and a restart, and is then closed
- **THEN** every file under the lake root is byte-for-byte unchanged

### Requirement: Dropout episodes
The service SHALL judge each device's dropouts over a rolling window of server receive time, the bus's episode window (see `robot-config`, 5 seconds by default), ending at the latest update:

- a **dropout update** for a device is an update in which it had an isolated dropout that the bus's dropout window kept (see "Live events" and "Isolated and bus-wide dropouts");
- the **silent time** of a dropout update is its `MaxAgeMs`, capped at the time since the previous update; a dropout update without a valid `MaxAgeMs` SHALL count as a dropout update and add no silent time;
- the **share of time dropped** over a span is the silent time of the dropout updates in it, divided by the span; over the window, the span SHALL be the window, or the time since the device's baseline update when that is shorter.

A device SHALL open an episode at the first update at which its window holds at least the bus's intermittent dropout count (3 by default) of dropout updates. The episode is **sustained** while the share of time dropped over the window is at least the bus's sustained percentage (20 % by default), and **intermittent** otherwise. The service SHALL record one event when an episode opens, at its level, and one event the first time an intermittent episode becomes sustained. Each carries the device, slot and bus, the dropout updates and share of time dropped in the window, and the oldest `MaxAgeMs` in the window. An episode that has become sustained SHALL stay sustained until it ends.

An episode SHALL end at the first update received at least one episode window after the device's latest dropout update. The service SHALL then record one end event carrying the episode's level, its duration (from its first to its last dropout update), its dropout updates, its share of time dropped over that duration, and its oldest `MaxAgeMs`.

Bus-wide dropouts SHALL be judged the same way per bus, with an update in which a bus-wide dropout was recorded as the bus's dropout update and the oldest age in it as its `MaxAgeMs`. A bus-wide group that was not recorded, because every rise in it was under the bus's dropout window (see "Isolated and bus-wide dropouts"), SHALL NOT be a dropout update for the bus or for any device in it. A bus episode SHALL NOT open an episode for any device in it.

Episodes and windows SHALL use only server receive time, never robot timestamps. A robot code restart SHALL NOT end or open an episode by itself.

#### Scenario: Lone dropout stays a dropout
- **WHEN** the fake robot, updating every 100 ms, raises `DriveTrain/TalonFX-11` `Dropouts` once with `MaxAgeMs` 48, then reports no dropout for 10 seconds
- **THEN** one dropout event is shown for `drive-fl`, and no episode event

#### Scenario: Intermittent device
- **WHEN** the fake robot, updating every 100 ms after 10 s of updates with no dropout, raises `drive-fl`'s `Dropouts` by 1 with `MaxAgeMs` 48 at 0 s, 1 s and 2 s
- **THEN** dropout events are shown at 0 s and 1 s, and at 2 s one intermittent episode event is shown for `drive-fl` with 3 dropout updates and a share of time dropped under 20 %, and no dropout event at 2 s

#### Scenario: Intermittent becomes sustained
- **WHEN** the fake robot, updating every 100 ms after 10 s of updates with no dropout, raises `drive-fl`'s `Dropouts` in every update for 1.5 s with `MaxAgeMs` 100
- **THEN** an intermittent episode event is shown at the third update, one sustained event is shown at the tenth update (1 s silent in a 5 s window), and no dropout event is shown after the second update

#### Scenario: Episode ends
- **WHEN** the sustained episode above has no further dropout update for 5 seconds
- **THEN** one end event is shown for `drive-fl`, reading sustained, 1.4 s, 15 dropout updates and an oldest age of 100 ms

#### Scenario: Bus thresholds from the robot file
- **WHEN** the robot configuration sets `intermittent_dropouts = 5` on `DriveTrain`, and the fake robot raises `drive-fl`'s `Dropouts` at 0 s, 1 s and 2 s
- **THEN** three dropout events are shown, and no episode event

#### Scenario: Jitter under the dropout window opens no episode
- **WHEN** the robot configuration gives `DriveTrain` a 35 ms dropout window, and the fake robot raises `drive-fl`'s `Dropouts` in 10 updates within 2 s, each with `MaxAgeMs` 15
- **THEN** no dropout event and no episode event is shown

#### Scenario: Just connected and already dropping
- **WHEN** the fake robot, updating every 100 ms, raises `drive-fl`'s `Dropouts` with `MaxAgeMs` 100 in the three updates right after its baseline
- **THEN** a sustained episode event is shown at the third update, because the device has been silent for all of the time it has been watched

#### Scenario: Whole-bus jitter opens no bus episode
- **WHEN** `DriveTrain` has a 35 ms dropout window, and in three updates within 5 seconds five of eight `DriveTrain` devices rise together, each with `MaxAgeMs` 15
- **THEN** no episode event is shown for the `DriveTrain` bus or any of its devices

#### Scenario: Missing age still counts
- **WHEN** the fake robot raises `drive-fl`'s `Dropouts` at 0 s, 1 s and 2 s with no valid `MaxAgeMs`
- **THEN** an intermittent episode event is shown at 2 s with a share of time dropped of 0 %

#### Scenario: Bus episode
- **WHEN** five of eight `DriveTrain` devices raise `Dropouts` together in three updates within 5 seconds
- **THEN** one intermittent episode event is shown for the `DriveTrain` bus, and no episode event for any of the five devices

#### Scenario: Restart during an episode
- **WHEN** `drive-fl` is in an intermittent episode and the fake robot's totals reset to 0
- **THEN** one restart event is shown, and the episode stays open until 5 seconds pass with no dropout update from `drive-fl`
