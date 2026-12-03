## ADDED Requirements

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

## MODIFIED Requirements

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

### Requirement: Live CAN view
The app SHALL have a Live CAN view, registered with the shared shell and present only in served mode. It SHALL show:
- the connection state, and whether the robot is enabled;
- for each bus, its utilisation and error counts, its bus-wide dropouts, its share of time dropped over its episode window, and the level of its open episode when it has one;
- for each bus, a grid of its devices by slot, each shown as ok, sustained, intermittent, dropped (a dropout in the last 5 seconds), rebooted, faulted, disconnected, missing or unmapped, taking the first that applies in the order disconnected, sustained, intermittent, dropped, rebooted, faulted, then ok or unmapped. Sustained, intermittent, disconnected and rebooted SHALL use the fault colour, and dropped and faulted the warn colour. A device with an open episode SHALL be highlighted beyond its state colour;
- for each device: its dropout and reset totals since the server's robot connection opened, its last `MinSupplyV`, its share of time dropped over the episode window and since the connection opened, its oldest `MaxAgeMs` in a dropout update since the connection opened, and how long ago its last dropout was. A device that has had a dropout since the connection opened SHALL stay marked as such in every later state;
- an event log, newest first, in which episode start, escalation and end events show their level, dropout updates, share of time dropped and oldest age, and end events also their duration;
- a mark control: a short text label ("now wiggling: FL module") attached to every event that follows until it is changed or cleared.

Marks and the event log SHALL exist only in the browser that made them: they SHALL be lost when that view is reloaded, and SHALL NOT be shared with other viewers.

The Live CAN view reference SHALL describe every device state, bus pill, device statistic and event kind the view shows, and SHALL include a screenshot of a sustained episode.

#### Scenario: Marked shake test
- **WHEN** a user sets the mark "FL module", and the fake robot then raises `drive-fl`'s `Dropouts`
- **THEN** the dropout event in the log carries the mark "FL module"

#### Scenario: Static export
- **WHEN** a static export is opened from disk
- **THEN** the Live CAN view is not in the navigation

#### Scenario: Reload drops marks
- **WHEN** a user sets a mark, events are recorded, and the page is reloaded
- **THEN** the event log is empty and no mark is set, while the device totals still show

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
- **THEN** the log shows its start line, its escalation line and its end line, the end line showing sustained, its duration, its dropout updates, its share of time dropped and its oldest age

#### Scenario: Reference matches the view
- **WHEN** the documentation checks run
- **THEN** every device state, bus pill and event kind the view renders appears in the Live CAN view reference, and the reference's screenshot list includes the sustained-episode screenshot
