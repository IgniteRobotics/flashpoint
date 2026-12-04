## MODIFIED Requirements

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
