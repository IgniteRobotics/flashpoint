## MODIFIED Requirements

### Requirement: Live events
The service SHALL compare each device's and bus's values with its previous update and record an event when:
- **dropout:** a device's `Dropouts` rose, carrying how many it rose by and the device's `MaxAgeMs`. When the robot configuration sets a dropout window for the device's bus (see `robot-config`), a rise whose `MaxAgeMs` is under the window SHALL NOT be an isolated dropout event and SHALL NOT count in the device's totals, but SHALL still count in the bus-wide check (see "Isolated and bus-wide dropouts"). A rise without a valid `MaxAgeMs` SHALL be kept;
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
