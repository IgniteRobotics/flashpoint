## MODIFIED Requirements

### Requirement: Frame gaps measured per device
For every device in a session's hoots, derive SHALL measure the device's frame stream against its own nominal period: the median interval between its frames while the robot is enabled. An interval of at least 2.5 times the nominal period, and at least its bus's dropout window when the robot configuration sets one (see `robot-config`), SHALL be a frame gap, and the frames it misses SHALL be its length divided by the nominal period, rounded, minus one. Only gaps that start while the robot is enabled SHALL count. Frames in the first 5 seconds of each hoot SHALL be ignored. A device whose frames stop before an enabled window ends SHALL have a gap running to the earlier of the window end and the last frame of any device in that hoot, under the same length rule; the end of a hoot SHALL never count as a gap. Devices with no configured slot SHALL be measured, so they count as siblings, but SHALL get no CAN-health row.

#### Scenario: Gap against the device's own period
- **WHEN** a synthetic device with an 8 ms frame period goes silent for 40 ms while enabled
- **THEN** one frame gap of 40 ms is recorded for it, missing 4 frames

#### Scenario: Normal jitter is not a gap
- **WHEN** a synthetic device with an 8 ms period has intervals of up to 19 ms
- **THEN** no frame gap is recorded for it

#### Scenario: Disabled time ignored
- **WHEN** a device is silent for 2 s while the robot is disabled
- **THEN** no frame gap is recorded for that silence

#### Scenario: Device stops before the window ends
- **WHEN** a synthetic device's frames stop 3 s before teleop ends while the other devices on its bus keep sending until the end
- **THEN** a frame gap of about 3 s is recorded for it, ending at the teleop end

#### Scenario: Truncated hoot
- **WHEN** corpus `2026-gacmp-e10-truncated` (a hoot read as `incomplete-read`) is derived
- **THEN** no device on that hoot gets a gap running past the hoot's last frame, and derive succeeds

#### Scenario: Jitter under the bus window
- **WHEN** a synthetic device with a 4 ms period on a bus with a 35 ms dropout window has an interval of 30 ms while enabled
- **THEN** no frame gap is recorded for it

#### Scenario: Gap over the bus window
- **WHEN** the same device has an interval of 40 ms while enabled
- **THEN** one frame gap of 40 ms is recorded for it, missing 9 frames

#### Scenario: Slow device on a windowed bus
- **WHEN** a synthetic device with a 20 ms period on a bus with a 35 ms dropout window has an interval of 45 ms while enabled
- **THEN** no frame gap is recorded, because 2.5 periods (50 ms) is longer than the window

### Requirement: Isolated and bus-wide gaps
Each frame gap SHALL be classified by its siblings, the other devices measured on the same hoot:
- **bus-wide** when at least half of the siblings have a silence overlapping it in time;
- **isolated** otherwise.

A sibling's silence is any interval of at least 2.5 times its nominal period, whether or not it reaches its bus's dropout window: the window decides which gaps are counted, never which devices were silent together. Overlap SHALL be decided by comparing time intervals, never by equal timestamps. Bus-wide gaps SHALL be counted for the bus as logger gaps and SHALL NOT be charged to any device. Isolated gaps SHALL be charged to their device.

#### Scenario: Logger gap on the CANivore
- **WHEN** corpus `2026-gacmp-q7` is derived
- **THEN** its CANivore bus has logger gaps recorded, every CANcoder on it has no isolated gap, and no CANivore device has more than 5 isolated gaps or one longer than 50 ms

#### Scenario: One device drops out
- **WHEN** a synthetic hoot has ten devices, and one of them is silent for 820 ms while enabled while the other nine keep their periods
- **THEN** that device has one isolated gap of 820 ms, and the bus has no logger gap for that time

#### Scenario: Overlapping, not equal
- **WHEN** six of ten synthetic devices are silent over windows that overlap the same 60 ms but start up to 5 ms apart
- **THEN** each of those gaps is bus-wide, and one logger gap is counted for the bus

#### Scenario: Short whole-bus stall on a windowed bus
- **WHEN** on a bus with a 35 ms dropout window, nine 4 ms devices and one 20 ms device are silent together for 60 ms of the 20 ms device's clock but only 30 ms of the others'
- **THEN** the 20 ms device's 60 ms gap is bus-wide, no device has an isolated gap, and the 30 ms silences are not gaps
