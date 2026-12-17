## ADDED Requirements

### Requirement: Bus dropout episode thresholds

A robot configuration's bus entry MAY set the thresholds Live CAN uses to judge dropout episodes on that bus (see `live-can-health`):

- `episode_window_s`: the rolling window, in seconds, a number greater than 0 and at most 60; 5 when absent;
- `intermittent_dropouts`: how many dropout updates in the window open an episode, an integer of at least 2; 3 when absent;
- `sustained_percent`: the share of the window, in percent, a device must be silent for its episode to be sustained, a number greater than 0 and at most 100; 20 when absent.

Live CAN SHALL read the robot configuration, these thresholds and the bus's dropout window when its robot connection opens, so an edit applies from the next connection without restarting `flashpoint serve`.

Each key SHALL be optional and independent of the others. A bus with no entry in the robot configuration SHALL use all three defaults. A value out of range or of the wrong type SHALL be rejected on load with a message naming the file, the bus and the key.

#### Scenario: Defaults
- **WHEN** the 2026 competition robot configuration is loaded and its `rio` bus sets no episode thresholds
- **THEN** `rio` has a 5 s episode window, 3 intermittent dropouts and 20 % sustained

#### Scenario: One threshold set
- **WHEN** a robot configuration sets `intermittent_dropouts = 5` on its `DriveTrain` bus and nothing else
- **THEN** `DriveTrain` has a 5 s episode window, 5 intermittent dropouts and 20 % sustained

#### Scenario: Bad threshold
- **WHEN** a robot configuration sets `sustained_percent = 150`, `episode_window_s = 0` or `intermittent_dropouts = 1.5` on a bus
- **THEN** loading fails with an error naming the file, that bus and the key

#### Scenario: Edit applies on the next connection
- **WHEN** `flashpoint serve` is running, a user sets `intermittent_dropouts = 5` on `DriveTrain`, closes every Live CAN view for longer than the connection's linger time, and opens one again
- **THEN** the new connection uses 5 intermittent dropouts for `DriveTrain`, without `serve` being restarted
