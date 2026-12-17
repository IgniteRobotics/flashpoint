# Why Flashpoint

Flashpoint reads the logs your robot already records and keeps every match in one place. It shows each motor's health across the robot's whole life, so a team can see a problem building before it ends a match.

## What sets it apart

### It follows the motor, not the CAN ID

When a motor is swapped onto another mechanism, or moved to the practice robot, its history goes with it. Flashpoint follows each physical motor by its CTRE serial number, when robot code logs its [CAN inventory](robot-side/can-inventory.md). Without the inventory, it follows each position on the robot (a slot), and you mark swap dates in the robot file. [How it works](under-the-hood/how-it-works.md#slots-and-units) has the details.

![History view: one motor's temperature and current across every match of the season](assets/media/history.png)

### It keeps the robot's whole life

History puts every match in the lake on one chart, one line per motor, across matches, events and seasons. You choose the measure: peak temperature, supply current, energy, stall time or CAN gaps. A motor that runs hotter than it used to, or draws more current than its twin on the other side of the drivetrain, stands out. Temperature needs Phoenix Pro on the device; current and CAN gaps don't. See [the History view](reference/views/history.md).

<video src="assets/media/flow-history-motor.webm" autoplay loop muted playsinline aria-label="Picking a motor in History and following it across matches"></video>

### It shows each match on one timeline

Replay lines up battery voltage, current and temperature for one match. It puts a marker wherever a rule fired: temperature limits, brownouts and sags, stalls, device reboots, CAN dropouts and whole-bus gaps. Click a marker to see the motor and the moment. Brownouts are judged on a battery proxy (the supply voltage the CTRE devices report), because Flashpoint doesn't read the PDH or PDP yet. See [the Replay view](reference/views/replay.md).

![Replay view: one match's motor currents, temperatures and battery voltage on a shared timeline](assets/media/replay.png)

### It flags anomalies (beta), with the evidence

Anomaly detection (beta) checks each match three ways: against fixed limits, against the motor's own history, and against its siblings (the four drive motors, for example). It flags:
- a match over a temperature limit, or with a brownout;
- a measure that drifts away from its usual value over several matches, or jumps and stays there (a loosening connector that raises supply path resistance, for example);
- a motor that no longer matches its sibling group.

Each anomaly (beta) comes with its evidence and a list of likely causes to check. The team triages it: someone is looking into it, it's fixed, or it's expected. The note shows up the next time the same thing turns up on that motor. Detection is tuned on one team's robots so far, so treat a finding (beta) as a reason to check, not a verdict. See [Triage an anomaly (beta)](how-to/triage-an-anomaly.md).

![Anomalies view: flagged motors with their evidence and triage state](assets/media/anomalies.png)

### It finds loose CAN connectors in the pit (Live CAN, experimental)

Live CAN (experimental) watches the robot during a shake test. Wiggle each harness and see which device drops out, reboots or faults, and whether it was one device or the whole bus. It needs a small publisher in robot code, and it can show false dropouts on a fast bus. See [Live CAN health (experimental)](how-to/live-can-health.md).

![Live CAN view: CAN devices with dropouts, reboots and faults during a shake test](assets/media/live-can.png)

### It runs offline on your own device

There's no account, no server of ours and no telemetry. Once the converter for your hoots is downloaded, Flashpoint makes no connection beyond the device it runs on, and a test checks that. [Privacy and network](privacy.md) lists every connection it can make. It runs on macOS, Linux and Windows ([Install](install/index.md)).

### It reads the logs you already record

Turn on CTRE signal logging (`.hoot`) and the WPILib DataLog (`.wpilog`), and Flashpoint has what it needs. A few extra lines of robot code (the CAN inventory, CAN bus status) let it do more. [Robot side](robot-side/index.md) says what each one adds, with Java samples that compile.

### It opens AdvantageScope instead of replacing it

When you need every frame of one log, Replay's **OPEN IN ADVANTAGESCOPE** opens the match's wpilog there, with the hoots in the same folder. Flashpoint is for the view across matches, and AdvantageScope is for the deep dive. See [Open a match in AdvantageScope](how-to/open-in-advantagescope.md).

### It's free and open source

Flashpoint is BSD 3-Clause ([license](https://github.com/IgniteRobotics/flashpoint/blob/main/LICENSE)). FRC team 6829, Ignite Robotics, built it, and it's open to [contributions](contributing.md).

## What it doesn't do (yet)

- **REV and Phoenix 5 devices aren't supported.** Flashpoint reads Phoenix 6 devices from their hoots ([#108](https://github.com/IgniteRobotics/flashpoint/issues/108) tracks REV, [#109](https://github.com/IgniteRobotics/flashpoint/issues/109) Phoenix 5).
- **No PDH or PDP.** Battery voltage comes from a proxy ([#6](https://github.com/IgniteRobotics/flashpoint/issues/6)).
- **No temperature without Phoenix Pro.** Free hoots don't carry it ([#75](https://github.com/IgniteRobotics/flashpoint/issues/75)).
- **Hoots alone give no motor history.** A session needs its wpilog too ([Hoots without a wpilog](support-matrix.md#hoots-without-a-wpilog)).
- **Tested on one team's robots.** AdvantageKit logs, other teams' wiring and devices Ignite doesn't run read "not tested" until someone's logs show them working.
- **2027 and Systemcore** need a later version; see [The 2027 season and Systemcore](support-matrix.md#the-2027-season-and-systemcore).

The [support matrix](support-matrix.md) lists every device, log setup and platform with how it was tested, and [Known limits](support-matrix.md#known-limits) has the rest.

## See it for yourself

- The [hosted demo](demo.md) has Replay, History and Anomalies (beta) in your browser, on real matches from team 6829's robot. Nothing to install.
- The [Quickstart](quickstart.md) installs Flashpoint and gets your own match into Replay with three commands, or tries it on a [sample match](quickstart.md#try-it-with-sample-logs) first.
