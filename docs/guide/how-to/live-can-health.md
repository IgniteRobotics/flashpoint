# Live CAN health

**Status: experimental.** Live CAN needs robot code that publishes CAN health ([below](#adding-it-to-robot-code)), and it can report false dropouts on fast buses: on our robot's CANivore, with signals at 250 Hz, gaps under 15 ms were counted as dropouts. A [dropout window](../reference/config/robots.md#the-dropout-window) on that bus in the robot file hides them. Until the pit check on a real robot passes, treat a lone dropout on a fast bus with suspicion and confirm it in Replay's CAN health.

The **Live CAN** view shows, while you work on the robot, which CTRE device dropped out, rebooted or faulted, and whether it was one device or the whole bus. Use it to find loose CAN and power connectors:

- **Shake test** (robot disabled): wiggle each harness, one at a time, and watch for a dropout on the device you're touching.
- **Drive test** (robot enabled): drive hard, and see which devices drop or reboot under load.

The same view serves both: every event is tagged ENABLED or DISABLED, so there's no mode to switch. A 40 ms dropout is invisible to the eye and to a 2 Hz dashboard, but it shows here, because robot code counts dropouts every loop and the view only shows what the count did.

Live CAN reads the robot, not the lake. It records nothing: when you're done, nothing has changed in the lake or the configuration. For the exact picture after a match (frame by frame, from the hoot logs), use CAN health in Replay and History.

## Before you start

- `flashpoint serve` works on a laptop that can reach the robot: on its Wi-Fi, by USB, or tethered.
- Flashpoint knows the robot's address: a team number (`flashpoint init --team <number>`) or `hosts` in [`acquire.toml`](../reference/config/acquire.md). Live CAN uses the same addresses as `flashpoint acquire`. For another address, start `serve` with `--robot-host`.
- A [robot file](../reference/config/robots.md) whose `project` is the project name robot code publishes. Without one, every device shows UNMAPPED.
- Robot code publishes CAN health. Until it does, the view says the robot "is not publishing live CAN health". The next section adds it.

## Adding it to robot code

[`CanHealthPublisher.java`](https://github.com/IgniteRobotics/flashpoint/blob/main/examples/robot-java/src/main/java/frc/robot/flashpoint/CanHealthPublisher.java) is a suggestion, not a library: copy it into your robot project and adapt it. It's tested with WPILib 2026.2.1 and Phoenix 6 26.3.0 (the line at the top of the file), so check it against your versions. The sample project's [`Robot.java`](https://github.com/IgniteRobotics/flashpoint/blob/main/examples/robot-java/src/main/java/frc/robot/Robot.java) wires it up next to the other samples.

1. Copy `CanHealthPublisher.java` into your robot project.
2. Create one publisher with your project's name. Use the name your wpilog metadata uses ([build info](../robot-side/build-info.md)), so the view finds your robot file.
3. In `robotInit()`, `add` every TalonFX, CANcoder and Pigeon 2 with the signal to watch, then `addBus` each bus.
4. Call `periodic()` from `robotPeriodic()`.
5. Deploy, and check the loop time (below).

```java
private final CanHealthPublisher canHealth = new CanHealthPublisher("Robot-2026");

public void robotInit() {
  canHealth.add("DriveTrain", frontLeftDrive, frontLeftDrive.getPosition());
  canHealth.add("DriveTrain", frontLeftEncoder, frontLeftEncoder.getPosition());
  canHealth.add("DriveTrain", pigeon, pigeon.getYaw());
  canHealth.add("rio", intakeRoller, intakeRoller.getVelocity());
  // ... every TalonFX, CANcoder and Pigeon 2
  canHealth.addBus("rio");
  canHealth.addBus("DriveTrain");
}

public void robotPeriodic() {
  canHealth.periodic();
}
```

- For each device, pass the signal to watch. Pick one updated at **50 Hz or faster** (position or velocity on a motor, position on a CANcoder, yaw on a Pigeon 2): a dropout counts when that signal is older than 2.5 of its own update periods, so a slow signal only catches long dropouts. Robot code always counts at 2.5 periods; on a fast bus, set a [dropout window](../reference/config/robots.md#the-dropout-window) in the robot file, and Flashpoint ignores the shorter ones.
- The sample has `add` for TalonFX, CANcoder and Pigeon 2 only. For another CTRE device (a CANdle, CANrange or TalonFXS), add an `add` overload in your copy, or its slot in your robot file shows MISSING.
- `periodic()` refreshes every watched signal once per loop with one `BaseStatusSignal.refreshAll` call per bus, keeps the totals, and publishes every 5 loops (100 ms, NetworkTables' own rate). Bus status is read every half second.

**Check the loop time before a competition.** The sample should cost well under 1 ms per loop for 30 devices, but measure it: watch the loop-time overrun warnings in the Driver Station, or log `Timer.getFPGATimestamp()` around `canHealth.periodic()`. If it costs too much, watch fewer signals or publish less often.

## Run a shake or drive test

1. Turn the robot on, with robot code running, and join the laptop to its network.
2. Start the app:

    ```sh
    flashpoint serve
    ```

    To use another robot address:

    ```sh
    flashpoint serve --robot-host <robot address>
    ```

3. Open the **LIVE CAN** tab. It connects to the robot while the view is open. Wait for the pill to read **CONNECTED**.
4. Type what you're about to do in **MARK** ("now wiggling: FL module") and press Enter or **SET**. Every event after that carries the mark until you change it or press **CLEAR**.
5. For a shake test, keep the robot disabled and wiggle one harness at a time, changing the mark as you go. For a drive test, enable and drive hard.
6. Watch the cards and the event log of the bus you're working on: each bus has its own log beside its cards (above them on a phone), so the rio's events don't mix with the CANivore's. A device that dropped shows **DROPPED** for 5 seconds, and its bus's log gets a **DROPOUT** line with the mark. A device that keeps dropping shows **INTERMITTENT** or **SUSTAINED** ([reading a shake test](#reading-a-shake-test)).
7. Confirm what you found after the match in Replay's CAN health, from the hoot logs.

Marks and the event logs stay in your browser only: reloading the page clears them, and other people watching don't see them. Device totals come from the server: everyone watching sees the same totals, and they survive a reload. They start again from zero when nobody has had the view open for about 30 seconds.

## Check it worked

- The pill reads **CONNECTED**, and the robot line shows the robot's address, "project" and the robot code's project name, and "config" and the robot file it matched.
- Each bus has a panel with its **UTILISATION** and error counts, then a card per device, by slot. A device that's heard and has nothing new reads **OK**.
- Each bus has its own event log beside its cards. Before anything happens, it says "No events on this bus yet." Once the robot reports one, each dropout, reboot or fault is a line in that bus's log, with the time, ENABLED or DISABLED, and your mark.
- No robot to hand? The fake robot (below) makes a device drop out every few seconds, so you can see what a dropout looks like.

Every state, pill and event is described in the [Live CAN view reference](../reference/views/live-can.md).

### Reading a shake test

Set the mark **before** you wiggle a harness. The mark is on every bus, so the lines in each bus's log carry it, but read the log beside the harness's bus: that's where its device's lines are. While a device is in an episode its dropouts don't get lines of their own, so the mark you see on the **EPISODE** and **EPISODE END** lines is the one that was set when they happened.

| You see | It means | Next |
|---|---|---|
| One **DROPOUT**, card **DROPPED** (WARN colour) and back to **OK** | A lone dropout. On a fast bus it can be timing noise | Wiggle the same harness again. If it doesn't come back, note it and move on |
| **EPISODE** … INTERMITTENT, card **INTERMITTENT** and outlined | Several dropouts within a few seconds: something is loose and making contact some of the time | Wiggle that device's connectors one at a time, changing the mark each time, until one sets it off. Reseat or replace it |
| **EPISODE** … SUSTAINED or **NOW SUSTAINED**, card **SUSTAINED** | The device is silent for a large share of the time: a connector that's barely holding, or a broken wire | Fix it before the robot runs. Check the CAN wires and the device's power |
| **BUS INTERMITTENT** or **BUS SUSTAINED** on a bus panel, and **BUS DROP** lines in its log | Most of the bus drops out together: the bus, not one device | Check the bus's wiring, its terminator and, on a CANivore, its USB cable |

Each card also shows its share of time dropped now and since connecting, its worst signal age and when it last dropped. A card whose drop total is in the FAULT colour has dropped since Flashpoint connected, even if it reads **OK** now, so after the test every device you need to look at still stands out. What each state and number means is in [dropout episodes](../reference/views/live-can.md#dropout-episodes).

#### Tuning the thresholds

The defaults (a 5-second window, 3 dropout updates for INTERMITTENT, 20 % silent for SUSTAINED) are provisional. If an untouched, disabled robot shows episodes, or a harness you know is loose doesn't, set `episode_window_s`, `intermittent_dropouts` or `sustained_percent` on that bus in the robot file ([dropout episodes](../reference/config/robots.md#dropout-episodes)). Live CAN reads robot files each time its connection opens, so you don't need to restart `serve`: close every Live CAN view, wait about 30 seconds, and open one again.

### Isolated or bus-wide

When several devices on one bus drop out in the same update, the cause is usually the bus (a CAN wire, the CANivore's USB, a terminator), not each device. Flashpoint applies the same rule as CAN health: a dropout is **bus-wide** when at least half of the bus's other reporting devices also dropped in that update. It's shown as one bus event and isn't counted against any device. Otherwise it's **isolated**, charged to that device.

Updates arrive about every 100 ms, so a dropout that crosses two updates can show as two isolated dropouts instead of one bus-wide one. CAN health's after-match view has the exact timing.

### When robot code restarts

Totals count from when robot code started. When they go down, Flashpoint takes it as a robot code restart: it puts one RESTART line in every bus's log and starts counting again, without reporting the drop as dropouts or reboots.

## Without a robot: the fake robot

Flashpoint has a fake robot that publishes the contract for Ignite's 2026 robot, for trying the view or working on it. Run it from a Flashpoint checkout ([developer guide](../under-the-hood/developer-guide.md)); a uv or pipx install can't run it with plain `python`:

```sh
poetry run python -m flashpoint.live.fake_robot --scenario shake
flashpoint serve --robot-host 127.0.0.1
```

Scenarios: `shake` (disabled, one device at a time drops out; between those, one device drops out a few times close together, an intermittent episode, and another drops out continuously until it's sustained), `drive` (enabled, bus-wide drops, reboots and bus errors), `restart` (totals climb, then robot code restarts). `--period` sets the seconds between updates. Stop it with Ctrl-C.

## The contract

Robot code publishes these NetworkTables topics, all under `/Flashpoint/Live/CANHealth/`. `<bus>` is the bus name your robot code uses (`rio`, or a CANivore's name such as `DriveTrain`); `<Model>-<id>` is the hoot device name (such as `TalonFX-11`), so it reads the same as Replay and your robot file. Totals count from when robot code started; "since the last update" values cover the time since robot code last published.

| Topic | Type | Meaning |
|---|---|---|
| `Version` | integer | Contract version: `1` |
| `Project` | string | The robot code's project name, as in the wpilog metadata (such as `Robot-2026`). Picks the robot file: the one with this `project`, latest season first |
| `Enabled` | boolean | Whether the robot is enabled |
| `<bus>/<Model>-<id>/Connected` | boolean | Whether the device is heard right now |
| `<bus>/<Model>-<id>/Dropouts` | integer | Robot loops (a running total) in which the device's watched status signal was older than 2.5 times its update period |
| `<bus>/<Model>-<id>/MaxAgeMs` | double | The oldest that signal was in any loop since the last update, in milliseconds |
| `<bus>/<Model>-<id>/Resets` | integer | Device resets robot code has seen (a running total) |
| `<bus>/<Model>-<id>/Faults` | integer | Faults seen at any point since the last update, as bits: 0 under-voltage, 1 boot during enable, 2 hardware, 3 bridge brownout, 4 bad magnet |
| `<bus>/<Model>-<id>/MinSupplyV` | double | The lowest supply voltage since the last update |
| `<bus>/Bus/Utilization` | double | Fraction of the bus in use, 0 to 1 |
| `<bus>/Bus/BusOffCount` | integer | Times the bus went off (a running count) |
| `<bus>/Bus/TxFullCount` | integer | Times the transmit buffer was full (a running count) |
| `<bus>/Bus/ReceiveErrorCount` | integer | Receive error counter |
| `<bus>/Bus/TransmitErrorCount` | integer | Transmit error counter |

A topic with the wrong type, or a negative count, is ignored and noted on its device. The rest keeps working. If `Version` isn't `1`, the view shows nothing but a message naming both versions: update Flashpoint or the robot code so they match.

**Keep these topics where they are.** Don't move them under `/Flashpoint/CANBus/` to sit next to the bus-status logger. When robot code logs NetworkTables to its wpilog, these topics are written as `NT:/Flashpoint/Live/...`, which Flashpoint's `flashpoint` season root (`/Flashpoint/`) doesn't match, so they never mix with the DataLog entries under `/Flashpoint/CANBus/` that CAN health reads.

## Troubleshooting

| The view says | Check |
|---|---|
| CONNECTING or NOT CONNECTED, and stays there | The laptop can reach the robot (`ping 10.TE.AM.2`), robot code is running, and the address is right (`--robot-host`) |
| No robot address | Run `flashpoint init --team <number>`, or start with `--robot-host`. If you already set a team, `acquire.toml` may not load: run `flashpoint doctor` to see why |
| NOT PUBLISHING | Robot code doesn't publish under `/Flashpoint/Live/CANHealth/`: add the publisher, or check it runs |
| UNSUPPORTED VERSION | Flashpoint and the robot code use different contract versions |
| Every device UNMAPPED, and "no robot configuration has project …" | `project` in your robot file must equal the published `Project` |
| A device UNMAPPED | Its bus name isn't in the robot file's **BUSES** table, or its model or CAN id differ from the slot's |

For setup problems the view doesn't name, such as no team number, see [Troubleshooting: No team number](../troubleshooting.md#no-team-number), or run `flashpoint doctor`.
