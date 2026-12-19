# Flashpoint

> **flashpoint** *(also flash point)*, *noun*
>
> 1. *Physical chemistry.* The lowest temperature at which a liquid in a specified apparatus will give off sufficient vapor to ignite momentarily on application of a flame.
> 2. A critical point or stage at which something or someone suddenly causes or creates some significant action.

The Flashpoint Robot Telemetry Platform is designed to analyze FRC logging and telemetry over the life of a robot to detect anomalies and hopefully predict failures before they happen.

FRC robot telemetry: import WPILib .wpilog and CTRE .hoot logs, and track every motor's health across your robot's life. It runs offline on your team's own device.

## Where it came from

Ignite Robotics, FRC team 6829, wants to make robot decisions from data instead of memory: which motor to swap before eliminations, and whether a mechanism that ran hot is wearing out or was just worked hard. Flashpoint is the part of that push that watches robot and motor health.

The first Flashpoint, in 2024, turned WPILib DataLogs into CSV files, kept one table of metrics and showed it in a Streamlit dashboard. In 2025 it learned to read CTRE hoots, through a converter that ran only on Windows, and gained a Docker service that pulled logs off the robot and backed them up to Google Drive. It grew a feature at a time, and by October 2026 it no longer held together: `main` didn't run as written, and two competing designs had grown up on other branches. The [branch survey](https://github.com/IgniteRobotics/flashpoint/blob/main/docs/rewrite/02-branch-survey.md) tells that history.

So Ignite rewrote it in 2026. The rewrite keeps every log in a Parquet lake queried with DuckDB, reads logs with the official WPILib and CTRE readers, follows each motor by its serial number instead of its CAN ID, and puts every view in one app that runs offline on the team's own device. The [rewrite research](https://github.com/IgniteRobotics/flashpoint/blob/main/docs/rewrite/README.md) explains each choice.

## What it does

**Replay** puts one match on a timeline, with markers for heat, brownouts, stalls and CAN dropouts.

![Replay view: one match's motor currents, temperatures and battery voltage on a shared timeline](assets/media/replay.png)

**History** follows each motor across every match, event and season. When the robot logs its CAN inventory, it tracks the physical motor by serial number through swaps.

![History view: one motor's temperature and current across every match of the season](assets/media/history.png)

**Anomalies (beta)** lists what looks wrong, with the evidence, for the team to triage.

![Anomalies view: flagged motors with their evidence and triage state](assets/media/anomalies.png)

[Why Flashpoint](why.md) says what it does for a team, and what it doesn't do yet.

**[Open the hosted demo](demo.md)**: Replay, History and Anomalies (beta) in your browser, on nine 2026 Championship matches from team 6829's robot, with nothing to install.

## Start here

<div class="grid cards" markdown>

-   **[Quickstart](quickstart.md)**

    ---

    Install, then three commands to get your own match into Replay. Or try it on sample logs first.

-   **[Install](install/index.md)**

    ---

    Step by step for macOS, Linux and Windows, including installing without internet.

-   **[Your first event](tutorials/first-event.md)**

    ---

    One match from logs to Replay, History and an anomaly (beta), the way you'd do it at an event.

-   **[Robot side](robot-side/index.md)**

    ---

    What to log in robot code so Flashpoint can do more, with Java samples that compile.

</div>

## Elsewhere in the repository

- [`deploy/`](https://github.com/IgniteRobotics/flashpoint/blob/main/deploy/README.md): how to install the automatic-import service by hand (the Setup view can do it for you).
- [`notebooks/`](https://github.com/IgniteRobotics/flashpoint/blob/main/notebooks/README.md): marimo notebooks for questions the app doesn't answer yet.
- [`examples/robot-java/`](https://github.com/IgniteRobotics/flashpoint/tree/main/examples/robot-java): the robot-side samples, as a small robot project that compiles.
- [`docs/adr/`](https://github.com/IgniteRobotics/flashpoint/blob/main/docs/adr/README.md): architecture decisions.
- [`docs/rewrite/`](https://github.com/IgniteRobotics/flashpoint/blob/main/docs/rewrite/README.md): the research and roadmap behind the rewrite.
