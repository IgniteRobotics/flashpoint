# Demo

Look around Flashpoint before you install anything:

**[Open the hosted demo](demo/replay/index.html)**

It's real data from team 6829's (Ignite Robotics) 2026 robot: nine qualification matches from the 2026 FIRST Championship, Johnson division (Q7, Q15, Q28, Q38, Q53, Q63, Q76, Q105 and Q113). The header reads "Sample data · 6829" so you can tell it apart from your own.

## What it is

- **Replay, History and Anomalies (beta), read-only.** It's a static export (`flashpoint report --static`), the same thing [you'd put on a USB stick](how-to/replay-on-a-usb-stick.md): a snapshot of a lake that holds only these nine matches. There is no triage, because that writes to the lake. Setup and Live CAN need `flashpoint serve`, so they aren't in it.
- **No raw logs.** The export leaves out the `.wpilog` and `.hoot` files, so there's nothing to download or open in AdvantageScope.
- **Nothing to set up.** It runs in your browser and talks to no server but this site.

Start in **Replay** with any match: tracks, markers and every motor in the readout. Then open **History** and pick a motor to follow it across the nine matches, or switch the metric to supply current or CAN gaps. **Anomalies (beta)** lists what detection flagged on these nine matches, each with its evidence chart and why it was flagged.

## Try it on your own logs

The [Quickstart](quickstart.md) installs Flashpoint and gets your own match into Replay with three commands, or tries it on a sample match first.
