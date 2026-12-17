# Check an event's logs

After an event, before the robot's USB stick is wiped or the laptop goes home, check that every match you played has its logs in the lake, imported cleanly, and lines up in time. It takes a few minutes in the [Imports view](../reference/views/imports.md), and it's the last chance to find a log that's still on the robot.

## Before you start

- The event's logs are imported: by the [automatic import](auto-import.md), or [from a USB stick](import-from-usb.md).
- `flashpoint serve` is running and the app is open.
- To find matches with no logs at all, Flashpoint needs your qualification schedule. Put your team number and a The Blue Alliance read key in [`acquire.toml`](../reference/config/acquire.md) (`tba_key`), then run `flashpoint derive` once while the laptop is online. Without it, the check still runs; it just can't tell you about a match with no logs at all.

## Check the event

1. Open the **IMPORTS** tab and pick the event in **EVENT**. Its table opens.
2. Read the header. "Qualification schedule from The Blue Alliance, fetched ..." means missing matches were checked. A ▲ WARN line about a robot file means some CAN devices aren't in it: follow **Robot file in Setup**, add them, and run `flashpoint derive`.
3. Look down the **LOGS** column first:
    - a row marked **NO LOGS** is a match you played with no log in the lake. Look for it on the robot's USB stick and [import it](import-from-usb.md);
    - ✕ PROBLEM means no wpilog: look for it on the stick too;
    - ▲ WARN usually means a bus's hoot is missing. Press **+** to see which one.
4. Then **IMPORT**: ✕ PROBLEM means a quarantined file. Press **+** for its reason. When a retry can help, the row shows the command, such as `flashpoint rebuild --quarantined`: run it. ▲ WARN on a pull the automatic import gave up on means the log may still be on the robot. Copy it by hand and run `flashpoint ingest` on it.
5. Then **TIMING**: ▲ WARN means a hoot's clock lines up with low confidence. Trust event times in that match only after checking them in AdvantageScope (**AS**).
6. ○ INFO lights are expected and need nothing, such as a log's tail lost at power-off.
7. Open **NOT IN ANY MATCH** at the bottom. A file there failed or was quarantined, and its name doesn't say which match it was. If it should be a match, find its log on the stick and import it.

## Check it worked

- After you import a missing log, the view updates by itself once the import's derive finishes: the match's **NO LOGS** row becomes an ordinary row.
- Every row's **LOGS** and **IMPORT** lights are ● OK or ○ INFO, or you know why not.
- The **ACTIVITY** list at the bottom shows the import you just ran, with its result.

Something else wrong? See [Troubleshooting](../troubleshooting.md).
