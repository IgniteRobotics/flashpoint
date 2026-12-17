# Import indicator

Every view has an import indicator at the top right of the header. On a screen 1200 px wide or more the header stays on one line: the indicator keeps room for its short text, the team name gives way first (it stays visible, clipped), and the lake path (also in [Setup](setup.md)) shows only on screens 1800 px wide or more. It shows what imports are doing right now, warns you before an import is going to fail, and opens a panel with the last 10 imports. When an import finishes, a notice pops up in the bottom right corner, and the open view picks up the new data without a reload. It needs `flashpoint serve`: a [static export](../../how-to/replay-on-a-usb-stick.md) has no indicator.

Imports run outside the app: `flashpoint ingest`, the [automatic import](../../how-to/auto-import.md) (`flashpoint acquire --watch`), and the rebuild that starts when you save a robot file in Setup. Each of them writes what it does to the lake's activity journal (`meta/activity.jsonl`, see the [CLI reference](../cli.md#the-activity-journal)), and the app reads it every 2 seconds (every 15 seconds while the tab is in the background).

## What the indicator says

![The import indicator busy in the header, its panel open on the import in progress: 1 of 3 files read](../../assets/media/import-indicator-busy.png)

It shows the first of these that applies:

1. **Busy**, while an import is running:

    | Text | What's happening |
    |---|---|
    | Pulling 3 files from 10.68.29.2 | Copying logs from the robot over the network |
    | Copying 69 files from NO NAME | Copying logs from a USB stick |
    | Importing 2 of 7 files | Reading the logs into the lake |
    | Deriving | Matching logs into sessions, then motor history and anomaly detection |
    | Building Replay | Building the Replay data for the matches that changed |

    "(robot file saved)" follows the text when the rebuild after a Setup save is running, and "+1 more" when another import is running at the same time.

2. **The most serious warning** (see below), by its short label: a problem (✕) before a warning (▲), with "(+2)" when there are others. Hover the indicator for the full message, or open the panel.
3. **Idle**: "Last import 14:32" (local time), or "No imports yet" on a new lake. "· auto-import on" follows while the automatic import is running.

An import whose program was killed (a closed terminal, a laptop that went to sleep) shows "Import interrupted" as a warning (hover it for the time). Run it again: files already in the lake are skipped.

## Warnings

| Warning (its short label) | Level | When | What to do |
|---|---|---|---|
| owlet ("owlet missing") | problem, or warning on a lake with no hoots yet | owlet, the converter hoot files need, isn't downloaded for a hoot format the lake holds. The next hoot import fails without internet | **Fix it in Setup** downloads it. Do it before you leave for a venue with no internet |
| Lake disk ("Disk 3.0 GB free") | warning under 5 GB free, problem under 1 GB | The disk the lake is on is filling up. An event is a few GB of logs | Free space, or [move the lake](../../how-to/move-to-another-laptop.md) to a bigger disk |
| Robot ("Robot disk low") | warning | The automatic import's last check saw the robot's log folder below its free-space limit (`low_space_mb`) | See [disk space on the robot](../../robot-side/disk-space.md) |
| watch stopped ("Auto-import stopped") | warning | The automatic import ran in the last 24 hours, but hasn't checked for logs for 2 minutes (or 3 of its polls, if that's longer) | Start it again (`flashpoint acquire --watch`, or the service). On macOS it runs in a terminal, so a closed terminal stops it |
| Last import ("Last import: problems") | warning | The newest import had a failed or quarantined file, a file the automatic import gave up copying (after three tries), or a failed derive or Replay build. A copy that's simply tried again next cycle doesn't count | Open the panel for the details. It goes away with the next import |

## The panel

Click the indicator (or Tab to it and press Enter) to open the panel. It closes with Escape, a second click on the indicator, or a click anywhere else.

- **Now**: each import that's running, what it's doing and when it started.
- **Warnings**: each warning, with its fix: a link to the right check in Setup, a command, or a page of this guide.
- **Recent imports**: the last 10, newest first. Each shows when it ended, what started it (**Manual import**, **Auto-import** or **Robot file saved**), the robot or USB stick it came from, its result (OK, PROBLEMS, FAILED, STOPPED or INTERRUPTED), how many files it imported, each failed or quarantined file with its reason, and a link to each match whose Replay data it built.
- **All imports and the audit**: opens the [Imports view](imports.md). Each recent import also has **Details in Imports**, which opens that import there.
- **Desktop notifications** (see below).

## Notices

When an import finishes that imported, failed or quarantined a file, built Replay data, or had a failed derive or Replay build, a notice says so: "Imported Q7, Q8 · 3 files", with each match as a link to Replay (up to 5, then "+2 more"), then each problem with its reason. A failed derive or Replay build names the command that redoes it, `flashpoint derive --report` or `flashpoint report`.

![Replay with a finish notice in the bottom right corner: Imported two matches, 2 files](../../assets/media/import-notice.png)

- A notice with no problem disappears after 10 seconds. Point at it (or Tab into it) and it stays until you move away.
- A notice with a problem stays until you dismiss it (✕).
- At most 3 notices show at once; a fourth replaces the oldest.
- An import that only found files already in the lake makes no notice, and neither does an import that finished before you opened the page (it's in the panel).

## Desktop notifications

Turn on **Desktop notifications while this tab is in the background** in the panel, and the browser asks for permission. Then, while the Flashpoint tab is in the background, each notice is also a desktop notification; click it to bring the tab back with the first match open in Replay. With several Flashpoint tabs open, you get one notification per import. The setting is remembered by that browser, and it's off until you turn it on.

They only work in the browser on the laptop running `flashpoint serve`, at its own address (`http://127.0.0.1:8000`). Opened from another device through `serve --host` (see [show the app on the pit network](../../how-to/share-on-the-pit-network.md)), the setting is greyed out and says why. Browsers only allow notifications from a secure page, and a pit-network address isn't one.

## Views refresh in place

When an import ends, the open view picks up what changed, and keeps your filters and scroll position:

- **Replay** lists new matches, marked **NEW** until you open them or reload the page. If the match you have open was rebuilt (its wpilog arrived after its hoots, say), it reloads where you were, with the same cursor, zoom and tracks, and says "Q7 was rebuilt with new data" until you dismiss it.
- **History** and **Anomalies** re-read their data after a derive, and every navigation badge updates.
- **Setup** runs its checks again. After you save a robot file there, the message points at this indicator, which shows "Deriving (robot file saved)" and then "Building Replay".
