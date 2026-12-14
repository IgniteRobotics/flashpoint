## ADDED Requirements

### Requirement: Docs home tells Ignite's story
The docs home page SHALL open with one or two sentences on what Flashpoint is. After them comes a section on where it came from, which SHALL cover, in this order:
1. Ignite's push to make robot decisions from data instead of memory, told only as it concerns Flashpoint (robot and motor health), with at least one concrete decision named (such as which motor to swap before eliminations);
2. the original Flashpoint (2024–2025): what it did, and why it didn't hold up, linking the branch survey in `docs/rewrite/`;
3. the 2026 rewrite: what changed and why, linking the rewrite research in `docs/rewrite/`.

The section SHALL be at most 300 words and SHALL stay about Flashpoint: no other team projects, scouting or strategy work. It SHALL NOT name any student or student GitHub handle. It SHALL call the machine Flashpoint runs on a "device", not a "pit laptop" or "machine". The rest of the home page keeps its existing parts: the view screenshots (under "README and docs home screenshots, one per row"), the hosted demo link, and the "Start here" cards.

#### Scenario: Story in order
- **WHEN** the docs home page is read
- **THEN** after the opening sentences, a section covers the data-driven push, the original Flashpoint, and the rewrite, in that order, within 300 words

#### Scenario: Story links resolve
- **WHEN** the docs link check runs on the home page
- **THEN** its links into `docs/rewrite/` resolve to files in the repository

#### Scenario: No student named
- **WHEN** a mentor reviews the home page before merge
- **THEN** no student's name or GitHub handle appears on it, and the review is recorded in the change's tasks

## MODIFIED Requirements

### Requirement: Why Flashpoint page
The docs SHALL have a "Why Flashpoint" page that tells an FRC mentor or student what Flashpoint does for their team, in plain language. Before its first heading, the page SHALL have at most three sentences and no list. It SHALL NOT use narrated scenarios or dramatised examples. It SHALL say what sets Flashpoint apart:
- it follows each physical motor by serial number through swaps, when the robot logs its CAN inventory (Robot side), and by CAN slot otherwise;
- it keeps a lifetime history across matches, events and seasons;
- it flags anomalies with evidence, and lets the team triage them;
- it runs offline on the team's own device, with no account and no telemetry;
- it reads logs that teams already record;
- it is free and open source;
- it opens AdvantageScope for single-log deep dives instead of replacing it.

Every claim SHALL be followed by a screenshot or animation, or by a link to the page that shows it. The page SHALL have a "What it doesn't do (yet)" section that links the known limits, and SHALL link the hosted demo and the Quickstart. It SHALL make no claim about a device or log setup that the support matrix marks unsupported or not tested.

#### Scenario: Plain opening
- **WHEN** the page's text before its first heading is checked
- **THEN** it has at most three sentences and no list items

#### Scenario: Every claim has evidence
- **WHEN** the page's claims are listed
- **THEN** each is followed by an image from the media manifest, or by a link to a docs page

#### Scenario: Limits are one click away
- **WHEN** a reader looks for what Flashpoint can't do
- **THEN** the page's "What it doesn't do (yet)" section links the support matrix and known limits

#### Scenario: No claim beyond the matrix
- **WHEN** the page is compared with the support matrix
- **THEN** it doesn't present any device or log setup as working that the matrix marks unsupported or not tested

### Requirement: Hosted demo
Each docs version SHALL publish a static export of the demo matches, without raw logs, at `demo/` under that version's path. The demo matches SHALL be exactly the `samples-v2` release's matches: full matches from team 6829's 2026 off-season events (GRITS and STING), from at least two events. No corpus or `samples-v1` match SHALL be in the demo.

The demo SHALL show Replay, History and Anomalies. Setup and Live CAN SHALL be absent. The README, the docs home and the Why page SHALL link the `latest` demo. The demo SHALL:
- open with no server;
- make no request to any host but its own;
- name itself as sample data in the app header;
- be at most 15 MB.

The docs page that links the demo SHALL:
- say it is team 6829's robots;
- say it is a static export with Replay, History and Anomalies, read-only, with no triage;
- name the events its matches come from;
- link the Quickstart.

A deploy in which any demo match fails to build, or a `samples-v2` file fails its published hash, SHALL fail rather than publish a partial demo.

#### Scenario: Demo works with other hosts blocked
- **WHEN** the deployed demo is opened in a browser with requests to every other host blocked
- **THEN** Replay lists the demo matches and their tracks render; History lists units, with lines across at least two off-season events and a competition boundary between them; Anomalies opens with its BETA note and no triage actions; the header names the demo as sample data; and the console shows no errors

#### Scenario: Only off-season sample matches
- **WHEN** the demo is exported
- **THEN** its match index holds only `samples-v2` matches (no `2026gacmp_*` or `2025*` key), and the demo check passes

#### Scenario: Broken sample match stops the deploy
- **WHEN** a demo match fails to build during a docs deploy
- **THEN** the deploy fails, and the previously published demo stays in place

#### Scenario: Damaged sample download stops the deploy
- **WHEN** a downloaded `samples-v2` zip doesn't match its published hash
- **THEN** the demo command exits non-zero, naming the file, and nothing is published

### Requirement: Troubleshooting and FAQ
The docs SHALL have a troubleshooting page for the first 30 minutes. Each entry SHALL give:
- the symptom;
- the exact message as printed;
- the cause;
- the fix.

It SHALL cover at least:
- the `flashpoint` command not found;
- the Python version being refused;
- the hoot converter download being blocked by a proxy;
- every log showing as non-match;
- an empty Replay, for each of its empty states;
- no temperature;
- the robot shown as "unknown";
- Windows paths and quoting;
- a quarantined or incomplete file;
- each `PROBLEM` line `doctor` can print.

An FAQ SHALL answer:
- REV;
- AdvantageKit;
- non-Pro hoots;
- Systemcore and 2027;
- Windows;
- cost;
- where the data lives;
- whether Flashpoint sends data anywhere;
- sharing one lake between laptops;
- how to get help, and what support to expect during build season;
- who writes Flashpoint's code: what mentors and students have each contributed, and how a student can contribute;
- how AI was used to build Flashpoint.

The two last answers SHALL be about Flashpoint's own code only, and SHALL state only facts a reader can check in the repository: commit history, the pull requests' AI disclosures, and the OpenSpec changes. They SHALL name no student. The AI answer SHALL link Ignite's AI use standard, and say that every change starts from a spec and ships with tests.

#### Scenario: Quoted message matches the code
- **WHEN** the code changes a message that a troubleshooting entry quotes as exact output
- **THEN** the unit test run fails and names the entry

#### Scenario: Quarantine entry from a real file
- **WHEN** the corpus's empty hoot is ingested
- **THEN** ingest quarantines it, and the message printed is the one the quarantined-file entry quotes

#### Scenario: Incomplete entry from a real file
- **WHEN** the corpus's truncated copy of the E10 rio hoot is ingested
- **THEN** ingest succeeds with a warning, and the warning printed is the one the incomplete-file entry quotes

#### Scenario: Contributions and AI answered
- **WHEN** the FAQ's headings are listed
- **THEN** one answers who writes Flashpoint's code and one answers how AI was used, and the AI answer links the AI use standard

### Requirement: Generated screenshots and animations
One command SHALL produce every docs image and animation:
1. it builds a sample lake in a temporary folder from the `samples-v2` release, plus only the corpus-v1 matches a manifest entry names for a state the samples can't show (the incomplete E10 hoots, the quarantined empty hoot);
2. it serves the lake on loopback;
3. it captures every entry in the media manifest.

The manifest SHALL include:
- a screenshot of each view in the app's navigation (Live CAN driven by the built-in fake robot);
- animations of the main flows: ingest to Replay, picking a motor in History, triaging an anomaly, and Live CAN dropouts.

Capture conditions:
- the viewport, device scale, palette, colour scheme and clock are fixed;
- network access is blocked except loopback;
- given the same corpus, sample releases and code, the same set of file names results.

Size limits: each screenshot at most 500 KB; each animation at most 3 MB and at most 20 seconds. Every manifest entry SHALL carry alt text, and every page that shows the image SHALL use it.

The output SHALL NOT be committed to the source branches, and SHALL NOT be included in the wheel or sdist.

The command SHALL fail with a non-zero exit, naming the cause:
- when a corpus file is missing (naming the file and the fetch command);
- when a sample release file is missing or doesn't match its published hash (naming the file);
- when a manifest entry fails to capture;
- when a view logs a console error or shows an error state the entry doesn't expect.

#### Scenario: Every view captured
- **WHEN** the capture command runs against a fetched corpus-v1 and the `samples-v2` release
- **THEN** it writes one screenshot for each view in the app's navigation and one animation for each manifest flow, each within its size limit

#### Scenario: History spans events
- **WHEN** the capture command runs
- **THEN** the History, Replay and Anomalies screenshots show only `samples-v2` matches, and History shows lines across at least two off-season events with a competition boundary between them

#### Scenario: Corpus not fetched
- **WHEN** the capture command runs with no corpus present
- **THEN** it exits non-zero, names the first missing corpus file and the fetch command, and writes no images

#### Scenario: Incomplete log is captured as such
- **WHEN** the sample lake is built from the E10 match, whose hoots the event's power-off cut short
- **THEN** capture completes, and the manifest's troubleshooting screenshot shows the app's incomplete-log marker on that match

#### Scenario: Damaged corpus files stay out of the sample lake
- **WHEN** the sample lake is built
- **THEN** it holds neither the corpus's empty hoot nor its truncated copy of the E10 rio hoot, so no sample match carries duplicated or partial copies of the same file

#### Scenario: No media in the package
- **WHEN** the wheel and sdist are built
- **THEN** neither contains a `.png`, `.gif`, `.webm` or `.mp4` file

#### Scenario: Image without alt text
- **WHEN** a media manifest entry has empty alt text
- **THEN** the unit test run fails and names the entry

#### Scenario: View without a manifest entry
- **WHEN** a view is added to the app's navigation without a media manifest entry
- **THEN** the unit test run fails and names the view

## RENAMED Requirements

- FROM: `### Requirement: Hosted Replay demo`
- TO: `### Requirement: Hosted demo`
