## MODIFIED Requirements

### Requirement: README is an overview and entry point
The repository README is also the PyPI project page. After its title, it SHALL open with, in this order:
1. the dictionary definition of "flashpoint" as a quotation, with both senses: the physical-chemistry sense (the lowest temperature at which a liquid gives off enough vapor to ignite momentarily) and "a critical point or stage at which something or someone suddenly causes or creates some significant action";
2. the lead-in from the original Flashpoint README: "The Flashpoint Robot Telemetry Platform is designed to analyze FRC logging and telemetry over the life of a robot to detect anomalies and hopefully predict failures before they happen.";
3. a one-line pitch written for any FRC team, not a single-team framing.

The definition SHALL add no heading to the README. Its first screen SHALL hold:
- two or three screenshots, or one animation, of Replay, History and Anomalies;
- a "Works with / needs" block naming:
  - CTRE Phoenix 6 devices and `.hoot` logs;
  - WPILib `.wpilog` logs;
  - Phoenix Pro, which motor temperature needs;
  - the three supported operating systems;
  - a link to the support matrix.

The README SHALL include:
- a quickstart that goes from a fresh machine to a served app: one install command followed by at most three `flashpoint` commands;
- links to the hosted demo and to the sample-logs quickstart;
- links to the docs site's Why Flashpoint, Quickstart, Install, Robot side, Support matrix and Troubleshooting pages.

Every link and image in the README SHALL be an absolute URL. In the repository, every image SHALL be served from the docs site's `latest` version. In a released package's description, every image SHALL be served from that release's version path (major.minor), so each release's PyPI page keeps that release's screenshots. In a released package's description, no link SHALL point at a moving branch of the repository (`blob/main`, `tree/main`, `blob/development`, `tree/development`); links to repository files SHALL point at that release's tag. The README SHALL NOT be organized by roadmap phase.

#### Scenario: Definition, lead-in, then pitch
- **WHEN** the README's paragraphs after the title are read in order
- **THEN** the first is a quotation defining "flashpoint" with both senses, the second is the original lead-in sentence, and the third is the one-line pitch

#### Scenario: Definition adds no heading
- **WHEN** the README's headings are listed
- **THEN** apart from the title, none of them is "flashpoint" or "noun", and none comes from inside the definition quotation

#### Scenario: New reader finds the purpose and the guides
- **WHEN** a reader opens the README
- **THEN** the first section states what Flashpoint ingests, what it tracks, and that it runs offline on a pit laptop; the "Works with / needs" block names Phoenix 6, says temperature needs Phoenix Pro, and links the support matrix; and the README links the docs site's Why Flashpoint, Quickstart, Install, Robot side, Support matrix and Troubleshooting pages

#### Scenario: Images in the repository README
- **WHEN** the README's images are listed
- **THEN** each image is an `https://` URL under the docs site's `latest` path, naming a file that the media manifest produces

#### Scenario: Images render on PyPI
- **WHEN** the 0.3.0 wheel's long description is read
- **THEN** every image URL in it is under the docs site's `0.3` version path, and every link to a repository file points at `blob/v0.3.0` or `tree/v0.3.0`, never at a moving branch

#### Scenario: Pre-release images resolve
- **WHEN** the `0.3.0rc1` wheel's long description is read after its tag's docs deploy
- **THEN** every image URL in it is under the `0.3` version path and returns HTTP 200

#### Scenario: Relative image is refused
- **WHEN** the README contains a relative image path such as `media/replay.png`
- **THEN** the unit test run fails and names the README line

#### Scenario: Released images resolve
- **WHEN** the docs for a release tag have been deployed
- **THEN** every image URL in that release's README returns HTTP 200

#### Scenario: No phase-organized sections
- **WHEN** the README's headings are listed
- **THEN** none of them names a roadmap phase (P0 to P6)

#### Scenario: Short quickstart
- **WHEN** the commands in the README's quickstart block are counted
- **THEN** the first installs Flashpoint, at most three `flashpoint` commands follow it, and the last serves the app

### Requirement: Docs home tells Ignite's story
The docs home page SHALL open, after its title, with the same definition of "flashpoint" and the same lead-in as the README, word for word, and with no heading inside the definition. Then come one or two sentences on what Flashpoint is. After them comes a section on where it came from, which SHALL cover, in this order:
1. Ignite's push to make robot decisions from data instead of memory, told only as it concerns Flashpoint (robot and motor health), with at least one concrete decision named (such as which motor to swap before eliminations);
2. the original Flashpoint (2024–2025): what it did, and why it didn't hold up, linking the branch survey in `docs/rewrite/`;
3. the 2026 rewrite: what changed and why, linking the rewrite research in `docs/rewrite/`.

The section SHALL be at most 300 words and SHALL stay about Flashpoint: no other team projects, scouting or strategy work. It SHALL NOT name any student or student GitHub handle. It SHALL call the machine Flashpoint runs on a "device", not a "pit laptop" or "machine". The rest of the home page keeps its existing parts: the view screenshots (under "README and docs home screenshots, one per row"), the hosted demo link, and the "Start here" cards.

#### Scenario: Definition and lead-in match the README
- **WHEN** the definition quotation and the lead-in on the docs home page are compared with the README's, ignoring line wrapping
- **THEN** they are identical, and the unit test run fails naming the page if they differ

#### Scenario: Opening after the definition
- **WHEN** the docs home page is read from its title
- **THEN** the definition comes first, the lead-in second, then one or two sentences on what Flashpoint is, then the "Where it came from" section

#### Scenario: Story in order
- **WHEN** the docs home page is read
- **THEN** after the opening sentences, a section covers the data-driven push, the original Flashpoint, and the rewrite, in that order, within 300 words

#### Scenario: Story links resolve
- **WHEN** the docs link check runs on the home page
- **THEN** its links into `docs/rewrite/` resolve to files in the repository

#### Scenario: No student named
- **WHEN** a mentor reviews the home page before merge
- **THEN** no student's name or GitHub handle appears on it, and the review is recorded in the change's tasks

### Requirement: Feature maturity labels
When the release labels a feature with a maturity label (such as robot pull "beta", Live CAN "experimental", or Anomalies "beta"), the docs SHALL show the same label at the top of every page about that feature, and in the support matrix. The README and the Why page SHALL NOT mention a labelled feature without its label. The one exception is the lead-in quoted from the original Flashpoint README (see "README is an overview and entry point"), which keeps its words and carries no label.

#### Scenario: Anomalies labelled beta
- **WHEN** the Anomalies view shows a "beta" label
- **THEN** the Anomalies view reference, the triage how-to, the support matrix and the Why page all show "beta" wherever they mention Anomalies

#### Scenario: Quoted lead-in is exempt
- **WHEN** the README's maturity labels are checked
- **THEN** the lead-in's "detect anomalies" passes without "beta", and any other README line that mentions anomalies without "beta" fails the unit test run, naming the line
