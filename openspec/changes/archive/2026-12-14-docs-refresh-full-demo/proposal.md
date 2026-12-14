## Why

The docs never say why Ignite built Flashpoint. The Why page opens with dramatised stories that read as generated copy. The FAQ is silent on who wrote the code and how AI was used, which other FRC mentors will ask. The hosted demo is Replay only, includes two bad-data matches (P2, E10) and lacks the newest 2026 logs, so visitors never see History or Anomalies, the reason to keep a lake.

Roadmap: none. This follows up on `mvp-documentation` after the roadmap. It fixes no pitfall from `03-pitfalls-and-performance.md`. Issue #164.

## What Changes

- **Docs home** tells Ignite's push toward data-driven decisions, the original Flashpoint (2024–2025) and the 2026 rewrite, with facts from `docs/rewrite/` and no student names.
- **Why Flashpoint** is rewritten plainly: the three-stories opener goes; claims, evidence, limits and links stay.
- **FAQ** gains two answers, drafted from repo facts: who writes the code (mentors and students), and how AI was used under Ignite's AI use standard.
- **Static export gains History and Anomalies, read-only.** `flashpoint report --static` writes the History and Anomalies data for the exported matches. Both views work from disk with no server, using the shared filters. Triage actions, the AdvantageScope launch and windowed detail stay served-only. A USB-stick export gets these views too.
- **Hosted demo**:
  - drops P2 and E10;
  - replaces every sample with nine 2026 Championship (JOHNSON) matches, from a new `samples-v2` release;
  - shows Replay, History and Anomalies.

  The docs screenshots use the same JOHNSON matches.
- Rewritten pages say "device", not "pit laptop" (#124's rule; the sweep stays there).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `project-documentation` (folded into `mvp-documentation`'s delta on 2026-12-14, so it reaches the main spec when that change archives):
  - a new docs-home story requirement;
  - the Why page requirement drops the three stories;
  - the FAQ list gains mentor contributions and AI use;
  - the hosted demo becomes a three-view demo with the new sample set (renamed from "Hosted Replay demo");
  - generated media use the `samples-v2` matches.
- `match-reports`:
  - static mode includes History and Anomalies;
  - a new requirement defines the static History and Anomalies snapshot and its size budget.
- `lifetime-trends`: "Filters run as queries" applies to served mode. Static mode filters the exported rows in the browser.
- `anomaly-review`: the Anomalies view, its beta note and its navigation badge are present in static mode, read-only, as a snapshot.

## Impact

- **Code**:
  - `src/flashpoint/report/export.py` (static data for History and Anomalies);
  - `src/flashpoint/web/static/shell.js` (static data source behind `FP.api`);
  - `views/history.js` and `views/anomalies.js` (static mode, no triage);
  - a shared filter-and-aggregate module, kept in parity with the served queries.
- **Tools**: `tools/docs-media.py`: a JOHNSON-only demo lake, the `samples-v2` fetch, browser checks for all three demo views.
- **Docs**: `index.md`, `why.md`, `faq.md`, `demo.md`, the USB-stick how-to, the History and Anomalies view references.
- **Release asset**: a new `samples-v2` GitHub release with zipped logs and SHA256SUMS. The matches are picked; a mentor publishes them.
- **Tests**: static parity (browser aggregation equals the served API on the corpus lake), the demo check, the FAQ list check, the static-export lake-path check.
- **Sequencing**: the `project-documentation` requirements modified here existed only in the unarchived `mvp-documentation` delta, so on 2026-12-14 (Josh's call) they were folded into that delta and this change archived with the other three capabilities.

## Non-goals

- Setup and Live CAN in a static export. Both need a live server or robot.
- Triage, or any other write, from a static export.
- DuckDB-WASM in the browser.
- The README. It keeps its current overview. Only the docs home gets the story.
- The site-wide "device" wording sweep. That stays on #124.
- New anomaly rules, History metrics or Replay features.
