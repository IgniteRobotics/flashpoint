## Context

See proposal.md for the motivation. The current state that shapes the approach:

- **Static export is Replay only.** `flashpoint report --static` writes the app shell plus one `data/<match>.js` per match. Each file is a script, not JSON, so the export opens from `file://`, where `fetch` is blocked. `shell.js` decides the mode from `window.FP_MODE` or the `file:` protocol. `FP.view({... needsApi: true})` hides History and Anomalies in static mode.
- **History and Anomalies run on the server.** Both go through `FP.api(path, params)` to `web/api.py`, which runs parameterised DuckDB queries over gold and the meta snapshots (`views/queries.py`). The endpoints are `filters`, `summary`, `trend`, `devices`, `unit`, `match` and `anomalies`. Filtering happens in SQL. lifetime-trends "Filters run as queries" forbids loading the whole table into the browser.
- **Decisions this touches.** D7 and ADR-0013 make History served-only ("the static export carries Replay only and hides History"). D6 and ADR-0006 (amended) define the static Replay export. This change departs from D7 and ADR-0013 for static exports, so it adds ADR-0020. D1 (Parquet + DuckDB), D10 (anomaly v1) and D11 (serial identity) are unchanged. The export reads what they produce.
- **The hosted demo** is built nightly from `development` by `tools/docs-media.py demo`. It exports the whole docs sample lake, which is the corpus groups (`SAMPLE_GROUPS`) plus `samples-v1` Q73 and Q89. The media lake needs E10 for the "Incomplete log is captured as such" scenario, so E10 can't simply leave the sample lake.
- **Sample data.** `samples-v1` is a GitHub release of zipped logs plus SHA256SUMS, with hashes pinned in `EXTRA_SAMPLES`. As of 2026-12-14, the DataVault lake holds GACMP, GADAL, GASUW and JOHNSON only. The GRITS and STING (2026 off-season) logs aren't in the lake, on DataVault or on Drive, so the samples come from JOHNSON (Josh, 2026-12-14).
- **Docs content.** `mvp-documentation` is still unarchived and owns the Why, FAQ, demo and media requirements this change modifies.

## Goals / Non-Goals

**Goals:**
- Static History and Anomalies that answer exactly as served mode does for the exported matches, with a test that fails when the two drift.
- The views stay unaware of the mode, apart from the features that need a server (triage, launch, windowed detail).
- A demo lake separate from the media lake, so each holds what its consumer needs.
- Docs prose whose facts can be checked against the repo, with no student named.

**Non-Goals:**
- Making static mode a general offline backend. It covers only the endpoints History and Anomalies call.
- Changing History or Anomalies behaviour in served mode.
- Re-tuning detection for the new sample matches.

## Decisions

### D1. Static mode answers `FP.api` in the browser from exported rows

The export writes `data/history.js` and `data/anomalies.js`.
- `history.js` holds the gold feature and usage rows for the exported matches, the unit and slot tables, and the temperature limits.
- `anomalies.js` holds the detection output for all three sensitivities, the triage records, and each anomaly's evidence series.

A new `static-api.js` implements the same endpoints as `web/api.py`, over those rows. In static mode, `FP.api` calls it in place of `fetch`, so `history.js` and `anomalies.js` (the views) keep a single code path.

*Alternatives considered:*
- **Pre-render the API responses for every reachable filter combination.** Rejected. The combinations multiply: filter values × metric × by-unit/slot × unit. A small demo lake already gives about 700 trend responses, past the 15 MB demo budget, and a season export grows worse.
- **DuckDB-WASM in the page.** Rejected. Its bundle alone is above the 15 MB budget, and it adds a large vendored binary to a front end that ADR-0013 keeps small.
- **Static History with only the "all" filter.** Rejected. The demo's point is to show History working, and filters are most of what History does.

### D2. Parity test, not shared code

Python (served) and JavaScript (static) now implement the same answers. A Chromium test builds a corpus lake from `2026-gacmp-q7` and `2026-gacmp-e10`, serves it, and exports it static. It then calls each endpoint both ways over a fixed matrix:
- every metric, both by-unit and by-slot;
- each filter value alone;
- one season with one event;
- all three sensitivities.

It compares the JSON, with floats to 3 significant figures, matching the payload rounding rule. The metric list comes from the server's metric catalogue, so a metric added in Python without static support fails the test. This is the ADR-0013 consequence ("covered by Chromium tests served and from file://") made explicit.

### D3. Data shape and budget

Rows are written column-wise (one array per field, with dictionary-coded strings), the way Replay payloads already are. That keeps a season of 60 matches × 3 phases × 23 slots (about 4,100 rows) under 1 MB. Anomaly evidence series are the per-match points the evidence chart already plots, not raw samples. The spec caps History and Anomalies data at 5 MB for the synthetic season. The export reads gold and meta only, never silver or raw logs.

**Budgets:** the extra export work is at most 5 s and 1 GB peak memory for the synthetic season, measured in the existing perf marker job. In the browser, a filter change takes under 2 s for a season (spec), measured in the Chromium test on the synthetic season.

### D4. Mode gating stays in the views

Triage buttons, "Open in AdvantageScope" and windowed detail already check `MODE.static` or the server's capabilities. Static mode drops `needsApi` for History and Anomalies only. Setup and Live CAN keep it. The header snapshot line ("snapshot · <export date>") comes from the export's index. Its date is the export's local date, with no machine path.

### D5. Separate demo lake

`tools/docs-media.py` builds two lakes from the same fetched inputs:
- **media lake:** the `samples-v2` matches, plus only the corpus groups a manifest entry needs for a state real samples can't be relied on to show: E10's incomplete hoots for the troubleshooting shot, and the separate quarantine lake. Every view shot and flow uses `samples-v2` matches;
- **demo lake:** the `samples-v2` matches only.

`DEMO_MATCHES` becomes the `samples-v2` keys. Every corpus and `samples-v1` key leaves the demo. `samples-v1` is no longer fetched by the docs build. Its release stays published, because older docs versions' builds still fetch it. `check_demo_in_browser` gains History and Anomalies checks: units listed with lines, the BETA note shown, no triage actions.

### D6. `samples-v2` release

The samples are team 6829's JOHNSON matches (the 2026 Championship, Johnson division), Josh's call on 2026-12-14. GRITS and STING logs couldn't be found. The lake holds 10 JOHNSON sessions. Q96 is out, because it has hoots but no wpilog, so Replay can't align it. That leaves nine: `2026johnson_qm7`, `qm15`, `qm28`, `qm38`, `qm53`, `qm63`, `qm76`, `qm105` and `qm113`. Lake checks run on 2026-12-14 found:

- every one has an FMS-named wpilog with CAN inventory, two Pro hoots aligned by payload match at high confidence (spread under 0.4 ms), and all 18 mapped slots in gold with temperature;
- in every one, all 23 slots' samples start before the match and run at least 70 s past its end;
- Q15, Q38, Q53, Q76 and Q113 each carry one `incomplete-read` hoot, the power-off tail loss seen before (#17). The lost tail is after the match, but Replay shows these five with the incomplete marker;
- none has a brownout. The lowest battery proxy is 7.73 V, in Q63.

Anomalies in the JOHNSON window tell real stories. The intake roller rebooted in Q105 (SPEC HIGH) and then dropped CAN frames into Q113 (STEP and SIBLING). The intake extension stalled hot in Q76 against its sibling (SIBLING HIGH).

All nine go in, because DRIFT and STEP need a few matches of baseline, and History needs points to trend. The four clean matches (Q7, Q28, Q63, Q105) are the fallback if the incomplete markers read as bad data. The demo lake holds JOHNSON alone, so its anomalies won't match the full lake's. The GACMP-onset DRIFTs drop out, and SPEC and SIBLING findings remain. Single-event History shows no competition boundary. The boundary feature keeps its own tests and is not a demo check. The mentor zips them in the `samples-v1` layout (logs/ plus SHA256SUMS) with `tools/build-sample-bundle.py` or by hand, and publishes the `samples-v2` release. The hashes are pinned in `EXTRA_SAMPLES`, so a damaged download fails the build by name.

### D7. Docs prose

- **Home:** the story section is about 300 words, sourced from `docs/rewrite/README.md` and `02-branch-survey.md`:
  - 2024: the seed, with datalog → CSV, one metrics table, and Streamlit;
  - 2025: hoot support with a Windows-only converter, plus a Docker puller and Drive backup;
  - by October 2026, main no longer ran as written, and two competing architectures had grown up;
  - the rewrite: a Parquet + DuckDB lake, the official readers, units by serial, one offline app.

  The data-driven framing stays on Flashpoint: robot and motor health, with a concrete decision (which motor to swap, and when). It doesn't mention other team projects (Josh, 2026-12-14). Rewritten pages use "device" (#124).
- **Why:** rewritten plainly, then audited with the `avoid-ai-writing` skill. The audit's findings are fixed, and the result is recorded in tasks.
- **FAQ:** facts as of 2026-12-14, re-checked at the release that ships this change:
  - the original 2024–2025 code had student contributors (about 40 % of its commits);
  - the 2026 rewrite was written almost entirely by one mentor, with Claude Code: 405 of 408 non-merge commits, 402 with a Claude co-author trailer;
  - every change went through an OpenSpec spec, tests and a PR with an AI disclosure;
  - students contribute through issues and the spec-driven loop, under the AI use standard's tiers;
  - the standard applies to mentors too.

  The answers give rough shares ("almost all"), with the counts in a dated sentence, so the counts age visibly instead of silently.

## Risks / Trade-offs

- **JS and Python answers drift** → the D2 parity test runs in the browser test job on every PR, and its metric list comes from the server.
- **The demo goes over 15 MB with History and Anomalies data** → the existing budget check fails the deploy. Nine JOHNSON Replay payloads are about 1.1 MB each in the full lake (about 10 MB), so the demo should land near 12 MB. If it goes over, drop the incomplete-marker matches first (D6).
- **The nine zips are about 1.6 GB** (wpilog 53–91 MB plus hoots 73–130 MB per match), and the nightly docs build would download them every run → cache the samples folder in `docs.yml`, keyed on the `EXTRA_SAMPLES` hashes. Ingesting nine matches adds minutes to the docs build; that is accepted.
- **The nightly docs deploy breaks if `DEMO_MATCHES` names `samples-v2` keys before the release exists** → publish `samples-v2` before the commit that switches the demo (Migration plan).
- **A static USB export now carries triage notes and the anomaly list** → the same people already see them on a shared serve. The USB-stick how-to says so. The demo lake is fresh, so it has no triage notes.
- **FAQ figures go stale** → the figures sit in a dated sentence, and a release-checklist task re-checks them.
- **The modified `project-documentation` requirements exist only in `mvp-documentation`'s delta** → archive `mvp-documentation` first. If it is still open when this change is ready, archive this change afterwards and re-run `openspec validate`. *Resolved 2026-12-14:* `mvp-documentation` had 13 tasks left, gated on the 0.3.0 release, so Josh chose to fold this change's `project-documentation` requirements into its delta (ADDED requirements take the new text; "Hosted Replay demo" becomes "Hosted demo"; the docs-home story is added). This change then archived with `anomaly-review`, `lifetime-trends` and `match-reports`.
- **Departing from D7 and ADR-0013** → ADR-0020 records it, and ADR-0013 gains an "Amended by" link.

## Migration Plan

1. Publish `samples-v2`, then land the code and docs. Nightly `dev` picks up the new demo.
2. Rollback: revert the PR. `samples-v2` can stay published, since nothing reads it after a revert.
3. Static exports made before this change keep working as Replay only. Re-exporting adds History and Anomalies. There is no lake migration.
