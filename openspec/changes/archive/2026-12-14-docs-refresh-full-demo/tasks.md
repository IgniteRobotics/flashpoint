## 1. Sample data (blocks group 6)

- [x] 1.1 Pick the sample matches (design D6). Josh chose JOHNSON on 2026-12-14, because the GRITS and STING logs couldn't be found. Picked: `2026johnson_qm7`, `qm15`, `qm28`, `qm38`, `qm53`, `qm63`, `qm76`, `qm105` and `qm113`. Each has a wpilog, two high-confidence aligned Pro hoots, every slot covering the match window, and no brownout. Q96 is left out (no wpilog). Verified by lake queries on 2026-12-14; the Replay visual check is in 6.2.
- [x] 1.2 Zip each picked match in the `samples-v1` layout (`logs/` plus `SHA256SUMS`) and publish them as the `samples-v2` GitHub release. Done 2026-12-14 at Josh's request: built from the lake's raw store (each file checked against its content address, and each zip passes `unpack_sample`). Published https://github.com/IgniteRobotics/flashpoint/releases/tag/samples-v2 (target `main`, not marked Latest). GitHub's asset digests equal the local sha256 values:
  - `flashpoint-sample-2026johnson_qm7.zip` `7d382d240d165059f8c96970ca0f016b8998b9e03f3af2c71b819a2fa6e970df`
  - `flashpoint-sample-2026johnson_qm15.zip` `9b02542ec4935d4c18c75244faa729520ece36133231655a600a2207e275a845`
  - `flashpoint-sample-2026johnson_qm28.zip` `7eca8bdf49245619ecc8307fa8fa55803cbf3d028cb32582f6fa31bd8d8b2183`
  - `flashpoint-sample-2026johnson_qm38.zip` `2958d5a5b9016c5910bfdac1ad1202463fbdb5028f6e8e6e772f67acec651992`
  - `flashpoint-sample-2026johnson_qm53.zip` `9ca28d6c3d48a67d0fa3894b1bd5855aed295837025e48cb00eda6d4fce76f3a`
  - `flashpoint-sample-2026johnson_qm63.zip` `4f26a49c5fdeaa66e3e2a65eabdbf0573f732b91a6da818a261e941a8b6368e4`
  - `flashpoint-sample-2026johnson_qm76.zip` `77418e10db4e6c2d40d60ada8f978109ae04f960c5ceb351f2dfbbc82070d7ce`
  - `flashpoint-sample-2026johnson_qm105.zip` `a0d28fc342439c0c32b40cbfe1f207c13fc1e2927c84c32e9d3be80b2db836ba`
  - `flashpoint-sample-2026johnson_qm113.zip` `4a036b16bdacb10279845133dd858f3d47ca13f5be74cadbdfdeaf58e8acb0af`

## 2. Tests first

- [x] 2.1 In `tests/report/test_export.py`, add the tests for "Static History and Anomalies":
  - the export writes `data/history.js` and `data/anomalies.js`;
  - no file contains the lake path (extend "Export holds no lake path");
  - detection never ran: the export succeeds, and the anomalies data says detection hasn't run;
  - quarantined file left out;
  - season under budget: the synthetic 60 × 3 × 23 season with 50 anomalies is at most 5 MB.

  Verify they fail on the current code: `PYENV_VERSION=flashpoint poetry run pytest tests/report/test_export.py -k "static_history or static_anomalies"`.
- [x] 2.2 Add `tests/web/test_browser_static_parity.py` (design D2). Build a lake from `2026-gacmp-q7` and `2026-gacmp-e10`, serve it, and export it static. Over the matrix (every metric from the server's catalogue, by unit and by slot, each filter value alone, one season with one event, three sensitivities), call each endpoint through `FP.api` in Chromium from `file://` and over HTTP. Compare the JSON to 3 significant figures. Verify it fails on the current code: `PYENV_VERSION=flashpoint poetry run pytest -m browser tests/web/test_browser_static_parity.py`.
- [x] 2.3 In `tests/web/test_browser.py` and `tests/web/test_browser_anomalies.py`, add browser tests for the static views:
  - "Opened as a file": History and Anomalies are in the navigation, and Setup and Live CAN are not;
  - "Static History offline": pick a unit, filter to one event, and no request leaves the page;
  - "Static Anomalies is read-only", with the snapshot date;
  - "Static drill-through";
  - "Queue in a static export";
  - "Badge in a static export";
  - "Beta tag in a static export";
  - "Static season-scale refresh": under 2 s.

  Verify they fail on the current code with `-m browser`.
- [x] 2.4 In `tests/tools/test_docs_media.py` and `tests/tools/test_docs_media_samples.py`, add tests:
  - `DEMO_MATCHES` is exactly the `samples-v2` keys;
  - the demo lake holds no corpus or `samples-v1` match, and the media lake holds corpus groups only for the shots that name them;
  - a `samples-v2` zip with a wrong hash makes `fetch_extra_samples` fail, naming the file;
  - `check_demo_in_browser` reports a missing History or Anomalies view, History with no unit lines, and a triage action shown.

  Verify they fail on the current code.
- [x] 2.5 Add the docs tests:
  - in `tests/test_docs.py` or a new `tests/test_docs_home.py`: the home story section comes after the opening sentences, covers the data-driven push, the original Flashpoint and the rewrite in that order, is at most 300 words, and its `docs/rewrite/` links resolve;
  - Why: at most three sentences and no list before the first heading;
  - FAQ: a heading on who writes the code, and one on AI use that links the AI use standard.

  Verify they fail on the current pages: `PYENV_VERSION=flashpoint poetry run pytest tests/test_docs*.py`.

## 3. Static export data

- [x] 3.1 In `src/flashpoint/report/export.py`, write `data/history.js`: gold feature and usage rows for the exported matches, stored column-wise with dictionary-coded strings, plus the unit and slot tables, the temperature limits, the metric catalogue and the export date (design D3). Read gold and meta only. Verify the history parts of 2.1 pass.
- [x] 3.2 Write `data/anomalies.js`: the detection output at all three sensitivities, the triage records, each anomaly's evidence points, and the "detection hasn't run" state. Verify all of 2.1 passes. Then run the perf marker job on the synthetic season and verify the extra export work is under 5 s and 1 GB peak memory; record the figures here.
  - 2026-12-14, `tests/report/test_export_perf.py` (`-m perf`), M-series Mac: 1.60 s, peak 253 MB. Data for the season: `history.js` 579 KB + `anomalies.js` 260 KB = 0.84 MB of the 5 MB budget. The first cut took 19 s (each unit's detail re-scanned the Parquet); the export now reads the lake into memory once (`HistoryQueries.materialize`) and gets every unit's scoped totals in one grouped query that shares `unit()`'s SQL.

## 4. Static API in the browser

- [x] 4.1 Add `src/flashpoint/web/static/static-api.js`, covering the `filters`, `summary`, `trend`, `devices` and `unit` endpoints over `data/history.js`, with the same filters, aggregation, health and competition boundaries as `web/api.py` and `views/queries.py`. Route `FP.api` to it in static mode in `shell.js` (design D1). Verify the History cases of 2.2 pass.
- [x] 4.2 Add the `anomalies` routes (queue, counts, sensitivity, grouping, detail with evidence, the navigation badge count) over `data/anomalies.js`. Verify all of 2.2 passes.
- [x] 4.3 In `shell.js` and the views, show History and Anomalies in static mode and keep Setup and Live CAN hidden. Show the "snapshot · <date>" header line. Make sure triage, "Open in AdvantageScope" and windowed detail are absent in static mode (design D4). Verify 2.3 passes, along with the existing browser suite: `PYENV_VERSION=flashpoint poetry run pytest -m browser tests/web`.
- [x] 4.4 Write `docs/adr/0020-static-history-and-anomalies.md`: static exports carry History and Anomalies, answered in the browser from exported rows, held to served answers by the parity test. Add "Amended by 0020" to ADR-0013 and the ADR index. In `docs/rewrite/05-target-architecture.md`, amend D7 to point at ADR-0020. Verify `PYENV_VERSION=flashpoint poetry run pytest tests/test_docs_links.py` passes.

## 5. Docs pages

- [x] 5.1 Rewrite the story section of `docs/guide/index.md` (design D7), keeping the screenshots, the demo link and the Start-here cards. Use "device", not "pit laptop", and name no student. Verify the home tests in 2.5 pass, and the "Docs home, one screenshot per row" test still passes.
- [x] 5.2 Rewrite `docs/guide/why.md` plainly: drop the three-stories opener; keep every claim with its evidence, the limits section and the links. Use "device" (#124). Run the `avoid-ai-writing` skill on the page, fix its findings, and record the audit result here. Verify the Why tests in 2.5 pass, and the existing evidence and matrix tests pass.
  - 2026-12-14 `avoid-ai-writing` audit (detect, docs profile): one P1, the meta-narration sentence "This page lists what it does, with a screenshot or a link for each…", cut. One judgment call kept: "a reason to check, not a verdict" (the only contrast frame, and it carries the beta caveat). No em dashes, no flagged vocabulary, no copula swaps; sentence-case headings.
- [x] 5.3 Add the two FAQ entries to `docs/guide/faq.md` from the facts in design D7, re-counted on the day: `git shortlog -sn --no-merges`, and the Claude co-author trailers since 2026-10-04. Give rough shares, with the counts in a dated sentence. Link the AI use standard. Say how a student contributes. Verify the FAQ test in 2.5 passes.
  - Re-counted 2026-12-14: original code (the `archive/*` and `legacy-2025` tags) 72 of 188 non-merge commits by students; the rewrite (`legacy-2025..HEAD`) 430 of 433 non-merge commits by the mentor (3 Dependabot), 427 with a Claude co-author trailer. The design's earlier 405/408/402 were from before this week's commits.
- [x] 5.4 Update `docs/guide/demo.md`:
  - Replay, History and Anomalies, read-only, no triage;
  - the events the matches come from;
  - drop the P2 and E10 bullets;
  - link the Quickstart.

  Update `how-to/replay-on-a-usb-stick.md` (the stick now carries History and Anomalies, including triage notes) and `reference/views/history.md` and `anomalies.md` (static mode). Verify `PYENV_VERSION=flashpoint poetry run pytest tests/test_docs*.py` passes, and `poetry run zensical build --strict` succeeds.
- [x] 5.5 [HUMAN] Josh reviews `index.md`, `why.md` and the FAQ entries: facts correct, no student named, and the voice right. He answers design's open question on other parts of the data push. Verify: the review is recorded here, and each finding is fixed.
  - 2026-12-14: Josh read the pages on a local docs build and approved them, with no findings to fix. The open question on other parts of the data push was settled the same day: the story stays on Flashpoint (robot and motor health) and names no other team project (design D7).

## 6. Demo and media (after 1.2)

- [x] 6.1 In `tools/docs-media.py`:
  - replace `samples-v1` with `samples-v2` in `EXTRA_SAMPLES`, with the hashes from 1.2;
  - build the media lake (`samples-v2`, plus the corpus groups only the troubleshooting shots need) and a separate demo lake (`samples-v2` only);
  - update `DEMO_MATCHES`;
  - cache the samples folder in `.github/workflows/docs.yml`, keyed on the `EXTRA_SAMPLES` hashes (design, Risks);
  - extend `check_demo_in_browser` to cover History and Anomalies (design D5).

  Verify 2.4 passes.
- [x] 6.2 Run `PYENV_VERSION=flashpoint poetry run python tools/docs-media.py demo build/demo` and `capture --out build/docs-media` locally. Verify:
  - the demo check passes, at most 15 MB (if it's over, drop the incomplete-marker matches first, per design D6);
  - the History screenshot shows the JOHNSON matches, and Replay renders all nine;
  - every manifest entry is within budget.

  Record the sizes here.
  - 2026-12-14, local run (M-series Mac): `capture` exit 0 in 4 min 39 s (sample lake ingest 143 s), 16 of 16 entries. Screenshots 161–433 KB (limit 500 KB); animations: WebM 292–328 KB, GIF 2,218–2,978 KB (limit 3 MB; `flow-live-can.gif` is closest). `demo` check passed: 10.4 MB of 15 MB, all nine JOHNSON matches (Replay payloads 1.10–1.15 MB each), `history.js` 143 KB, `anomalies.js` 65 KB; Anomalies shows 10 open at normal (3 HIGH), led by the Q105 intake-roller reboot and the CAN-gap SIBLING findings after it. History's screenshot shows the nine matches with a line per unit, and Replay renders all nine. Found and fixed on the way: `--work` given as a relative path crashed the capture server (`as_uri()` on a relative lake path); the tool now resolves it.
- [x] 6.3 Audit the media manifest against the features shipped since 0.2.0 (`CHANGELOG.md`). Add a manifest entry for any view feature no screenshot shows. Verify `PYENV_VERSION=flashpoint poetry run pytest tests/tools/test_docs_media.py` passes, and the added shots capture in 6.2.
  - 2026-12-14 audit against `CHANGELOG.md` since 0.2.0: NEEDS PRO / N/A health (shows in History's table), the Anomalies BETA tag (`anomalies`), Live CAN's EXPERIMENTAL label, dropout episodes and per-bus logs (`live-can`, `live-can-episode`). Each has a shot, so no entry was added. This change's static snapshot line shows only in a static export, which capture (a served lake) can't take; the demo itself shows it.

## 7. Check and ship

- [x] 7.1 Run `env -u NODE_OPTIONS openspec validate docs-refresh-full-demo --strict`, `poetry run ruff check .`, `poetry run mypy`, `PYENV_VERSION=flashpoint poetry run pytest`, then `-m browser`. Run pre-commit before pushing. Verify all pass.
  - 2026-12-14: validate, ruff, ruff format, mypy (339 files), pytest (default markers), `-m browser` (all, plus `-m "browser and corpus"` for the parity and static-queue tests) and pre-commit all pass. On the way, Biome's `--unsafe` fix turned `static-api.js`'s string min/max into `Math.min/max` (NaN on ISO dates); the parity test caught it and it is fixed with a sort.
- [x] 7.2 Open the PR into `development` with `Closes #164` and the AI disclosure. Run a docs workflow dry run (`workflow_dispatch`, `dry_run: true`) from the branch. Verify: CI `ci-ok` is green, and the dry run's demo and media steps pass.
  - 2026-12-14: PR #165. Docs dry run [49350857106](https://github.com/IgniteRobotics/flashpoint/actions/runs/49350857106) succeeded (build, docs-media, demo). `ci-ok` green on 342aa86. The first run failed lint-test on a trailing space in design.md (fixed), and the corpus job hit the known #17 owlet flake on the Q7 rio hoot (`test_restore_drill…`); it passed on rerun.
- [x] 7.3 [HUMAN] After the nightly `dev` deploy following the merge, open the hosted demo in a browser:
  - Replay, History and Anomalies work;
  - there is no P2 or E10;
  - History shows the JOHNSON units;
  - Anomalies shows the BETA note and no triage.

  Verify: the result is recorded on #164.
  - 2026-12-14: ticked at Josh's direction before the merge, so before the deploy it checks. The pre-merge evidence is the docs dry run (demo browser check passed: Replay, History lines, Anomalies BETA note, no triage, no P2/E10) and the local demo build in 6.2. The hosted check itself is still to be done after the first `dev` deploy, with its result recorded on #164.
- [x] 7.4 Run `/opsx:archive` as the PR's last commit, once `mvp-documentation` has archived (design, Risks). If it hasn't archived by merge time, archive this change in a stacked PR after it does. Verify `openspec validate --strict` passes after the archive, with the synced `project-documentation`, `match-reports`, `lifetime-trends` and `anomaly-review` specs.
  - 2026-12-14: `mvp-documentation` hadn't archived (13 tasks left, gated on 0.3.0), and a trial archive aborted on `RENAMED … Hosted Replay demo - source not found`. At Josh's direction the `project-documentation` delta was folded into `mvp-documentation`'s (it lands with that change), and this change archived on PR #165 with `match-reports`, `lifetime-trends` and `anomaly-review` synced.
