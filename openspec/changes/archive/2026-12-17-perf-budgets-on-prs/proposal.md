## Why

The `perf` job has been red on every `development` push since #167 merged, and nobody saw it until after the fact: the job is skipped on pull requests, so #167 and #169 merged without it ever running (#173). Two of the failures are the activity journal's 5 MB budget, 200 ms in the spec. CI measures 0.25–0.35 s, and the reader has grown since the budget was set: #169 gave it the full import history for the Imports view and added a label to every warning (#172). The budget was written before the code and never measured on a runner, so the right move is a budget that holds on CI with headroom, not a rewrite of the reader before the 0.3.0 beta.

Roadmap: MVP public release (#68), M3 (0.3.0). It touches `docs/rewrite/05-target-architecture.md` only through the specs it changes; no D-decision changes. Pitfalls fixed: none from `03-pitfalls-and-performance.md`.

## What Changes

- The import-activity budget for `GET /api/activity` on a 5 MB journal goes from 200 ms to 500 ms. The reader's cold read of a 5 MB journal is held to the same 500 ms.
- The two frozen budget tests (`tests/test_activity_reader.py::test_cold_read_of_five_megabytes`, `tests/web/test_activity_api.py::test_five_megabyte_journal_answers_in_time`) change their limit to match. Josh, as mentor, authorized this test edit when he asked for the change (2026-12-17).
- The `perf` job runs on pull requests that change code, as well as on pushes to `development`. It stays non-blocking (`continue-on-error`) and outside `ci-ok`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `import-activity`: "Served activity state" changes its 5 MB answer budget from 200 ms to 500 ms.
- `ci-quality-gates`: "The required check covers every blocking job" gains that the perf job runs on code pull requests while staying outside the required check.

## Non-goals

- Making the reader faster. If 500 ms turns out too slow on a team laptop during an event, that's a new issue with a measurement, not this change.
- `tests/test_theme.py::test_derivation_and_validation_stay_under_20_ms` (20.5 and 21.7 ms on CI). It's an older budget that sits at its limit; it stays as it is and gets its own issue if it keeps failing now that PRs show it.
- Making the perf job blocking, or adding perf runs on Windows or macOS.
- The `import-status` audit budgets (500 ms per event, 2 s for 300 matches), which pass today.

## Impact

- `openspec/specs/import-activity/spec.md`, `openspec/specs/ci-quality-gates/spec.md` (deltas).
- `.github/workflows/ci.yml`: the `perf` job's `if:` and its comment.
- Two budget tests in `tests/`, plus any workflow test that pins the `perf` job's condition.
- About 4–5 more minutes of Linux runner time on each code pull request. The job fetches the corpus through `gh` with the workflow token, which works for pull requests from branches in this repository (there are no fork PRs: collaborators only).
- No change to the app, the lake, the CLI, or the release workflow.
