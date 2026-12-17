## Context

See proposal.md for why. Current state:

- `.github/workflows/ci.yml`'s `perf` job runs `pytest -m perf -s` on Linux (Python 3.12) after fetching the corpus. Its condition is `github.event_name != 'pull_request' && needs.changes.outputs.code == 'true'`, and it has `continue-on-error: true`. `ci-ok` doesn't list it in `needs`.
- `changes.outputs.code` is true for any change outside `docs/`, `openspec/`, `media/`, `.claude/` and Markdown outside `src/` and `tests/`: so `src/`, `tests/`, `tools/`, workflows and `pyproject.toml` all count.
- The two activity budgets, measured on the GitHub Linux runner:

| Test | Budget | 6a8aa80 | 2d9e431 attempt 1 | 2d9e431 attempt 2 |
|---|---|---|---|---|
| reader, cold read of 5 MB | 0.2 s | 0.29 s | 0.29 s | 0.25 s |
| `GET /api/activity` on 5 MB | 0.2 s | under 0.2 s | 0.35 s | 0.30 s |

- No test pins the `perf` job's condition today (checked `tests/test_package.py`, `tests/test_docs.py`, `tests/test_docs_workflow.py`, `tests/tools/test_first_run_smoke.py`, `tests/tools/test_manual_workflows.py`).
- No D1–D11 decision or ADR covers CI triggers or these budgets; nothing here deviates from one.

## Goals / Non-Goals

**Goals:**
- A budget the Linux runner meets with room to spare, still tight enough to catch a reader that doubles in cost.
- A budget miss shows on the pull request that caused it.

**Non-Goals:**
- Changing how the reader parses the journal.
- Moving any perf test into a blocking job.

## Decisions

**D-a. 500 ms for a 5 MB journal.** The worst CI measurement is 0.35 s, so 500 ms leaves about 40 % headroom. The budget covers the cold answer only: the first request after `serve` starts, or after the journal rotates. The reader keeps its place in the file and the machine checks are cached, so the browser's later polls cost about 1 ms (measured while applying, 2026-12-17: a cold `snapshot()` spent about half its time parsing the journal and half on the first owlet check; the second call took 1–2 ms).
- *Alternative: 400 ms.* About 14 % over the worst run: the next noisy runner fails it, and a budget that fails on noise gets ignored.
- *Alternative: 1 s.* Hides a reader that gets three times slower, which is the regression the budget exists to catch.

**D-b. The budget is measured on the Linux CI runner.** The spec says so. A team laptop at an event may be faster or slower; the runner is the one machine every change is measured on, so it's the reference.

**D-c. The reader's cold-read test uses the same 500 ms.** The API answer is the reader's state plus the cached machine checks, so the reader is most of the answer's time; holding both to one number keeps them consistent. Only the limit changes in each frozen test: the journal fixture, its size and the other assertions stay as they are. Josh authorized this edit as mentor (2026-12-17).

**D-d. The trigger is the existing `code` filter, not a new `src/`-only filter.** The request was "src changes"; `code` is a superset of `src/`. It also covers `tests/` (a PR that edits a budget test should run it), `pyproject.toml` (a dependency bump can move a budget, so Dependabot PRs get measured too) and `tools/`. A separate `src` output would be a second filter to keep in sync with the first for little saving.
- *Alternative: a `src` output on the `changes` job.* Skips perf on test-only and dependency PRs, which are exactly the ones that change a budget without touching `src/`. Rejected.
- Cost: one Linux job of about 4–5 minutes per code PR (corpus and owlet are cached). The workflow's `concurrency` group already cancels a PR's older run on a new push.

**D-e. Non-blocking stays as it is.** `continue-on-error: true` stays on the job and `ci-ok`'s `needs` don't change, so a failed perf job shows as failed on the PR without failing the required check. `ci-ok` doesn't wait for perf, so it never slows a merge.

**D-f. The CI half is tested first in a new file.** `tests/test_ci_perf_job.py` reads `ci.yml` and checks the three spec scenarios statically: the condition no longer excludes `pull_request` and still requires `changes.outputs.code == 'true'`, `continue-on-error` is true, and `perf` is not in `ci-ok`'s `needs`. It fails on today's `ci.yml` (the `pull_request` exclusion). A new file keeps the test freeze intact.

## Risks / Trade-offs

- [The theme budget (20 ms, measured at 20.5 and 21.7 ms) will now show red on most code PRs] → Out of scope by design (proposal Non-goals). If it fails on more than a couple of PRs, file an issue to raise it with its own measurement rather than letting authors learn to ignore the job.
- [500 ms is still too slow for an event laptop under load] → It's paid once per `serve` start, not per poll (D-a), so a slow laptop delays the import indicator's first state, nothing after. The spec measures on CI. A field report with a laptop measurement becomes its own issue (reader performance), not a budget bump.
- [Local runs don't show the budget] → On a loaded laptop the same test measured 0.66–1.04 s (load average 11 on 8 cores, 2026-12-17). The CI run on the PR is the check (task 3.3), as D-b says.
- [The corpus fetch needs `GH_TOKEN` on PRs] → Same-repo PR runs get the workflow token with `contents: read`, which is what `fetch-corpus.py` uses on pushes. Collaborators-only PRs mean no fork runs without the token.

## Migration Plan

Merge into `development`. The `perf` job runs on this change's own PR (it edits `ci.yml` and `tests/`), which checks the new trigger. Rollback is reverting the `if:` line; the budget numbers revert with the spec.
