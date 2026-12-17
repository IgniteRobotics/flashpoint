## 1. Activity budget (#172)

- [ ] 1.1 Change the limit in `tests/web/test_activity_api.py::test_five_megabyte_journal_answers_in_time` and `tests/test_activity_reader.py::test_cold_read_of_five_megabytes` from `0.2` to `0.5` (scenario "Five-megabyte journal", design D-a, D-c). Change nothing else in either file: this is the frozen-test edit Josh authorized as mentor on 2026-12-17; name it in the PR body. Verify `git diff tests/` shows only those two numbers, and `PYENV_VERSION=flashpoint poetry run pytest -m perf tests/test_activity_reader.py tests/web/test_activity_api.py` passes locally
- [ ] 1.2 Check that no code or docs page still states the 200 ms activity budget. Verify `grep -rn "200 ms" src docs openspec/specs/import-activity` finds nothing about the activity answer (the main spec changes at archive)

## 2. Perf job on pull requests (#173)

- [ ] 2.1 Test first: add `tests/test_ci_perf_job.py` that reads `.github/workflows/ci.yml` and checks scenarios "Perf runs on a code pull request" (the `perf` job's `if:` doesn't exclude `pull_request` and still requires `needs.changes.outputs.code == 'true'`), "Docs-only pull request skips perf" (the same `code` condition) and "Missed budget doesn't block" (`continue-on-error` is true and `perf` isn't in `ci-ok`'s `needs`) (design D-f). Verify it fails on today's `ci.yml` for the `pull_request` exclusion only
- [ ] 2.2 Change the `perf` job's `if:` to `needs.changes.outputs.code == 'true'` and rewrite its comment to say why it runs on PRs: a missed budget shows on the PR that caused it (design D-d, D-e). Verify 2.1 passes and `poetry run pytest tests/test_package.py tests/test_docs_workflow.py tests/tools/test_manual_workflows.py tests/tools/test_first_run_smoke.py` passes
- [ ] 2.3 Update the developer guide's CI table row for `perf (budgets, non-blocking)` (`docs/guide/under-the-hood/developer-guide.md`): it runs on code pull requests and on pushes to `main` and `development`. Verify `poetry run pytest tests/test_docs.py` passes and the strict docs build passes

## 3. Wrap-up

- [ ] 3.1 `docs/rewrite/`: confirm no decision or design there states the activity budget or the perf trigger (design Context). If one does, update it. Verify by `grep -rn -iE "perf|200 ms" docs/rewrite` and record the result here
- [ ] 3.2 Add a `Changed` line to `CHANGELOG.md`'s `Unreleased` section only if a user-visible behavior changed; this change is CI and a budget, so expect none. Record the decision here
- [ ] 3.3 Open the PR into `development` with `Closes #172` and `Closes #173`. Verify the `perf` job runs on that PR (it changes `ci.yml` and `tests/`) and the two activity tests pass in it; record the measured times here. `ci-ok` must pass whatever the perf job's result
- [ ] 3.4 Run `PYENV_VERSION=flashpoint poetry run pytest`, `ruff check .`, `mypy` and `openspec validate perf-budgets-on-prs --strict`; verify all pass, then run `openspec archive perf-budgets-on-prs` as the PR's last commit and verify `openspec/specs/import-activity/spec.md` reads 500 ms
