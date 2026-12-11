## 1. M0: tracker hygiene (by 2026-11-21)

- [x] 1.1 Reconcile #13: untick P0 7.2 (unit walk deferred until new devices), P3 11.2 (only macOS ran) and P5 9.3 (first-pass tuning only); record live-can-health 7.3 as FAILED, blocked on #66; record ingest-retry 6.3's result or untick it; replace team-setup 4.3, 9.4 and the user-guide half of project-documentation 6.4 with a pointer to this change's group 8. Verify every ticked box in #13 has a recorded result in its change's design.md or an issue comment
  - Done 2026-11-15: also unticked ui-cross-tab-filters 6.3, history-shared-sparkline-scale 3.3 and ingest-retry-and-refresh 6.3 (ticked 2026-11-11 with no result on record); the three ticks left (P0 6.3, 6.4, team-setup 1.2) have results on #16 and in team-setup's tasks.md. Summary comment on #13
- [x] 1.2 Close the shipped epics, each with a comment saying what shipped and where open checks live: #16 (P0 exit met; 7.2 in #13), #25 (fix its dead OpenSpec link to the archived folder first; 5.3 in #13), #58 (shipped in PR #65), #22 (7.3 recorded FAILED, blocked on #66; the experimental label is group 5), #20 (P5 shipped; its MVP fixes moved to #77, the second tuning pass stays post-MVP with P5 9.3 in #13). Verify `gh issue list --label roadmap` no longer lists #16, #20, #22 or #25
  - Done 2026-11-15; also fixed #16's dead OpenSpec link
- [x] 1.3 Split #9 into child issues, "faults per match from hoot fault signals" first, each with its data source and `robot-side` label where it needs robot code; close #9 linking them. Verify the children appear as sub-issues of #68's post-MVP list or the project board's backlog
  - Done 2026-11-15: #86 faults (first), #87 firmware, #88 spin test, #89 batteries, #90 CAN utilisation and loop overruns, #91 current limits; sub-issues of #9 and in the board's Backlog
- [x] 1.4 Close #4 with an honest comment (the Linux owlet crash still happens; retries absorb it, run 43535094170; the gap moves to #71) and ask `mvp-documentation` (#84) for a Known-issues line; close #3 linking #71. Verify both are closed and #71 links back to them
  - Done 2026-11-15; Known-issues line requested on #84
- [x] 1.5 Reply on PR #32 thanking the contributor and explaining the collaborators-only sweep; land the #11 fix from it through a team branch with a `Co-authored-by` credit, test first (a failing test that `tools/update-owlet-manifest.py --help` exits 0 and makes no network request); remove `good first issue` from #11 and #12 (outsiders can't open PRs). Verify #11 is fixed on `development` with the credit line and no open issue carries `good first issue`
  - Done 2026-11-16: fix merged in #92 (525bf77, `Co-authored-by` credit to PR #32's author); reply posted on #32; `good first issue` removed from #11 and #12
- [x] 1.6 Rewrite the stale bodies of #6, #18 and #23 to today's state (#6: the guide part moves to #83; #18 and #23: post-MVP, with what Live CAN health already built). Verify each body names its MVP status and links #68
  - Done 2026-11-15
- [x] 1.7 Delete `openspec/changes/p6-failure-prediction/` (proposal-only stub; P6 stays tracked in #21). Verify `openspec list` no longer shows it and `openspec validate --all` passes
  - Done 2026-11-15; `openspec validate --all --strict` 39/39
- [x] 1.8 Archive `p3-log-acquisition`: reword 11.2 to "macOS" and tick it with the 2026-10-05 result, move 11.1, 11.3 and 11.4 tracking to #13 (keeping the boxes open in tasks.md with a pointer), confirm the `acquisition-service` "No config file" scenario still names `flashpoint init` (team-setup 9.2 already changed it), run `openspec archive p3-log-acquisition`, and comment on #17 with the archive PR. Verify `openspec/specs/` now has `log-acquisition`, `removable-media-acquisition`, `acquisition-service` and `lake-backup`, and `openspec validate --all` passes
  - Done 2026-11-15: archived as `2026-11-15-p3-log-acquisition`
- [x] 1.9 Put the #68 sub-issues on the Flashpoint project with milestones M0–M4 and their target dates (D-b). Verify the board's MVP view shows every `mvp` issue with a milestone
  - Done 2026-11-15 on org project 6 ("Ignite Programming"), which now holds the Flashpoint issues; the old Flashpoint board (projects/3) is closed. Repo milestones M0–M4 with due dates; new view "MVP" (`label:mvp`)

## 2. M0: release 0.2.0 (#61, by 2026-11-21)

- [x] 2.1 [HUMAN] Josh: admin-merge PR #69 (`development` → `main`). Verify `main` holds the `0.2.0` changelog section and CI is green on `main`
- [x] 2.2 [HUMAN] Josh: run the `release` workflow by hand from `main` with version `0.2.0.dev2` (`dev1` is already on TestPyPI), then in a clean venv run `pipx install --index-url https://test.pypi.org/simple/ --pip-args="--extra-index-url https://pypi.org/simple/" flashpoint==0.2.0.dev2`. Verify `flashpoint --version` prints `0.2.0.dev2` and `doctor` with no configuration names `flashpoint init`
  - Done 2026-11-17: run 44160031952 from `main` published `0.2.0.dev2` to TestPyPI; a clean Python 3.12 venv installed it, `--version` printed `0.2.0.dev2`, and `doctor` with no config folder named `flashpoint init` (an empty existing folder counts as a configuration, so the check needs a folder that doesn't exist). pip in a venv instead of pipx (not installed on this Mac)
- [x] 2.3 [HUMAN] Josh: delete the GitHub pre-release named `v0.2.0` that was created on the `v0.1.0` tag (2026-11-15), then tag `v0.2.0` on `main`, push it, and approve the `pypi` environment. Verify https://pypi.org/p/flashpoint shows 0.2.0 and `pipx install --python python3.12 flashpoint` gives 0.2.0 with duckdb and polars below 2
  - Done 2026-11-17: the `v0.2.0` tag was already on `main`'s head (`fe3daf4`), pushed 2026-11-15 with the stray pre-release; its run 43736923957 had built and was waiting at `pypi`. Deleted the pre-release (tag kept), Josh approved, PyPI shows 0.2.0. A clean 3.12 venv `pip install flashpoint` gives 0.2.0 with duckdb 1.5.6 and polars 1.44.2
- [x] 2.4 [HUMAN] Josh: yank 0.1.0 on PyPI with the reason "uncapped duckdb/polars; install 0.2.0". Verify `pip install flashpoint` resolves 0.2.0 and `pip install flashpoint==0.1.0` warns that it is yanked
  - Done 2026-11-19 by Josh; PyPI shows 0.1.0 yanked, with no reason text (see design.md, Results)
- [x] 2.5 Create the GitHub Release `v0.2.0` by hand with the changelog's 0.2.0 section as notes, marked latest, and set `corpus-v1` to not latest. Verify `gh release list` shows `v0.2.0` as Latest
  - Done 2026-11-17: `gh release create v0.2.0 --verify-tag --latest` with notes from `tools/changelog-section.py` on `main`'s CHANGELOG.md; `gh release list` shows v0.2.0 Latest, `corpus-v1` not
- [x] 2.6 [HUMAN] M0 smoke by hand: on a macOS and a Linux machine, install 0.2.0 from PyPI, run `init`, ingest one corpus match, run `report`, open Replay. Record the result in design.md, then close #61 with a comment linking PyPI and the release. Verify #61 is closed only after PyPI shows 0.2.0
  - Done 2026-11-19: macOS (Claude) and Linux (Josh) pass every step, but Replay has no data without a robot file; recorded in design.md, Results, and taken to `mvp-install-and-first-run` (#72)

## 3. M0 gate (2026-11-21)

- [x] 3.1 Check the M0 exit criteria in design.md D-b: groups 1 and 2 done, Josh's outreach to outside teams sent, the robot session for P3 11.1 booked before 12-07. Record the outcome and any slip as a comment on #68. Verify the comment exists and names each criterion as met or slipped
  - Done 2026-12-01 (10 days after the gate date, no criterion slipped): groups 1 and 2 done, outreach sent and the P3 11.1 robot session booked before 12-07 (both confirmed by Josh). Recorded on #68: https://github.com/IgniteRobotics/flashpoint/issues/68#issuecomment-7320131013

## 4. Release process (#80, by 2026-12-05, before `0.3.0rc1`)

- [x] 4.1 Write failing tests for the changelog-section extraction against synthetic changelogs ("Notes stop at the next section", "Missing changelog section", an empty section, a pre-release version); implement it as a small stdlib tool under `tools/`. Verify the tests pass and the tool prints the 0.2.0 section of the real `CHANGELOG.md`
  - Done 2026-11-15: `tools/changelog-section.py` (also `--is-pre-release` for the workflow)
- [x] 4.2 Write failing workflow tests that `release.yml` runs the extraction in `build` before any publish job, has a `github-release` job that needs `pypi`, holds `contents: write` only on that job, and pins every action by commit; add the job (`--latest` for final, `--prerelease` for pre-release versions; none on a manual run). Verify the tests and the existing workflow lint tests pass
  - Done 2026-11-15: extraction runs only for a tag; notes go in a separate `release-notes` artifact so they never reach PyPI
- [x] 4.3 After `mvp-install-and-first-run` 9.4 has made `release.yml`'s `pypi` job need the smoke (#71 owns that wiring and its workflow test): write a failing workflow test that `github-release` needs `pypi`, so a held-back publish leaves no GitHub Release ("Publish held back"). Verify the test passes and a manual dry run still skips the GitHub Release ("Dry run")
  - Done 2026-12-01: `github-release` needs `[build, pypi]` (`test_github_release_follows_the_pypi_publish` passes). TestPyPI dry run (run 46695172826, `0.3.0.dev1` from `development`, the `testpypi` environment opened to `development` for that run only): `github-release` skipped ("Dry run").
- [x] 4.4 Write failing tests for the release-build link check against synthetic READMEs ("Moving-branch link refused", "Relative image link refused", "Image from another version") and the built wheel ("Built package metadata"); implement it as a small stdlib tool under `tools/`, run in the `build` job after `mvp-documentation`'s README pin step (its 13.3) and before upload, using the docs version path from `mvp-documentation` (#82). Verify the tests pass for version `0.3.0.dev1` once `mvp-documentation` 13.3 (pin step) and 13.6 (metadata `Documentation` URL) have landed; before they land, the check is expected to fail on today's `blob/main` links
  - Implemented 2026-11-15 (`tools/check-release-links.py`, wired after `poetry build`); left open until `mvp-documentation` 13.3 and 13.6 land. Until then any release build from a branch carrying this, including TestPyPI dry runs, fails on today's `blob/main` links, as planned
  - Done 2026-12-01: with 13.3 and 13.6 landed, the release-build link check passed in the TestPyPI dry run for `0.3.0.dev1` (run 46695172826); `tests/tools/test_check_release_links.py` passes.
- [x] 4.5 Update the developer guide's corpus section so new corpus releases are created with `--latest=false`, and confirm `corpus-v1` is not latest. Verify `pytest tests/test_docs.py` passes and `gh release view corpus-v1 --json isLatest` is false
  - Guide updated and `corpus-v1` set to `--latest=false` 2026-11-15, but GitHub still reports it Latest: it is the only full release, and GitHub falls back to it. Re-check after 2.3/2.5 publish `v0.2.0`. (`gh release view` has no `isLatest` field; use `gh release list --json tagName,isLatest`)
  - Verified 2026-11-17 after 2.5: `corpus-v1` is no longer Latest
- [x] 4.6 Write a failing docs test that the developer guide has a release section with the eight checklist steps in order, the rule against closing keywords in release-preparation PRs, and a "next patch release" owner and date line; write the section (promote PR, TestPyPI dry run with an unused dev number, smoke on the tag, clean installs on 3 OSes, tag and approve, check the Release and latest marker, yank policy, docs deploy). Verify the test passes
  - Done 2026-11-15: "Releasing" section in the developer guide
- [ ] 4.7 [HUMAN] Josh: dry-run the new process with `v0.3.0rc1` around 2026-12-07 (needed for the outside mentor beta): promote, tag, approve. If `mvp-documentation` 13.3 or 13.6 hasn't landed, the 4.4 check fails the build: land them first, never bypass the check. Verify PyPI shows `0.3.0rc1` as a pre-release, a GitHub pre-release exists with its changelog section, the docs site serves `/0.3/` with the pre-release banner, and the latest release is still `v0.2.0`

## 5. Live CAN experimental label (closes out #22)

- [x] 5.1 After #72's documentation addresses land (team-setup "Documentation links", `mvp-install-and-first-run` 2.4): write failing browser tests for "Label in the view" and "Robot publishes nothing" against the fake robot; add the label and its one-line reason to the Live CAN view, linking the guide by the address `/api/docs` provides. Verify `pytest -m browser -k live` passes
  - Done 2026-12-01: `tests/web/test_browser_live.py` ("Label in the view", "Robot publishes nothing", and the label with no robot), committed failing before the view change. The EXPERIMENTAL badge sits by the LIVE CAN title; its line and guide link (`/api/docs` `live-can-health`) run under the band. `pytest -m browser -k live` passes (14).
- [x] 5.2 Write a failing docs test for "Guide states the status"; add the opening status paragraph to `docs/guide/live-can-health.md`. Verify `pytest tests/test_docs.py` passes
  - Done 2026-11-15; the view's label (5.1) still waits on #72's documentation addresses

## 6. Support for outside teams (#79, by 2026-12-07, before the beta)

- [x] 6.1 Write failing tests that `.github/ISSUE_TEMPLATE/bug.yml` requires version, OS, Python, `doctor` output, log kinds and Pro status, asks for the ingest stage and reason line, and warns against attaching logs; that `feature.yml` exists; and that `config.yml` turns blank issues off and links Q&A discussions ("Forms checked in the test suite"); write the three files. Verify the tests pass
  - Done 2026-11-15: `.github/ISSUE_TEMPLATE/` bug, feature and config; tests in `tests/test_issue_forms.py`
- [x] 6.2 Write failing tests that CONTRIBUTING, SECURITY and CODE_OF_CONDUCT exist, that CONTRIBUTING states collaborators-only PRs, private log sharing, forks and the build-season response time, and that SECURITY names the supported versions and private reporting; write the files (Contributor Covenant for the code of conduct, with Josh as the contact; Josh picks the address to publish when this task runs, preferably a team or role address rather than a personal one). Verify the tests pass and their relative links resolve
  - Done 2026-11-15: CONTRIBUTING.md, SECURITY.md and CODE_OF_CONDUCT.md at the root. Josh chose no published address: conduct reports go through the private report form; build-season reply within a week
- [x] 6.3 Add a "Getting help" line to the README pointing questions at Discussions and bugs at the issue forms, coordinated with `mvp-documentation`'s README rewrite (whichever lands second keeps it). Verify `pytest tests/test_docs.py` passes
  - Done 2026-11-15; `mvp-documentation`'s README rewrite keeps the line if it lands second
- [ ] 6.4 [HUMAN] Josh (admin): turn on Discussions with a Q&A category and private vulnerability reporting. Verify the community profile API lists contributing, code of conduct and issue templates as present, and `gh api repos/IgniteRobotics/flashpoint/private-vulnerability-reporting` reports enabled
- [ ] 6.5 [HUMAN] Signed in as a non-member, open "New issue" and submit an empty bug form. Verify only the Flashpoint forms and the Q&A link show ("New issue chooser"), and the empty version field blocks submission ("Bug form without a version")

## 7. M1 and M2 gates

- [x] 7.1 Checkpoint 2026-11-28: outside logs in hand (#78)? If not, tell `mvp-outside-team-logs` to ship #75 and #76 against synthetic fixtures and `mvp-documentation` (its 12.8) to mark those matrix rows "not tested on real logs". Also confirm `mvp-documentation` group 2 (page moves) has merged and its page paths are posted on #72 (its 5.2), since #72's links and every later guide edit wait on it. Verify a comment on #68 records both calls
  - Done 2026-12-01: outside logs not in hand, so `mvp-outside-team-logs` 1.1 slipped and the fallback applies. #75 and #76 already shipped on synthetic fixtures (#128), and the AdvantageKit and non-Pro matrix rows read "not tested on real logs". Docs group 2 merged with #106; the page paths reached #72 through the move commit (docs 5.2, moot). Recorded on #68 (https://github.com/IgniteRobotics/flashpoint/issues/68#issuecomment-7320131013) and #78.
- [x] 7.2 M1 gate 2026-12-05: `mvp-install-and-first-run` has every non-`[HUMAN]` task done and merged, the smoke is green on all three OSes, group 4 tasks 4.1–4.6 are merged, and 8.1 and 8.5 are done. `mvp-documentation` groups 1–6 are merged (site at `/dev/`, versioned deploy, CLI reference, docs links, Install pages with #70's command, Quickstart), plus its 13.3 and 13.6 (needed by 4.7). Record the outcome on #68; any miss gets its D-d label. Verify the comment names each criterion
  - Recorded 2026-12-11 on #68 (6 days late): met: smoke on 3 OSes, 4.1–4.6, docs groups 1–6 + 13.3/13.6. Missed: install-and-first-run 8.5 (recommend keeping the beta label: #151, #152), 8.1 and 8.5 walkthroughs not run
- [x] 7.3 Checkpoint 2026-12-07: P3 11.1 passed on a real rio? If not, confirm #74's "beta, tested on one robot" label is in the CLI help and `auto-import.md`. Verify a comment on #68 and #17 records which
  - Recorded 2026-12-11 on #68 and #17: P3 11.1 passed 2026-12-09 (after the checkpoint); the beta label stays (Josh) until #151/#152 ship (#159). Label confirmed in `acquire --help` and `auto-import.md`.
- [ ] 7.4 M2 gate 2026-12-12: `mvp-outside-team-logs` has every non-`[HUMAN]` task done and merged; outside logs give correct identity and populated views or are marked "not tested"; Anomalies on outside logs show no HIGH brownout or CAN-gap finding from the fallback proxy or jitter; `mvp-documentation` groups 7–12 are merged (robot side with its review by the lead programming student (7.11), media pipeline, demo, references, how-tos, matrix with rows from the 11-28 outcome; 12.8 may finish after the beta, by M3). Verify a comment on #68 records each criterion

## 8. Walkthroughs (team-setup 4.3 and 9.4, project-documentation 6.4)

- [ ] 8.1 [HUMAN] macOS and Linux walkthrough by 2026-12-05: on clean machines, a student new to Flashpoint follows the published `dev` docs (Install, Quickstart, team-setup tutorial) from the one documented install command to a populated Replay, using logs with no `/Flashpoint/CANInventory` (a 2025 corpus log or an outside team's log), drafts a robot, fixes every Setup problem from the view, and imports a match (team-setup 9.4, project-documentation 6.4 user-guide half). Verify the findings are filed as checkable issues under #68
- [ ] 8.2 [HUMAN] Josh: Windows walkthrough by 2026-12-17: on a clean Windows machine, install with the documented command (uv; then the `py` launcher pipx form), let owlet's `.exe` download and convert a real hoot, ingest, `serve` opening the browser, a lake path with spaces, Ctrl+C on `acquire --watch`; USB stick detection (P3 11.2) if a stick is at hand. Record `mvp-install-and-first-run` 1.4's Windows row in the same session. Verify the findings are filed under #68 and the result is handed to `mvp-documentation` 12.8, so the Windows platform row reads "supported" or "rough" (with its workaround and issue)
- [ ] 8.3 [HUMAN] team-setup 4.3 on three clean machines (macOS, Linux, Windows) with the 0.3.0 release candidate: install from PyPI, `init`, ingest stock logs. Verify `doctor` shows no problem beyond "no robot configured" and an optional-backup note (per #72), and record it in design.md
- [ ] 8.4 Triage every walkthrough finding (group 8) by 2026-12-16: each is fixed, labelled per D-d, or moved to post-MVP with a reason; confirm `mvp-outside-team-logs` 8.4 has triaged the beta findings (#78, which that change owns). Verify no finding under #68 is untriaged
- [ ] 8.5 [HUMAN] First run at outside-team scale by 2026-12-05 (D-j): on a mid-range laptop with a new lake, ingest one full event (about 12 matches with hoots) cold, including the first compile, and record wall time, peak memory and lake size. Verify the figures are in design.md D-j and, if over 15 min or 1 GB, a known-limits line with the real figure is filed for `mvp-documentation` (#84)

## 9. M3: release 0.3.0 (by 2026-12-19)

- [ ] 9.1 Move the `Unreleased` entries into a `0.3.0` section of `CHANGELOG.md` (each sibling adds its entries as it merges), with a "Known limits" pointer to the matrix. Verify the extraction tool from 4.1 prints the section
- [x] 9.2 Name the 0.3.1 owner and date in the release checklist (D-h: Josh, 2027-01-16). Verify the docs test from 4.6 passes with the line filled in
  - Done early, 2026-11-15, with 4.6 (the line was already known from D-h)
- [ ] 9.3 [HUMAN] Josh: promote `development` → `main` (the PR references the release issue without a closing keyword), dry-run to TestPyPI with an unused `0.3.0.devN`, tag `v0.3.0`, wait for the smoke on all three OSes, approve `pypi`. Verify PyPI shows 0.3.0, the GitHub Release `v0.3.0` is latest with its changelog section, and the docs site serves 0.3
- [ ] 9.4 M3 gate: every MVP-blocking issue in the proposal's cutline is closed or carries its D-d label; groups 6 and 8 are done; `mvp-install-and-first-run` and `mvp-outside-team-logs` are archived; `mvp-documentation` 12.8 (final matrix), 14.1 (maturity labels match the shipped labels) and 15.1 (media from the release UI) are done. Close #24 once 4.3 and 9.4 have passed (8.1, 8.3), and close #17 once 11.1 has passed or the "beta" label is shipped (7.3), each with its remaining checks pointed at #13. Verify a comment on #68 lists each blocking issue with its state

## 10. M4: announcement (#81, post 2027-01-04)

- [ ] 10.1 Draft the Chief Delphi post: the pitch (from the docs' "Why Flashpoint" page), what it works with (from the support matrix), the install command plus the Quickstart's three `flashpoint` commands, the docs link and the hosted demo link. Verify every link in the draft opens and the commands work on a clean machine
- [ ] 10.2 Write the FAQ from the troubleshooting and known-limits pages (#84): REV, AdvantageKit, non-Pro, Systemcore and 2027, Windows, privacy (what stays on the laptop), cost, and support expectations. Verify each answer links to a docs page
- [ ] 10.3 Pick the screenshots and the 60 s or shorter animation (ingest → Replay → History → an anomaly) from `mvp-documentation`'s release-UI captures. Verify each image is from 0.3.0 and loads by absolute URL
- [ ] 10.4 [HUMAN] A mentor other than the author reviews the post and FAQ. Verify their sign-off is recorded on #81
- [ ] 10.5 [HUMAN] Josh owns the thread through the first weeks of build season. Verify that #81 says so
- [ ] 10.6 M4 gate: check design.md D-e release criteria 1–8; `mvp-documentation` is archived or has only its screenshot tasks left. Verify a comment on #68 marks each criterion true
- [ ] 10.7 [HUMAN] Post on Chief Delphi on 2027-01-04 and link it from #68 and the README. Verify the thread is live and the owner has replied to the first questions within two days

## 11. Kickoff-week 0.3.1 (target 2027-01-16)

- [ ] 11.1 Once CTRE publishes 2027 owlet builds, run `tools/update-owlet-manifest.py`, review the diff, and ingest one 2027 hoot. Verify the corpus and unit tests pass and the 2027 hoot reaches `success`
- [ ] 11.2 Widen the pyntcore cap for 2027 once its wheels exist on all three OSes. Verify the clean-install and smoke jobs pass on each
- [ ] 11.3 [HUMAN] Josh: release 0.3.1 through the checklist with the fixes from announce-week reports. Verify PyPI shows 0.3.1 and its GitHub Release is latest; if CTRE shipped nothing, the known-limits page still says "2027 hoots: not yet"

## 12. Roadmap docs and archive

- [ ] 12.1 Update `docs/rewrite/06-roadmap.md`'s "MVP public release" section where a decision changed (a moved milestone date, a cut, a fallback label that shipped); status and outcomes go on #68 and the project board, not in the roadmap (openspec/config.yaml). Fix §4 Branching (`development` is now the integration branch), and remove the false "doctor flags any log that isn't [Pro]" risk line if `mvp-outside-team-logs` hasn't. Verify `pytest tests/test_docs.py` passes
- [ ] 12.2 Run the full suite (`PYENV_VERSION=flashpoint poetry run pytest`, `-m browser`, `-m corpus`) and `openspec validate mvp-public-release --strict`. Verify all pass
- [ ] 12.3 Move any open `[HUMAN]` task here to #13, run `openspec archive mvp-public-release` as the last commit of the final PR, and comment on #68 with what shipped. Verify `openspec/specs/public-release/` exists and close #68 once no `[HUMAN]` task is left
