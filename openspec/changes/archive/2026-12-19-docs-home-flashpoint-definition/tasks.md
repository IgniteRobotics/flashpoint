## 1. Tests first

- [x] 1.1 In `tests/test_docs_readme.py`, replace `test_readme_opens_with_the_pitch` with a test that reads the paragraphs after the title in order: the first is a `>` quotation that starts with `**flashpoint**` and holds both senses as a numbered list, the second is the lead-in sentence from design D2, and the third still equals `PITCH`. Add a check that no README heading sits inside the quotation and that none reads "flashpoint" or "noun". Verify: `PYENV_VERSION=flashpoint poetry run pytest tests/test_docs_readme.py` fails on the current README, naming the opening.
- [x] 1.2 In `tests/test_docs_home.py`, change `test_home_story_after_the_opening` so the one-or-two-sentence count applies to the first paragraph after the definition and the lead-in, and add a test that the definition quotation and the lead-in on `docs/guide/index.md` equal the README's, whitespace-normalised, failing with the page name when they differ. Verify: the new and changed tests fail on the current files; the other tests in the file still pass.

## 2. Pages

- [x] 2.1 Add the definition quotation and the lead-in from design D2 to `README.md` between the title and the pitch, with blank lines around each. Verify: the 1.1 tests pass, and `PYENV_VERSION=flashpoint poetry run pytest tests/test_docs_readme.py tests/test_docs_readme_layout.py tests/test_docs_links.py` is green.
- [x] 2.2 Add the same two blocks to `docs/guide/index.md` between the title and its opening sentences. Verify: the 1.2 tests pass, and `poetry run zensical build --strict --clean --config-file mkdocs.yml` builds with no warnings.
- [x] 2.3 Add a "Changed" line under `## Unreleased` in `CHANGELOG.md`: the README and docs home open with the definition of "flashpoint" and the original lead-in (#180). Verify: the changelog tests in `tests/` pass.

- [x] 2.4 Exempt the quoted lead-in from the maturity-label check (design D6): `tests/test_docs_maturity.py` skips the README line that equals the lead-in. Verify: `PYENV_VERSION=flashpoint poetry run pytest tests/test_docs_maturity.py` passes, and still fails when another README line says "anomalies" without "beta" (checked by hand).

## 3. Check

- [x] 3.1 Run the docs test set and lint: `PYENV_VERSION=flashpoint poetry run pytest tests/test_docs*.py tests/tools` and `poetry run ruff check .`. Verify: all green.
- [x] 3.2 Look at the rendered pages: the README on the PR branch on GitHub, and the home page from `poetry run zensical serve`, in light and dark. Verify: the quotation reads as one block with the bold headword and two numbered senses, adds no table-of-contents entry, and the Replay animation still shows on a 1440 × 900 window without scrolling past the README's first screen; the check is recorded as a comment on the PR, and the screenshots were shared with Josh in the session (`gh` can't attach images).
- [ ] 3.3 [HUMAN] Josh reads both openings on the PR. Verify: approved on the PR, and the review notes that no student is named on the home page.

## 4. Merge and archive

- [x] 4.1 Open the PR into `development` (`feature/180-flashpoint-definition`, body `Closes #180`, AI disclosure filled in). Verify: `ci-ok` is green.
- [x] 4.2 Archive per design D4 as the PR's last commit: replace the "README is an overview and entry point", "Docs home tells Ignite's story" and "Feature maturity labels" blocks in `openspec/changes/mvp-documentation/specs/project-documentation/spec.md` with this change's text, then `env -u NODE_OPTIONS openspec archive docs-home-flashpoint-definition --skip-specs`. Verify: `env -u NODE_OPTIONS openspec validate mvp-documentation --strict` passes and `ci-ok` is green on the archive commit.

## 5. Live on the docs site (after merge; checklist posted on #180, which `Closes` shuts at merge, so reopen it until 5.3 passes)

- [ ] 5.1 After the PR merges, run the `docs` workflow on `development` with no tag (or wait for the nightly). Verify: <https://igniterobotics.github.io/flashpoint/dev/> opens with the definition and the lead-in.
- [ ] 5.2 Check `git diff origin/main origin/development --stat` lists only this change's files, then open the `development` → `main` promotion PR. Verify: `ci-ok` green; Josh approves and merges.
- [ ] 5.3 Run the `docs` workflow on `main` with `tag: v0.3.0` (`gh workflow run docs.yml --ref main -f tag=v0.3.0`). Verify: the run succeeds, and <https://igniterobotics.github.io/flashpoint/latest/> and the site root both open with the definition and the lead-in; record the run link on #180.
