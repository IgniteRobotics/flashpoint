## Why

The original Flashpoint README (archived repo `IgniteRobotics/flashpoint-private`, 2025-02-08) opened with the dictionary definition of "flashpoint" and a one-sentence lead-in on what the platform is for. The rewrite dropped both, and the pending mvp-documentation spec rules the definition out ("not a dictionary definition"). Josh wants them back at the front of the README and the docs home page, so the name and the original purpose (detect anomalies, predict failures) are the first thing a reader sees. 0.3.0 has just shipped and the docs site is what outside teams read first, so the change goes live on the site's `latest` version as soon as it merges (issue #180).

Roadmap: not a P0–P6 phase. This belongs to the MVP public release docs (#68, mvp-documentation, `docs/rewrite/` not affected). Pitfalls fixed: none.

## What Changes

- The README opens, after its title, with the definition of "flashpoint" (both senses) as a quotation, then the original lead-in sentence, then the current one-line pitch, unchanged. This reverses the "not a dictionary definition" rule.
- The docs home page opens the same way: title, the same definition, the same lead-in, then its existing one- or two-sentence opening and the "Where it came from" story.
- The archive text is kept word for word except for spelling fixes ("Telemtry", "telemtry", "they life"), the words "in order" dropped before "to detect", and dropping the dictionary's leading "Also" and trailing colon. The quotation uses no headings, so it adds nothing to the README's heading list or the docs page's table of contents.
- The lead-in keeps "detect anomalies" without the "beta" label: the maturity-label rule gets one exception for that quoted sentence (Josh's call, 2026-12-19). Every other mention still needs its label.
- The tests that pin the README's opening paragraph and the docs home opening are updated to the new order, and a new test keeps the definition and lead-in identical on both pages.
- After merge, `development` is promoted to `main` and the 0.3 docs are redeployed from `main` (`docs` workflow, `tag: v0.3.0`), so <https://igniterobotics.github.io/flashpoint/latest/> shows the change without a new release.

## Non-goals

- No change to the pitch itself, the GitHub repository description, or the `pyproject.toml` description.
- No new release. The PyPI page for 0.3.0 keeps its README; the change reaches PyPI with the next release.
- No change to the "Where it came from" story, the Why Flashpoint page, the screenshots, or the "Works with / needs" block.
- No other text from the archived README (its rewrite-era getting-started and DuckDB notes are obsolete).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `project-documentation`: "README is an overview and entry point" (opens with the definition and lead-in before the pitch), "Docs home tells Ignite's story" (opens with the same definition and lead-in before its one- or two-sentence opening), and "Feature maturity labels" (the quoted lead-in is exempt). All three requirements' current text lives in the open `mvp-documentation` change's delta, so this delta is written against that text.

## Impact

- Docs: `README.md`, `docs/guide/index.md`.
- Tests: `tests/test_docs_readme.py` (opening order), `tests/test_docs_home.py` (opening after the definition, plus the shared-text check), `tests/test_docs_maturity.py` (skips the lead-in line).
- Specs: `project-documentation` delta, folded into `mvp-documentation`'s delta at archive (as `docs-refresh-full-demo` did), because the requirements it modifies exist only there until mvp-documentation archives.
- Release and deploy: a `development` → `main` promotion PR and one manual `docs` workflow run on `main` with `tag: v0.3.0`. `CHANGELOG.md` gets an Unreleased entry.
- No code, CLI, lake, or app change.
