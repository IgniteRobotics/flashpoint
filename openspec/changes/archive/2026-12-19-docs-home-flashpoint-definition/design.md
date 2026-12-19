## Context

See proposal.md for why. Today the README's first paragraph after the title is the pitch, pinned by `tests/test_docs_readme.py::test_readme_opens_with_the_pitch` (it must equal the GitHub repository description). The docs home page (`docs/guide/index.md`) opens with two sentences, pinned by `tests/test_docs_home.py::test_home_story_after_the_opening` (first paragraph after the title, at most two sentence ends). Both requirements being modified live only in the open `mvp-documentation` change's `project-documentation` delta.

The docs site is versioned with mike: `latest` points at 0.3, built from the `v0.3.0` tag. The `docs` workflow can redeploy a released minor from `main` (`workflow_dispatch`, `tag: v0.3.0`), which is the documented path for a docs-only fix. `origin/main` and `origin/development` hold the same tree today.

This change touches no log, lake, or app code, so no D1–D11 decision applies and there are no memory or time budgets to state.

## Goals / Non-Goals

**Goals:**
- The archive's definition and lead-in open both pages, in the same words.
- The tests catch drift between the two copies and a broken order.
- The change is live on `latest` the same day it merges.

**Non-Goals:**
- A shared include or generated block for the two copies (see D3).
- A 0.3.1 release.

## Decisions

**D1. Order: title, definition, lead-in, pitch (Josh's call, 2026-12-19).** This is the archive's order and puts the name first. The alternative, pitch first with the definition after it, kept the old rule and tests but buries the definition under the one-liner, which isn't what was asked.

**D2. Formatting: a plain quotation, no headings.** The archive used `## flashpoint` and `### noun` inside a blockquote. Kept as is, they'd add "flashpoint" and "noun" to the README's heading list and to the docs page's table of contents, and render as large headings on PyPI. The quotation instead puts the headword in bold with its part of speech in italics on the first line, then the two senses as a numbered list:

```markdown
> **flashpoint** *(also flash point)*, *noun*
>
> 1. *Physical chemistry.* The lowest temperature at which a liquid in a specified apparatus will give off sufficient vapor to ignite momentarily on application of a flame.
> 2. A critical point or stage at which something or someone suddenly causes or creates some significant action.
```

The wording is the archive's. Edits: "Also" dropped from the first sense (it's a dictionary cross-reference that means nothing out of context), the stray trailing colon on the second sense becomes a period, and the senses start with capitals. "vapor" stays American because it's a quotation. The lead-in keeps the archive's sentence with three typos fixed ("Telemtry" → "Telemetry", "telemtry" → "telemetry", "they life" → "the life") and the words "in order" dropped before "to detect", because the repo's prose style check rejects that phrase:

> The Flashpoint Robot Telemetry Platform is designed to analyze FRC logging and telemetry over the life of a robot to detect anomalies and hopefully predict failures before they happen.

**D3. Two copies, one test, not an include.** The README is rendered by GitHub and PyPI, which can't include another file, and the docs home already keeps its own copy of the screenshots under the same kind of rule. A test that extracts the quotation and the lead-in from both files and compares them (whitespace-normalised) is three lines of parsing and keeps them in step. A build-time snippet for the docs page alone would still leave the README as a second copy.

**D4. Spec home: fold into mvp-documentation at archive.** The three requirements exist only in `mvp-documentation`'s delta, so syncing this delta into `openspec/specs/` would fail on "Docs home tells Ignite's story", and a later mvp-documentation archive would overwrite the README requirement with its older text. As with `docs-refresh-full-demo`, the archive step replaces those three requirement blocks in `openspec/changes/mvp-documentation/specs/project-documentation/spec.md` with this change's text and archives this change without syncing.

**D5. Deploy: promote, then redeploy 0.3 from `main`.** After the change PR merges into `development` (with the archive as its last commit), a `development` → `main` promotion PR goes up. Once that merges, one manual `docs` run on `main` with `tag: v0.3.0` rebuilds 0.3 and keeps `latest` on it. The nightly `dev` deploy shows the change first, so it gets checked on `/dev/` before the promotion. The alternative, cutting 0.3.1, would also update PyPI but needs the full release checklist for a two-paragraph docs edit.

**D6. The lead-in carries no maturity label (Josh's call, 2026-12-19, during apply).** The maturity rule makes the README label every mention of anomalies "beta", and the lead-in says "detect anomalies". Adding "(beta)" inside a quoted 2025 sentence changes the quotation, so the rule gets one exception: the label check skips the line that equals the lead-in, word for word. Any other unlabelled mention still fails. The alternative, "detect anomalies (beta)", kept the rule whole but edited the quote.

## Risks / Trade-offs

- [The definition and lead-in push the Replay animation down by about eight lines, against "first screen holds the screenshots"] → Acceptable: the animation still shows on a laptop screen at GitHub's width; checked by eye in 3.2.
- [The promotion PR carries whatever else lands on `development` before it merges into the 0.3 docs] → Promote straight after this merges, and check `git diff origin/main origin/development --stat` lists only this change's files before opening the promotion PR.
- [PyPI's 0.3.0 page keeps the old opening until the next release] → Stated in the issue and CHANGELOG entry; no action.
- [The redeploy rebuilds media and the demo from samples-v2 (about 10 minutes)] → Same build as the v0.3.0 tag deploy, which passed on 2026-12-18.

## Migration Plan

Docs only. Rollback is a revert PR into `development`, a promotion, and the same `docs` run.
