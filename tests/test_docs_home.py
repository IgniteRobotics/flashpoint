"""The docs home story, the Why page's opening, and the FAQ's two answers on who writes the code
and how AI was used (spec project-documentation: "Docs home tells Ignite's story", "Why
Flashpoint page", "Troubleshooting and FAQ"; change docs-refresh-full-demo)."""

import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
GUIDE = REPO / "docs" / "guide"
AI_STANDARD = "https://igniterobotics.github.io/ignition-labs/programming/ai-use-standard/"
STORY_HEADING = "## Where it came from"
LINK = re.compile(r"\]\(([^)\s]+)\)")
SENTENCE_END = re.compile(r"[.!?](?:\s|$)")
WORDS = re.compile(r"[A-Za-z0-9][\w'’.%-]*")


def _section(text: str, heading: str) -> str:
    start = text.index(heading) + len(heading)
    rest = text[start:]
    end = re.search(r"(?m)^## ", rest)
    return rest[: end.start()] if end else rest


def _prose(markdown: str) -> str:
    """Words a reader reads: link targets, images and HTML dropped."""
    text = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", markdown)
    text = re.sub(r"\]\([^)]*\)", "]", text)
    return re.sub(r"<[^>]+>", "", text)


def test_home_story_after_the_opening() -> None:
    text = (GUIDE / "index.md").read_text(encoding="utf-8")
    assert STORY_HEADING in text
    before = text[: text.index(STORY_HEADING)].split("\n", 1)[1]  # after the title
    opening = before.strip().split("\n\n")[0]
    assert len(SENTENCE_END.findall(opening)) <= 2, opening  # one or two sentences first


def test_home_story_order_and_length() -> None:
    story = _section((GUIDE / "index.md").read_text(encoding="utf-8"), STORY_HEADING)
    words = WORDS.findall(_prose(story))
    assert len(words) <= 300, len(words)
    lowered = story.lower()
    data = lowered.index("data")
    original = lowered.index("2024")
    rewrite = lowered.index("rewrite")
    assert data < original < rewrite, (data, original, rewrite)
    assert "pit laptop" not in lowered and "device" in lowered


def test_home_story_links_into_rewrite_resolve() -> None:
    story = _section((GUIDE / "index.md").read_text(encoding="utf-8"), STORY_HEADING)
    targets = [t for t in LINK.findall(story) if "docs/rewrite/" in t]
    assert any("02-branch-survey" in t for t in targets), targets
    assert any(t.rstrip("/").endswith(("docs/rewrite", "README.md")) for t in targets), targets
    for target in targets:
        path = target.split("/blob/main/", 1)[1].split("/tree/main/", 1)[-1].split("#")[0]
        assert (REPO / path).exists(), target


def test_why_opens_plainly() -> None:
    text = (GUIDE / "why.md").read_text(encoding="utf-8")
    body = text.split("\n", 1)[1]
    opening = body[: body.index("\n## ")]
    assert not re.search(r"(?m)^\s*([-*+]|\d+\.)\s", opening), opening
    assert len(SENTENCE_END.findall(_prose(opening).strip())) <= 3, opening
    assert "pit laptop" not in text


def test_faq_answers_contributions_and_ai() -> None:
    text = (GUIDE / "faq.md").read_text(encoding="utf-8")
    headings = re.findall(r"(?m)^## (.+)$", text)
    code = [h for h in headings if "code" in h.lower() and "who" in h.lower()]
    ai = [h for h in headings if re.search(r"\bAI\b", h)]
    assert code and ai, headings
    assert AI_STANDARD in _section(text, "## " + ai[0])
    assert "spec" in _section(text, "## " + ai[0]).lower()
