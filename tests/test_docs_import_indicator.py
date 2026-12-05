"""The import indicator's reference page and the how-tos match the app (live-import-updates
tasks 8.1, 8.2): every state, warning and its threshold is documented, the journal is described
as lake data, and no page still tells users to reload after an import."""

import re
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
GUIDE = REPO / "docs" / "guide"
REFERENCE = GUIDE / "reference" / "views" / "import-indicator.md"


def _text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def test_reference_page_is_in_the_nav() -> None:
    assert REFERENCE.is_file()
    nav = _text(REPO / "mkdocs.yml")
    assert "reference/views/import-indicator.md" in nav


@pytest.mark.parametrize(
    "words",
    [
        ("busy", "Importing", "Pulling", "Copying", "Deriving", "Building Replay"),
        ("Last import", "No imports yet", "auto-import on", "Import interrupted"),
        ("owlet", "5 GB", "1 GB", "robot", "watch stopped"),
        ("10 seconds", "dismiss", "3 notices"),
        ("desktop notification", "127.0.0.1", "background"),
        ("NEW", "rebuilt with new data", "History", "Anomalies", "Setup"),
    ],
)
def test_reference_names_every_state_and_warning(words: tuple[str, ...]) -> None:
    text = _text(REFERENCE).lower()
    missing = [w for w in words if w.lower() not in text]
    assert not missing, missing


def test_journal_is_described_as_lake_data() -> None:
    cli = _text(GUIDE / "reference" / "cli.md")
    assert "meta/activity.jsonl" in cli
    for page in ("how-to/back-up-the-lake.md", "how-to/move-to-another-laptop.md"):
        assert "activity" in _text(GUIDE / page).lower(), page


def test_troubleshooting_covers_the_warnings() -> None:
    text = _text(GUIDE / "troubleshooting.md").lower()
    for words in ("owlet", "disk", "watch stopped", "import interrupted"):
        assert words in text, words


def test_no_page_says_to_reload_after_an_import() -> None:
    offenders = []
    for path in GUIDE.rglob("*.md"):
        text = _text(path)
        if re.search(r"reload (the page|replay)[^.\n]*(import|finish|rebuild)", text, re.I) or (
            re.search(r"reload replay", text, re.I)
        ):
            offenders.append(path.relative_to(GUIDE).as_posix())
    assert offenders == []


def test_how_tos_point_at_the_indicator() -> None:
    for page in ("how-to/auto-import.md", "how-to/import-from-usb.md"):
        assert "import indicator" in _text(GUIDE / page).lower(), page
