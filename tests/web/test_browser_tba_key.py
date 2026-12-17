"""Setup shows whether The Blue Alliance read key is set, never its value (import-status:
"Key never shown")."""

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from flashpoint.lake.paths import LakePaths
from tests.web.test_browser import _stop
from tests.web.test_browser_setup import _setup, _site

pytestmark = pytest.mark.browser

KEY = "tba-test-key-0123456789abcdef"


@pytest.fixture
def keyed_site(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, Any]]:
    monkeypatch.delenv("FLASHPOINT_TBA_KEY", raising=False)
    server, root = _site(tmp_path, LakePaths(tmp_path / "lake"))
    path = root / "acquire.toml"
    path.write_text(path.read_text() + f'tba_key = "{KEY}"\n')
    yield {"url": f"http://127.0.0.1:{server.server_address[1]}/", "root": root}
    _stop(server)


def test_setup_says_the_key_is_set(page: Any, keyed_site: dict[str, Any]) -> None:
    watch = _setup(page, keyed_site["url"], "config")
    assert page.inner_text("#team-tba-key") == "The Blue Alliance key: set"
    assert KEY not in page.content()
    page.fill("#team-hosts", "192.0.2.1")
    page.click("#save-team")
    page.wait_for_selector("#msg-team[role='status']")
    saved = (keyed_site["root"] / "acquire.toml").read_text()
    assert 'hosts = ["192.0.2.1"]' in saved and f'tba_key = "{KEY}"' in saved
    assert watch.clean(), watch
