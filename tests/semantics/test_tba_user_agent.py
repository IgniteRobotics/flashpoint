"""The Blue Alliance fetch names Flashpoint as its user agent, and only a 401 blames the key.

Regression for Josh's 8.2 run (2026-12-16): Cloudflare in front of The Blue Alliance refuses
urllib's default agent with HTTP 403 (error 1010), so a working key looked refused. Added after
the test freeze with Josh's approval as mentor. Spec: import-status ("Qualification schedule
from The Blue Alliance"). Design: import-status-view D-d2.
"""

import urllib.error
from email.message import Message
from pathlib import Path

import pytest

import flashpoint
from flashpoint.meta import schedule
from tests.semantics.test_tba_schedule import FakeTba, _refresh, tba  # noqa: F401 - fixture


def test_request_names_flashpoint_as_its_agent(tba: FakeTba, tmp_path: Path) -> None:  # noqa: F811 - the imported fixture
    meta = tmp_path / "meta"
    meta.mkdir()
    _refresh(meta)
    (request,) = tba.requests
    headers = {name.lower(): value for name, value in request["headers"].items()}
    assert headers["user-agent"] == f"flashpoint/{flashpoint.__version__}"
    assert "python-urllib" not in headers["user-agent"].lower()


def _http_error(code: int) -> urllib.error.HTTPError:
    return urllib.error.HTTPError("https://example.invalid", code, "refused", Message(), None)


@pytest.mark.parametrize(("code", "blames_key"), [(401, True), (403, False)])
def test_only_a_401_blames_the_key(code: int, blames_key: bool) -> None:
    reason = schedule._reason(_http_error(code))
    assert (("read key" in reason) or ("tba_key" in reason)) is blames_key
    assert str(code) in reason
