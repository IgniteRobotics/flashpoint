"""The optional The Blue Alliance read key (import-status: "Qualification schedule from The
Blue Alliance"; acquisition-service: "Configuration")."""

import json
import shutil
from pathlib import Path

import pytest

from flashpoint import config
from flashpoint.acquire.config import AcquireConfig, AcquireConfigError
from flashpoint.cli import main
from flashpoint.setup import config_api, editor

KEY = "tba-test-key-0123456789abcdef"
ENV_KEY = "tba-env-key-fedcba9876543210"


@pytest.fixture
def root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    target = tmp_path / "cfg"
    shutil.copytree(config.config_root(), target)
    monkeypatch.setenv("FLASHPOINT_CONFIG", str(target))
    monkeypatch.delenv("FLASHPOINT_TBA_KEY", raising=False)
    return target


def _with_key(root: Path, key: str = KEY) -> None:
    path = root / "acquire.toml"
    path.write_text(path.read_text() + f'tba_key = "{key}"\n')


def test_the_blue_alliance_key(root: Path) -> None:
    _with_key(root)
    settings = AcquireConfig.load(root)
    assert settings.team == 6829
    assert settings.tba_key == KEY
    assert settings.tba_read_key() == KEY
    assert settings.robot_hosts()[0] == "10.68.29.2"  # runs as with a team number alone


def test_no_key(root: Path) -> None:
    assert AcquireConfig.load(root).tba_read_key() is None


def test_empty_key_names_the_key(root: Path) -> None:
    _with_key(root, "")
    with pytest.raises(AcquireConfigError, match="tba_key"):
        AcquireConfig.load(root)


def test_environment_wins(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _with_key(root)
    monkeypatch.setenv("FLASHPOINT_TBA_KEY", ENV_KEY)
    assert AcquireConfig.load(root).tba_read_key() == ENV_KEY


def test_environment_alone(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLASHPOINT_TBA_KEY", ENV_KEY)
    assert AcquireConfig.load(root).tba_read_key() == ENV_KEY


def test_setup_config_never_shows_the_key(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert config_api.config_view(root)["team"]["tba_key"] == "not set"
    _with_key(root)
    view = config_api.config_view(root)
    assert view["team"]["tba_key"] == "set"
    assert "tba_key" not in view["team"]["values"]
    assert KEY not in json.dumps(view)
    (root / "acquire.toml").write_text((root / "acquire.toml").read_text().replace(KEY, "x"))
    monkeypatch.setenv("FLASHPOINT_TBA_KEY", ENV_KEY)
    view = config_api.config_view(root)
    assert view["team"]["tba_key"] == "set" and ENV_KEY not in json.dumps(view)


def test_team_save_keeps_the_key(root: Path) -> None:
    _with_key(root)
    team = config_api.config_view(root)["team"]
    values = {**team["values"], "poll_s": 20}  # what Setup sends back: every shown value
    editor.save_team(root, values, team["sha256"])
    saved = AcquireConfig.load(root)
    assert saved.poll_s == 20 and saved.tba_key == KEY


def test_doctor_says_set_never_the_value(
    root: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    main(["doctor", "--lake", str(tmp_path / "lake")])
    assert "The Blue Alliance key not set" in capsys.readouterr().out
    _with_key(root)
    main(["doctor", "--lake", str(tmp_path / "lake")])
    out = capsys.readouterr().out
    assert "The Blue Alliance key set" in out and KEY not in out
