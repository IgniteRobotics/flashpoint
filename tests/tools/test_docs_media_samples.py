"""The sample matches `tools/docs-media.py` builds the media and demo lakes from: the nine JOHNSON
matches of the samples-v2 release, fetched, checked against their SHA-256 and SHA256SUMS, and
unpacked (docs-refresh-full-demo, design D5 and D6)."""

import hashlib
import importlib.util
import re
import zipfile
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

REPO = Path(__file__).resolve().parents[2]


def _tool() -> ModuleType:
    spec = importlib.util.spec_from_file_location("docs_media", REPO / "tools" / "docs-media.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _sample_zip(path: Path, files: dict[str, bytes], sums: dict[str, bytes] | None = None) -> Path:
    """A sample zip like the release's: the files, and SHA256SUMS over `sums` (default: files)."""
    listed = files if sums is None else sums
    lines = "".join(
        f"{hashlib.sha256(data).hexdigest()}  {name}\n" for name, data in listed.items()
    )
    with zipfile.ZipFile(path, "w") as archive:
        for name, data in files.items():
            archive.writestr(name, data)
        archive.writestr("SHA256SUMS", lines)
    return path


SAMPLES_V2 = {
    "2026johnson_qm7": "7d382d240d165059f8c96970ca0f016b8998b9e03f3af2c71b819a2fa6e970df",
    "2026johnson_qm15": "9b02542ec4935d4c18c75244faa729520ece36133231655a600a2207e275a845",
    "2026johnson_qm28": "7eca8bdf49245619ecc8307fa8fa55803cbf3d028cb32582f6fa31bd8d8b2183",
    "2026johnson_qm38": "2958d5a5b9016c5910bfdac1ad1202463fbdb5028f6e8e6e772f67acec651992",
    "2026johnson_qm53": "9ca28d6c3d48a67d0fa3894b1bd5855aed295837025e48cb00eda6d4fce76f3a",
    "2026johnson_qm63": "4f26a49c5fdeaa66e3e2a65eabdbf0573f732b91a6da818a261e941a8b6368e4",
    "2026johnson_qm76": "77418e10db4e6c2d40d60ada8f978109ae04f960c5ceb351f2dfbbc82070d7ce",
    "2026johnson_qm105": "a0d28fc342439c0c32b40cbfe1f207c13fc1e2927c84c32e9d3be80b2db836ba",
    "2026johnson_qm113": "4a036b16bdacb10279845133dd858f3d47ca13f5be74cadbdfdeaf58e8acb0af",
}


def test_extra_samples_are_the_samples_v2_release_with_its_published_hashes() -> None:
    tool = _tool()
    assert tool.SAMPLES_RELEASE.endswith("/releases/download/samples-v2")
    assert {
        f"flashpoint-sample-{key}.zip": digest for key, digest in SAMPLES_V2.items()
    } == tool.EXTRA_SAMPLES


def test_demo_matches_are_exactly_the_samples_v2_keys() -> None:
    """Spec "Hosted demo": the demo matches are exactly the samples-v2 release's matches."""
    assert tuple(SAMPLES_V2) == _tool().DEMO_MATCHES


def test_the_samples_folder_is_versioned_with_the_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("FLASHPOINT_SAMPLES_DIR", raising=False)
    assert _tool().default_samples_dir().name == "samples-v2"


def test_the_samples_cache_key_follows_the_pinned_hashes(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """docs.yml caches the downloaded zips under this key (design, Risks): a new pin is a new key,
    and an edit elsewhere in the tool isn't."""
    tool = _tool()
    assert tool.main(["samples-key"]) == 0
    key = capsys.readouterr().out.strip()
    assert key.startswith("samples-v2-") and len(key) == len("samples-v2-") + 64
    monkeypatch.setitem(tool.EXTRA_SAMPLES, "flashpoint-sample-2026johnson_qm7.zip", "0" * 64)
    assert tool.samples_key() != key


def test_unpack_returns_the_logs_checked_against_sha256sums(tmp_path: Path) -> None:
    tool = _tool()
    archive = _sample_zip(
        tmp_path / "s.zip", {"logs/a.wpilog": b"wpilog", "logs/b_rio.hoot": b"hoot"}
    )
    logs = tool.unpack_sample(archive, tmp_path / "s")
    assert [p.relative_to(tmp_path / "s").as_posix() for p in logs] == [
        "logs/a.wpilog",
        "logs/b_rio.hoot",
    ]


def test_unpack_refuses_a_file_that_doesnt_match_sha256sums(tmp_path: Path) -> None:
    tool = _tool()
    archive = _sample_zip(
        tmp_path / "s.zip", {"logs/a.wpilog": b"damaged"}, sums={"logs/a.wpilog": b"wpilog"}
    )
    with pytest.raises(SystemExit, match=r"s\.zip: logs/a\.wpilog doesn't match its SHA256SUMS"):
        tool.unpack_sample(archive, tmp_path / "s")


def test_unpack_refuses_a_path_outside_its_folder(tmp_path: Path) -> None:
    tool = _tool()
    archive = _sample_zip(tmp_path / "s.zip", {"../escape.wpilog": b"x"})
    with pytest.raises(SystemExit, match=r"s\.zip: \.\./escape\.wpilog is outside logs/"):
        tool.unpack_sample(archive, tmp_path / "s")
    assert not (tmp_path / "escape.wpilog").exists()


def test_fetch_downloads_a_missing_sample_and_refuses_a_bad_checksum(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Spec "Damaged sample download stops the deploy": a samples-v2 zip that doesn't match its
    published hash fails the fetch, naming the file, and isn't kept."""
    tool = _tool()
    fetched: list[str] = []

    def fake_download(name: str, release_url: str, out: Path) -> None:
        fetched.append(name)
        out.write_bytes(b"not the release's zip")

    fake_fetch = SimpleNamespace(download=fake_download, sha256_of=tool._fetch_corpus().sha256_of)
    monkeypatch.setattr(tool, "_fetch_corpus", lambda: fake_fetch)
    with pytest.raises(SystemExit, match=r"flashpoint-sample-2026johnson_qm7\.zip: SHA-256"):
        tool.fetch_extra_samples(tmp_path)
    assert fetched == ["flashpoint-sample-2026johnson_qm7.zip"]
    assert not (tmp_path / "flashpoint-sample-2026johnson_qm7.zip").exists()
    assert not list(tmp_path.glob("*.part"))


def test_fetch_refuses_a_damaged_cached_zip_whose_download_is_damaged_too(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A cached samples-v2 zip that fails its hash is downloaded again; a download that fails
    too stops the fetch by name, after the zips before it passed."""
    tool = _tool()
    good = _sample_zip(tmp_path / "good.zip", {"logs/a.wpilog": b"wpilog"})
    names = list(tool.EXTRA_SAMPLES)
    monkeypatch.setitem(tool.EXTRA_SAMPLES, names[0], tool._fetch_corpus().sha256_of(good))
    (tmp_path / names[0]).write_bytes(good.read_bytes())
    (tmp_path / names[1]).write_bytes(b"damaged in the cache")
    fetched: list[str] = []

    def fake_download(name: str, release_url: str, out: Path) -> None:
        fetched.append(name)
        out.write_bytes(b"damaged on the release too")

    fake_fetch = SimpleNamespace(download=fake_download, sha256_of=tool._fetch_corpus().sha256_of)
    monkeypatch.setattr(tool, "_fetch_corpus", lambda: fake_fetch)
    with pytest.raises(SystemExit, match=rf"{re.escape(names[1])}: SHA-256"):
        tool.fetch_extra_samples(tmp_path)
    assert fetched == [names[1]]
