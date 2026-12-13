import hashlib
import io
import ssl
import stat
import subprocess
import sys
import urllib.request
from pathlib import Path
from typing import Any
from urllib.error import URLError

import pytest
import truststore

from flashpoint.docs_links import docs_url
from flashpoint.readers import hoot
from flashpoint.readers.hoot import HootError, OwletRegistry


def _hoot_bytes(compliancy: int, bus: str = "roboRIO Native CAN Bus") -> bytes:
    header = bus.encode().ljust(70, b"\x00") + bytes([compliancy, 1]) + b"\x00" * 8
    return header + b"\xaa" * 32


def test_reads_header(tmp_path: Path) -> None:
    path = tmp_path / "a.hoot"
    path.write_bytes(_hoot_bytes(19))
    header = hoot.read_header(path)
    assert header.compliancy == 19
    assert header.bus_description == "roboRIO Native CAN Bus"


@pytest.mark.parametrize(
    ("content", "reason"),
    [(b"", "empty-file"), (b"short", "invalid-header"), (_hoot_bytes(5), "too-old")],
)
def test_header_errors(tmp_path: Path, content: bytes, reason: str) -> None:
    path = tmp_path / "bad.hoot"
    path.write_bytes(content)
    with pytest.raises(HootError) as exc:
        hoot.read_header(path)
    assert exc.value.reason == reason


def test_platform_key_known() -> None:
    assert hoot.platform_key() in hoot.PLATFORMS


# --- registry --------------------------------------------------------------------------

FAKE_OWLET = """#!{python}
import sys
args = sys.argv[1:]
if "--check-pro" in args:
    print("hoot file is Pro-licensed")
elif "--scan" in args:
    print("RobotEnable: 1ff00")
    print("TalonFX-1/SupplyCurrent: 6f40c00")
    print("TalonFX-1/PIDDutyCycle_Output: 71f0c00")
    print("TalonFX-1/DeviceTemp: 6f60c00")
else:
    src, dst = args[0], args[1]
    sel = args[args.index("-s") + 1] if "-s" in args else "all"
    open(dst, "w").write("converted " + sel)
"""


@pytest.fixture
def fake_registry(tmp_path: Path) -> OwletRegistry:
    binary = tmp_path / "dist" / "owlet"
    binary.parent.mkdir()
    binary.write_text(FAKE_OWLET.format(python=sys.executable))
    binary.chmod(binary.stat().st_mode | stat.S_IEXEC)
    sha = hashlib.sha256(binary.read_bytes()).hexdigest()
    manifest = tmp_path / "manifest.toml"
    manifest.write_text(
        f"""[[owlet]]
channel = "test"
compliancy = 19
version = "9.9.9"
[owlet.platforms."{hoot.platform_key()}"]
url = "{binary.as_uri()}"
sha256 = "{sha}"
"""
    )
    return OwletRegistry(manifest, tmp_path / "cache")


def test_registry_downloads_verifies_and_caches(fake_registry: OwletRegistry) -> None:
    first = fake_registry.binary_for(19)
    assert first.is_file()
    assert first.name.startswith("owlet-9.9.9-C19")
    assert fake_registry.binary_for(19) == first


def test_registry_works_offline_once_cached(fake_registry: OwletRegistry, tmp_path: Path) -> None:
    cached = fake_registry.binary_for(19)
    (tmp_path / "dist" / "owlet").unlink()  # the "network" is gone
    assert fake_registry.binary_for(19) == cached


def test_registry_refuses_tampered_binary(fake_registry: OwletRegistry) -> None:
    cached = fake_registry.binary_for(19)
    cached.write_text("#!/bin/sh\necho evil\n")
    with pytest.raises(HootError) as exc:
        fake_registry.binary_for(19, download=False)
    assert exc.value.reason == "owlet-checksum-mismatch"


def test_registry_unknown_compliancy(fake_registry: OwletRegistry) -> None:
    with pytest.raises(HootError) as exc:
        fake_registry.binary_for(42)
    assert exc.value.reason == "unsupported-compliancy:42"


REDIST_URL = "https://redist.example/owlet"


def _https_registry(tmp_path: Path) -> OwletRegistry:
    """The fake owlet listed at an https URL, so downloads go through a faked `urlopen`."""
    binary = tmp_path / "dist" / "owlet"
    binary.parent.mkdir(exist_ok=True)
    binary.write_text(FAKE_OWLET.format(python=sys.executable))
    sha = hashlib.sha256(binary.read_bytes()).hexdigest()
    manifest = tmp_path / "manifest.toml"
    manifest.write_text(
        f"""[[owlet]]
channel = "test"
compliancy = 19
version = "9.9.9"
[owlet.platforms."{hoot.platform_key()}"]
url = "{REDIST_URL}"
sha256 = "{sha}"
"""
    )
    return OwletRegistry(manifest, tmp_path / "cache")


def test_download_trusts_the_os_certificate_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _https_registry(tmp_path)
    payload = (tmp_path / "dist" / "owlet").read_bytes()
    seen: dict[str, Any] = {}

    def fake_urlopen(url: str, *args: Any, **kwargs: Any) -> io.BytesIO:
        seen["url"] = url
        seen["context"] = kwargs.get("context")
        return io.BytesIO(payload)

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    binary = registry.binary_for(19)

    assert binary.read_bytes() == payload
    assert seen["url"] == REDIST_URL
    assert isinstance(seen["context"], truststore.SSLContext)


def test_certificate_failure_is_explained_in_plain_words(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _https_registry(tmp_path)

    def fake_urlopen(url: str, *args: Any, **kwargs: Any) -> io.BytesIO:
        raise URLError(ssl.SSLCertVerificationError(1, "certificate verify failed"))

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    with pytest.raises(HootError) as exc:
        registry.binary_for(19)

    message = str(exc.value)
    assert exc.value.reason == "owlet-download-failed"
    assert "couldn't verify the HTTPS certificate for redist.example" in message
    assert docs_url("troubleshooting", "python-cant-verify-ctres-https-certificate") in message
    assert "CERTIFICATE_VERIFY_FAILED" not in message
    assert "certificate verify failed" not in message
    assert not list(registry.cache_dir.iterdir())


def test_other_download_failures_keep_the_url_and_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _https_registry(tmp_path)
    error = URLError("no route")

    def fake_urlopen(url: str, *args: Any, **kwargs: Any) -> io.BytesIO:
        raise error

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    with pytest.raises(HootError) as exc:
        registry.binary_for(19)

    assert exc.value.reason == "owlet-download-failed"
    assert str(exc.value) == f"owlet-download-failed: {REDIST_URL}: {error}"
    assert not list(registry.cache_dir.iterdir())


def test_health_profile_selects_health_signals() -> None:
    signals = {
        "RobotEnable": "1ff00",
        "TalonFX-1/SupplyCurrent": "6f40c00",
        "TalonFX-1/PIDDutyCycle_Output": "71f0c00",
        "TalonFX-1/DeviceTemp": "6f60c00",
    }
    assert set(hoot.select_signals(signals, "health") or []) == {"1ff00", "6f40c00", "6f60c00"}
    assert hoot.select_signals(signals, "all") is None


def test_convert_with_profile(
    fake_registry: OwletRegistry, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if sys.platform == "win32":
        # Windows can't exec a shebang script; hand the fake owlet to the interpreter.
        run = hoot._run
        monkeypatch.setattr(hoot, "_run", lambda args: run([sys.executable, *args]))
    src = tmp_path / "x.hoot"
    src.write_bytes(_hoot_bytes(19))
    result = hoot.convert(src, tmp_path / "out", fake_registry, profile="health")

    assert result.wpilog.read_text() == "converted 1ff00,6f40c00,6f60c00"
    assert result.compliancy == 19
    assert result.owlet_version == "9.9.9"
    assert result.pro_licensed is True
    assert result.profile == "health"
    assert result.signal_count == 3


def test_convert_unknown_profile(fake_registry: OwletRegistry, tmp_path: Path) -> None:
    src = tmp_path / "x.hoot"
    src.write_bytes(_hoot_bytes(19))
    with pytest.raises(ValueError, match="profile"):
        hoot.convert(src, tmp_path / "out", fake_registry, profile="bogus")


def test_concurrent_first_download_is_safe(fake_registry: OwletRegistry) -> None:
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=8) as pool:
        paths = list(pool.map(lambda _: fake_registry.binary_for(19), range(16)))

    assert len(set(paths)) == 1
    assert fake_registry.binary_for(19, download=False) == paths[0]
    assert not list(paths[0].parent.glob("*.part"))


def test_health_profile_includes_alignment_and_physics_signals() -> None:
    signals = {
        "DriveState/Pose": "a",
        "DriveState/ModuleStates": "b",
        "TalonFX-1/RotorVelocity": "c",
        "TalonFX-1/MotorKT": "d",
        "TalonFX-1/MotorKV": "e",
        "TalonFX-1/MotorStallCurrent": "f",
        "TalonFX-1/PIDVelocity_Reference": "g",
    }
    assert set(hoot.select_signals(signals, "health") or []) == {"a", "c", "d", "e", "f"}


class FakeOwlet:
    """Stands in for subprocess.run: plays back (exit code, stdout, stderr) per call."""

    def __init__(self, *results: tuple[int, str, str]) -> None:
        self.results = list(results)
        self.calls = 0

    def __call__(self, args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        code, out, err = self.results[min(self.calls, len(self.results) - 1)]
        self.calls += 1
        return subprocess.CompletedProcess(args, code, out, err)


def test_owlet_retried_once_after_a_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    fake = FakeOwlet((1, "", "Error: something odd\n"), (0, "ok\n", ""))
    monkeypatch.setattr(subprocess, "run", fake)
    assert hoot._run(["owlet", "x.hoot", "--scan"]).stdout == "ok\n"
    assert fake.calls == 2
    assert "exit 1: Error: something odd" in caplog.text and "x.hoot" in caplog.text


def test_owlet_failing_twice_reports_exit_code_and_stderr(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeOwlet((139, "partial\n", "line one\nSegmentation fault\n"))
    monkeypatch.setattr(subprocess, "run", fake)
    with pytest.raises(HootError) as error:
        hoot._run(["owlet", "x.hoot", "--scan"])
    assert error.value.reason == "owlet-failed"
    assert "exit 139: Segmentation fault" in str(error.value)
    assert fake.calls == hoot.OWLET_ATTEMPTS == 2


def test_owlet_failure_without_output_still_names_the_exit_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(subprocess, "run", FakeOwlet((-9, "", "")))
    with pytest.raises(HootError, match="exit -9: no output"):
        hoot._run(["owlet", "x.hoot", "--scan"])


def test_incomplete_read_is_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeOwlet((1, "", f"{hoot.INCOMPLETE_READ_MARKER}\n"))
    monkeypatch.setattr(subprocess, "run", fake)
    assert hoot._run(["owlet", "x.hoot", "y.wpilog"]).incomplete is True
    assert fake.calls == 1


def test_timeout_is_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    def slow(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        raise subprocess.TimeoutExpired(args, hoot.OWLET_TIMEOUT_S)

    monkeypatch.setattr(subprocess, "run", slow)
    with pytest.raises(HootError, match="owlet-timeout"):
        hoot._run(["owlet", "x.hoot", "--scan"])
    assert len(calls) == 1


# --- tail loss (issue #4): owlet drops the end of the export at random, exit 0, no marker ---


def _export_sizes(monkeypatch: pytest.MonkeyPatch, *sizes: int | HootError) -> list[Path]:
    """Fake _run: each export writes the next size in bytes (or raises); returns the outputs."""
    exports: list[Path] = []
    plan = list(sizes)

    def fake(args: list[str]) -> hoot._OwletOutput:
        if "--scan" in args:
            return hoot._OwletOutput("TalonFX-1/SupplyCurrent: 6f40c00\n", False)
        if "--check-pro" in args:
            return hoot._OwletOutput("", False)
        outcome = plan.pop(0)
        if isinstance(outcome, HootError):
            raise outcome
        out = Path(args[2])
        out.write_bytes(b"x" * outcome)
        exports.append(out)
        return hoot._OwletOutput("", False)

    monkeypatch.setattr(hoot, "_run", fake)
    return exports


def test_export_stops_after_two_matching_runs(
    fake_registry: OwletRegistry, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    exports = _export_sizes(monkeypatch, 100, 100)
    src = tmp_path / "x.hoot"
    src.write_bytes(_hoot_bytes(19))
    result = hoot.convert(src, tmp_path / "out", fake_registry)

    assert len(exports) == 2
    assert result.wpilog.stat().st_size == 100
    assert list((tmp_path / "out").iterdir()) == [result.wpilog]


def test_export_keeps_the_largest_when_runs_differ(
    fake_registry: OwletRegistry, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    exports = _export_sizes(monkeypatch, 90, 100, 95)
    src = tmp_path / "x.hoot"
    src.write_bytes(_hoot_bytes(19))
    result = hoot.convert(src, tmp_path / "out", fake_registry)

    assert len(exports) == hoot.OWLET_EXPORT_RUNS_MAX == 3
    assert result.wpilog.stat().st_size == 100
    assert list((tmp_path / "out").iterdir()) == [result.wpilog]


def test_failed_extra_export_keeps_the_earlier_output(
    fake_registry: OwletRegistry, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _export_sizes(monkeypatch, 100, HootError("owlet-failed", "exit 1: boom"), 100)
    src = tmp_path / "x.hoot"
    src.write_bytes(_hoot_bytes(19))
    result = hoot.convert(src, tmp_path / "out", fake_registry)

    assert result.wpilog.stat().st_size == 100
    assert list((tmp_path / "out").iterdir()) == [result.wpilog]


def test_first_export_failure_still_fails(
    fake_registry: OwletRegistry, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _export_sizes(monkeypatch, HootError("owlet-failed", "exit 1: boom"))
    src = tmp_path / "x.hoot"
    src.write_bytes(_hoot_bytes(19))
    with pytest.raises(HootError, match="owlet-failed"):
        hoot.convert(src, tmp_path / "out", fake_registry)


def test_extra_exports_are_bounded_when_owlet_keeps_failing(
    fake_registry: OwletRegistry, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    boom = HootError("owlet-failed", "exit 1: boom")
    exports = _export_sizes(monkeypatch, 100, boom, boom)
    src = tmp_path / "x.hoot"
    src.write_bytes(_hoot_bytes(19))
    result = hoot.convert(src, tmp_path / "out", fake_registry)

    assert len(exports) == 1
    assert result.wpilog.stat().st_size == 100


def test_health_profile_includes_can_health_signals() -> None:
    signals = {
        "TalonFX-2/ResetCount": "a",
        "TalonFX-2/Timestamp": "b",
        "TalonFX-2/Fault_BootDuringEnable": "c",
        "TalonFX-2/ClosedLoopReference": "d",
    }
    assert set(hoot.select_signals(signals, "health") or []) == {"a", "b", "c"}
