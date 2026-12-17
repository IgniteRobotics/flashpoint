"""Docs media placeholders (mvp-documentation design D-f; spec project-documentation,
"Generated screenshots and animations")."""

import importlib.util
import struct
import threading
import time
import zlib
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "tools" / "docs-media.py"
FIXTURE = REPO / "tests" / "fixtures" / "docs-media" / "manifest.toml"


def _tool() -> ModuleType:
    spec = importlib.util.spec_from_file_location("docs_media", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_placeholders_match_the_manifest_file_names(tmp_path: Path) -> None:
    tool = _tool()
    tool.placeholders(tmp_path, FIXTURE)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["flow.gif", "flow.webm", "one.png"]
    assert tool.file_names(tool.load_manifest(FIXTURE)) == ["one.png", "flow.webm", "flow.gif"]


def test_placeholders_for_the_real_manifest(tmp_path: Path) -> None:
    tool = _tool()
    written = tool.placeholders(tmp_path)
    assert [p.name for p in written] == tool.file_names(tool.load_manifest())
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted(p.name for p in written)


def test_placeholders_are_valid_files(tmp_path: Path) -> None:
    tool = _tool()
    tool.placeholders(tmp_path, FIXTURE)
    image = (tmp_path / "one.png").read_bytes()
    assert image.startswith(b"\x89PNG\r\n\x1a\n")
    length, kind = struct.unpack(">I4s", image[8:16])
    header = image[16 : 16 + length]
    assert kind == b"IHDR" and struct.unpack(">II", header[:8]) == (1, 1)
    assert image[16 + length : 20 + length] == struct.pack(">I", zlib.crc32(kind + header))
    assert (tmp_path / "flow.gif").read_bytes().startswith(b"GIF89a")
    video = (tmp_path / "flow.webm").read_bytes()
    assert video.startswith(bytes.fromhex("1a45dfa3")) and b"webm" in video and b"V_VP8" in video
    assert len(video) < 1024


def test_every_manifest_entry_has_alt_text_and_a_unique_id() -> None:
    shots = _tool().load_manifest()
    assert [s["id"] for s in shots if not s.get("alt", "").strip()] == []
    ids = [s["id"] for s in shots]
    assert len(ids) == len(set(ids))


def test_check_site_names_missing_media(tmp_path: Path) -> None:
    tool = _tool()
    (tmp_path / "assets" / "media").mkdir(parents=True)
    (tmp_path / "assets" / "media" / "here.png").write_bytes(b"x")
    (tmp_path / "views").mkdir()
    (tmp_path / "views" / "index.html").write_text(
        '<img alt="a" src="../assets/media/here.png">'
        '<img src="../assets/media/gone.png" alt="b">'
        '<video controls><source src="../assets/media/flow.webm" type="video/webm"></video>'
        '<img src="https://example.com/x.png"><img src="data:image/png;base64,AA==">',
        encoding="utf-8",
    )
    assert tool.missing_media(tmp_path) == [
        "views/index.html: missing ../assets/media/gone.png",
        "views/index.html: missing ../assets/media/flow.webm",
    ]
    assert tool.main(["check-site", str(tmp_path)]) == 1
    (tmp_path / "views" / "index.html").write_text('<img src="../assets/media/here.png">', "utf-8")
    assert tool.main(["check-site", str(tmp_path)]) == 0


# --- the manifest covers every view, and every entry can be captured (task 8.2) -------------


def test_fixture_bad_manifest_entries_are_named() -> None:
    tool = _tool()
    shots = tool.load_manifest(FIXTURE.parent / "bad-manifest.toml")
    assert tool.manifest_problems(shots, FIXTURE.parent / "views") == [
        "spin: kind 'movie' isn't one of ['animation', 'screenshot']",
        "spin: no alt text",
        "spin: steps 'twirl' isn't a step the script defines",
        "spin: needs a route (#view=...) and an expect selector",
        "view gauge: no screenshot entry with id 'gauge'",
    ]


def test_manifest_covers_every_view_and_every_entry_can_be_captured() -> None:
    tool = _tool()
    problems = tool.manifest_problems(tool.load_manifest())
    assert problems == [], "\n".join(problems)


# --- capture: corpus check and the sample lake's files (task 8.3) ---------------------------


def test_capture_without_the_corpus_exits_2_and_writes_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    tool = _tool()
    out, work = tmp_path / "media", tmp_path / "work"
    code = tool.main(
        ["capture", "--out", str(out), "--corpus-dir", str(tmp_path), "--work", str(work)]
    )
    err = capsys.readouterr().err
    first = tool.sample_entries(tool.corpus_manifest())[0]["name"]
    assert code == 2
    assert f"{tmp_path / first}" in err
    assert "python tools/fetch-corpus.py" in err
    assert not out.exists() and not work.exists()


def test_sample_lake_files_leave_out_the_damaged_copies() -> None:
    """The corpus files capture needs: the tutorial bundle's match and the empty hoot (each in
    its own lake), never the truncated copy of E10's rio hoot."""
    tool = _tool()
    names = [e["name"] for e in tool.sample_entries(tool.corpus_manifest())]
    assert names
    assert not [n for n in names if "truncated" in n]
    assert {e["group"] for e in tool.sample_entries(tool.corpus_manifest())} == {
        "2026-gacmp-q7",
        "2026-gadal-q11-empty",
    }


# --- the media lakes and the demo lake (docs-refresh-full-demo task 2.4, design D5) ---------

VIEW_SHOTS = ("replay", "history", "anomalies")


def test_media_lakes_hold_corpus_groups_only_for_the_shots_that_name_them() -> None:
    """Spec "Generated screenshots and animations": samples-v2, plus only the corpus matches a
    manifest entry names for a state the samples can't show."""
    tool = _tool()
    shots = tool.load_manifest()
    lakes = tool.media_lakes(shots)
    assert set(lakes) == {"sample", "quarantine", "triage", "tutorial"}
    assert lakes["sample"] == tool.Lake(groups=(), samples=True)
    assert lakes["triage"].copy_of == "sample"  # triage is permanent: its entries get a copy
    assert lakes["quarantine"].groups == ("2026-gadal-q11-empty",)
    assert not lakes["quarantine"].samples
    assert lakes["tutorial"].groups == ("2026-gacmp-q7",)  # the quickstart bundle's match alone
    assert not lakes["tutorial"].samples
    corpus = {group for lake in lakes.values() for group in lake.groups}
    assert {e["group"] for e in tool.sample_entries(tool.corpus_manifest(), shots)} == corpus
    for gone in ("2026-gacmp-p2", "2025-gacmp-q19", "2025-gadal-q30", "2026-gacmp-e10"):
        assert gone not in corpus


def test_every_view_shot_and_flow_is_on_samples_v2_alone() -> None:
    tool = _tool()
    shots = tool.load_manifest()
    lakes = tool.media_lakes(shots)
    named = [s for s in shots if s["id"] in VIEW_SHOTS or s["kind"] == "animation"]
    assert {s["id"] for s in named} >= set(VIEW_SHOTS)
    for shot in (s for s in named if s["view"] != "live"):
        lake = lakes[shot.get("lake", "sample")]
        source = lakes[lake.copy_of] if lake.copy_of else lake
        assert (source.groups, source.samples) == ((), True), shot["id"]


def test_the_incomplete_lake_adds_e10_only_when_a_shot_names_it() -> None:
    """E10's power-off hoots are the corpus state the troubleshooting shot shows; nothing else
    brings E10 into a lake."""
    tool = _tool()
    shots = tool.load_manifest()
    assert "incomplete" not in tool.media_lakes(shots)
    named = [*shots, {**shots[0], "id": "replay-incomplete", "lake": "incomplete"}]
    lakes = tool.media_lakes(named)
    assert lakes["incomplete"] == tool.Lake(groups=("2026-gacmp-e10",), samples=False)
    groups = {e["group"] for e in tool.sample_entries(tool.corpus_manifest(), named)}
    assert "2026-gacmp-e10" in groups and "2026-gacmp-e10-truncated" not in groups


def test_a_shot_naming_an_unknown_lake_is_refused() -> None:
    tool = _tool()
    shot = {**tool.load_manifest()[0], "lake": "everything"}
    assert tool.manifest_problems([shot], FIXTURE.parent / "views")[0] == (
        "replay: lake 'everything' isn't a lake the script builds"
    )


SAMPLE_LOGS = [Path("samples") / "logs" / "a.wpilog"]


def _fake_lakes(tool: ModuleType, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Stub the corpus check, the samples fetch and the CLI builds; record what each lake got."""
    built: dict[str, Any] = {}

    def build(
        work: Path,
        corpus: Path,
        entries: list[dict[str, Any]],
        theme: str,
        ok: tuple[int, ...] = (0,),
        extra: list[Path] | None = None,
    ) -> Path:
        built[work.name] = (sorted({e["group"] for e in entries}), list(extra or []))
        (work / "config").mkdir(parents=True)
        (work / "lake" / "report" / "data").mkdir(parents=True)
        (work / "lake" / "raw").mkdir()
        (work / "lake" / "raw" / "a.wpilog").write_bytes(b"raw")
        return work / "lake"

    monkeypatch.setattr(tool, "first_missing", lambda corpus, entries: None)
    monkeypatch.setattr(tool, "fetch_extra_samples", lambda cache: SAMPLE_LOGS)
    monkeypatch.setattr(tool, "build_sample_lake", build)
    return built


def test_capture_builds_the_media_lakes_and_a_fresh_demo_lake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tool = _tool()
    built = _fake_lakes(tool, monkeypatch)
    served: dict[str, Path] = {}
    monkeypatch.setenv("FLASHPOINT_CONFIG", str(tmp_path / "unused"))  # capture sets it
    monkeypatch.setattr(
        tool, "take_media", lambda lakes, shots, out, scratch: served.update(lakes) or []
    )
    monkeypatch.setattr(tool, "take_live", lambda shots, config, out, scratch: [])
    work = tmp_path / "work"
    assert tool.capture(tmp_path / "media", tmp_path / "corpus", work) == 0
    assert built == {
        "sample": ([], SAMPLE_LOGS),
        "quarantine": (["2026-gadal-q11-empty"], []),
        "tutorial": (["2026-gacmp-q7"], []),
    }
    assert set(served) == {"sample", "quarantine", "triage", "tutorial"}
    assert served["triage"] != served["sample"]
    assert (served["triage"] / "raw" / "a.wpilog").is_file()
    # The demo lake: a copy of the samples-v2 lake taken before any shot ran.
    assert (work / "demo" / "lake" / "report" / "data").is_dir()
    assert (work / "demo" / "config").is_dir()


def test_demo_lake_is_samples_v2_alone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec "Only JOHNSON sample matches": no corpus or samples-v1 match in the demo lake, and
    the demo needs no corpus."""
    tool = _tool()
    built = _fake_lakes(tool, monkeypatch)
    monkeypatch.setattr(
        tool, "first_missing", lambda *_: pytest.fail("the demo lake reads no corpus file")
    )
    exported: list[Path] = []
    monkeypatch.setattr(tool, "export_demo", lambda lake, config, site: exported.append(lake))
    monkeypatch.setattr(tool, "demo_problems", lambda site: [])
    monkeypatch.setattr(tool, "check_demo_in_browser", lambda site: [])
    work = tmp_path / "work"
    assert tool.main(["demo", str(tmp_path / "site"), "--work", str(work)]) == 0
    assert built == {"demo": ([], SAMPLE_LOGS)}
    assert exported == [work / "demo" / "lake"]
    assert all(key.startswith("2026johnson_qm") for key in tool.DEMO_MATCHES)
    # A demo lake capture already made is reused, not rebuilt.
    assert tool.main(["demo", str(tmp_path / "site"), "--work", str(work)]) == 0
    assert len(built) == 1 and exported == [work / "demo" / "lake"] * 2


# --- capture: one screenshot against a synthetic lake (task 8.4, browser marker) ------------


@pytest.fixture(scope="module")
def synthetic_site(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    from flashpoint.views.queries import HistoryQueries
    from flashpoint.web.server import FlashpointServer
    from tests.web.anomaly_lake import build_filter_lake

    lake, _ = build_filter_lake(tmp_path_factory.mktemp("media-lake"), replay=True)
    server = FlashpointServer(("127.0.0.1", 0), lake, HistoryQueries(lake))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()
    server.queries.close()


REPLAY_SHOT = {
    "id": "replay",
    "kind": "screenshot",
    "route": "#view=replay",
    "steps": "none",
    "expect": "nav.tabs a[data-view='replay'][aria-current='page']",
}


@pytest.mark.browser
def test_capture_writes_one_screenshot_within_budget(
    browser: Any, synthetic_site: str, tmp_path: Path
) -> None:
    tool = _tool()
    page, watch = tool.open_page(browser)
    try:
        started = time.monotonic()
        shot = tool.shoot(page, watch, synthetic_site, REPLAY_SHOT, tmp_path)
        elapsed = time.monotonic() - started
        assert page.viewport_size == {"width": 1440, "height": 900}
        assert page.evaluate("window.devicePixelRatio") == 2
        assert page.evaluate("new Date().toISOString()").startswith("2026-04-12T12:00:00")
    finally:
        page.context.close()
    data = shot.read_bytes()
    assert shot.name == "replay.png"
    assert data.startswith(b"\x89PNG\r\n\x1a\n")
    assert struct.unpack(">II", data[16:24]) == (2880, 1800)  # 1440x900 at scale 2
    assert len(data) <= tool.SCREENSHOT_BUDGET_KB * 1024
    assert elapsed < 30


@pytest.mark.browser
def test_capture_fails_a_shot_with_a_console_error(
    browser: Any, synthetic_site: str, tmp_path: Path
) -> None:
    tool = _tool()
    page, watch = tool.open_page(browser)
    page.add_init_script("console.error('docs-media test: boom')")
    try:
        with pytest.raises(tool.ShotError, match=r"replay: console error: docs-media test: boom"):
            tool.shoot(page, watch, synthetic_site, REPLAY_SHOT, tmp_path)
    finally:
        page.context.close()
    assert not (tmp_path / "replay.png").exists()


@pytest.mark.browser
def test_capture_blocks_a_request_to_another_host(
    browser: Any, synthetic_site: str, tmp_path: Path
) -> None:
    tool = _tool()
    # The app's own CSP already refuses this; bypass it so the capture's route filter is tested.
    page, watch = tool.open_page(browser, bypass_csp=True)
    page.add_init_script("fetch('https://example.com/beacon').catch(() => {})")
    try:
        with pytest.raises(
            tool.ShotError, match=r"blocked a request to another host: https://example\.com/beacon"
        ):
            tool.shoot(page, watch, synthetic_site, REPLAY_SHOT, tmp_path)
    finally:
        page.context.close()
    assert watch.remote == ["https://example.com/beacon"]


# --- animations: one short flow gives a WebM and a GIF within budget (task 8.5) -------------


@pytest.mark.browser
def test_one_flow_gives_a_webm_and_a_gif_within_budget(
    browser: Any, synthetic_site: str, tmp_path: Path
) -> None:
    tool = _tool()
    flow = {**REPLAY_SHOT, "id": "flow", "kind": "animation"}
    webm, gif = tool.record(browser, synthetic_site, flow, tmp_path / "out", tmp_path / "video")
    assert (webm.name, gif.name) == ("flow.webm", "flow.gif")
    assert webm.read_bytes().startswith(bytes.fromhex("1a45dfa3"))
    assert gif.read_bytes().startswith(b"GIF89a")
    assert struct.unpack("<H", gif.read_bytes()[6:8])[0] == tool.GIF_WIDTH
    assert 0 < tool.duration_s(webm) <= tool.ANIMATION_MAX_S
    assert webm.stat().st_size <= tool.WEBM_BUDGET_KB * 1024
    assert gif.stat().st_size <= tool.GIF_BUDGET_KB * 1024

    joined = tool.reel([webm, webm], tmp_path / "reel.mp4")
    assert joined.stat().st_size > 0
    assert tool.duration_s(joined) == pytest.approx(2 * tool.duration_s(webm), abs=1.0)


# --- the hosted Replay demo (group 9) -------------------------------------------------------


def test_demo_with_a_match_missing_fails_by_name(tmp_path: Path) -> None:
    tool = _tool()
    site = tmp_path / "demo"
    (site / "data").mkdir(parents=True)
    (site / "index.html").write_text("<!doctype html>", encoding="utf-8")
    (site / "data" / "2026johnson_qm7.js").write_text("FP.register({});", encoding="utf-8")
    assert tool.demo_problems(site, ("2026johnson_qm7", "2026johnson_qm15")) == [
        "demo: match 2026johnson_qm15 wasn't exported"
    ]


# check_demo_in_browser reads the opened demo into a DemoSeen and judges that; these stub the
# reading, so the judging runs without a browser (task 2.4).
SEEN_OK: dict[str, Any] = {
    "views": ("replay", "history", "anomalies"),
    "matches": 9,
    "team": "Sample data · 6829",
    "units": ("ctre:A", "ctre:B"),
    "lines": ("ctre:A", "ctre:B"),
    "beta": True,
    "triage": 0,
}


@pytest.fixture
def demo_seeing(monkeypatch: pytest.MonkeyPatch) -> Callable[..., list[str]]:
    tool = _tool()

    def check(**changes: Any) -> list[str]:
        seen = tool.DemoSeen(**{**SEEN_OK, **changes})
        page = SimpleNamespace(context=SimpleNamespace(close=lambda: None))
        monkeypatch.setattr(tool, "open_page", lambda browser: (page, tool.Watch()))
        monkeypatch.setattr(tool, "see_demo", lambda page, site: seen)
        problems: list[str] = tool.check_demo_in_browser(
            Path("demo"), tool.DEMO_MATCHES, browser=object()
        )
        return problems

    return check


def test_demo_check_passes_all_three_views(demo_seeing: Callable[..., list[str]]) -> None:
    assert demo_seeing() == []


def test_demo_check_reports_a_missing_history_or_anomalies_view(
    demo_seeing: Callable[..., list[str]],
) -> None:
    assert demo_seeing(views=("replay", "anomalies"), units=(), lines=()) == [
        "demo: no History view in the navigation"
    ]
    assert demo_seeing(views=("replay", "history"), beta=False) == [
        "demo: no Anomalies view in the navigation"
    ]


def test_demo_check_reports_history_with_no_unit_lines(
    demo_seeing: Callable[..., list[str]],
) -> None:
    assert demo_seeing(lines=()) == ["demo: History has no line for ctre:A, ctre:B"]
    assert demo_seeing(lines=("ctre:A",)) == ["demo: History has no line for ctre:B"]
    assert demo_seeing(units=(), lines=()) == ["demo: History lists no units"]


def test_demo_check_reports_a_triage_action_shown(demo_seeing: Callable[..., list[str]]) -> None:
    assert demo_seeing(triage=3) == [
        "demo: Anomalies shows 3 triage actions; the demo is read-only"
    ]


def test_demo_check_reports_a_missing_beta_note(demo_seeing: Callable[..., list[str]]) -> None:
    assert demo_seeing(beta=False) == ["demo: Anomalies doesn't show its BETA note"]


def test_demo_check_reports_served_only_views(demo_seeing: Callable[..., list[str]]) -> None:
    assert demo_seeing(views=("replay", "history", "anomalies", "setup", "live")) == [
        "demo: Setup is in the navigation; the static demo has no server for it",
        "demo: Live CAN is in the navigation; the static demo has no server for it",
    ]


def test_demo_check_still_reports_replay_and_the_header(
    demo_seeing: Callable[..., list[str]],
) -> None:
    assert demo_seeing(matches=7, team="Ignite Robotics") == [
        "demo: Replay lists 7 matches, not 9",
        "demo: the header reads 'Ignite Robotics', not 'Sample data · 6829'",
    ]


@pytest.mark.browser
def test_demo_export_opens_from_disk_named_as_sample_data(browser: Any, tmp_path: Path) -> None:
    from flashpoint.setup.init import init_config
    from tests.web.anomaly_lake import build_filter_lake

    tool = _tool()
    lake, _ = build_filter_lake(tmp_path / "lake", replay=True)
    config = tmp_path / "config"
    init_config(config, team=6829, lake=lake.root)
    site = tmp_path / "site" / "demo"
    tool.export_demo(lake.root, config, site)
    built = tuple(sorted(p.stem for p in (lake.root / "report" / "data").glob("*.js")))
    expected = tuple(key for key in built if key != "matches")
    assert tool.demo_problems(site, expected) == []
    assert not list(site.rglob("*.wpilog")) and not list(site.rglob("*.hoot"))  # --no-raw
    assert tool.check_demo_in_browser(site, expected, browser) == []


def test_live_can_episode_screenshot() -> None:
    """live-can-dropout-episodes task 6.6: a sustained-episode screenshot, from its own step."""
    tool = _tool()
    shots = {s["id"]: s for s in tool.load_manifest()}
    shot = shots["live-can-episode"]
    assert (shot["kind"], shot["view"], shot["steps"]) == ("screenshot", "live", "live-can-episode")
    assert shot["alt"] == (
        "Live CAN view: a device in a sustained dropout episode, highlighted,"
        " with its share of time dropped"
    )
    assert "live-can-episode" in tool.STEPS and "live-can-episode" in tool.STEP_FUNCTIONS
    assert "episode" in shots["live-can"]["alt"]
