#!/usr/bin/env python3
"""Docs screenshots and animations from `docs/media-manifest.toml` (mvp-documentation, D-f).

    python tools/docs-media.py placeholders [--out DIR]
    python tools/docs-media.py vendor [--out DIR]
    python tools/docs-media.py check-site SITE_DIR
    python tools/docs-media.py capture [--out DIR] [--corpus-dir DIR] [--work DIR]

`placeholders` writes a tiny valid file for every manifest entry (a PNG per screenshot, a WebM
and a GIF per animation) so the docs site builds without the corpus. `vendor` fetches the pinned
Mermaid build (checked against its SHA-256) that the site serves itself, so diagrams render
offline. `check-site` fails when a built page shows an image or video whose file isn't in the
built site, or a diagram when the site has no renderer: Zensical's strict build checks neither
(ADR-0019). `capture` makes the real images: it checks corpus-v1 (exit 2
naming the first missing file), fetches GACMP Q73 and Q89 from the samples-v1 release (checked
against their SHA-256), builds a sample lake from five corpus groups and those two matches with
the real CLI, and shoots each entry. Only `capture` needs Flashpoint and the docs group installed.
"""

import argparse
import importlib.util
import os
import re
import shutil
import struct
import subprocess
import sys
import time
import tomllib
import zipfile
import zlib
from pathlib import Path
from types import ModuleType
from typing import Any, NamedTuple, NoReturn
from urllib.parse import unquote, urlsplit

REPO = Path(__file__).resolve().parents[1]
MANIFEST = REPO / "docs" / "media-manifest.toml"
MEDIA = REPO / "docs" / "guide" / "assets" / "media"
# The hosted demo is published under the demo page's own folder: demo.md is /<version>/demo/, the
# app is /<version>/demo/replay/ (gitignored; written by `demo`, or a stand-in by `placeholders`).
DEMO_SITE = REPO / "docs" / "guide" / "demo" / "replay"
DEMO_STAND_IN = (
    "<!doctype html><meta charset=utf-8><title>Flashpoint demo</title>"
    "<p>The hosted Replay demo is built when the docs are deployed.</p>\n"
)
SUFFIXES = {"screenshot": (".png",), "animation": (".webm", ".gif")}
OUT = REPO / "build" / "docs-media"
CORPUS_MANIFEST = REPO / "tests" / "corpus" / "manifest.toml"
FETCH_CORPUS = REPO / "tools" / "fetch-corpus.py"
# The corpus groups the sample lake is built from (design D-f). The empty hoot
# (2026-gadal-q11-empty) and the 60 % copy of E10's rio hoot (2026-gacmp-e10-truncated) stay
# out: the copy would add a second, partial rio hoot to E10. E10's own power-off hoots give the
# real INCOMPLETE badge.
SAMPLE_GROUPS = (
    "2026-gacmp-q7",
    "2026-gacmp-e10",
    "2026-gacmp-p2",
    "2025-gacmp-q19",
    "2025-gadal-q30",
)
DOCS_THEME = 'team_name = "Ignite Robotics"\nteam_number = 6829\n'
# The hosted demo's header reads "Sample data · 6829" (design D-h).
DEMO_THEME = 'team_name = "Sample data"\nteam_number = 6829\n'
DEMO_NAME = "Sample data · 6829"
# Every sample group's match; a demo missing one isn't published (spec "Hosted Replay demo").
DEMO_MATCHES = (
    "2025gacmp_qm19",
    "2025gadal_qm30",
    "2026gacmp_e10",
    "2026gacmp_pm2",
    "2026gacmp_qm7",
    "2026gacmp_qm73",
    "2026gacmp_qm89",
)
# Two more full matches for the sample lake (so History and the demo have more than Q7). They
# aren't corpus files: they're on the samples-v1 release, each a zip of logs/ and SHA256SUMS.
SAMPLES_RELEASE = "https://github.com/IgniteRobotics/flashpoint/releases/download/samples-v1"
EXTRA_SAMPLES = {
    "flashpoint-sample-2026gacmp_qm73.zip": (
        "f8c8e6989620a5f11000a6c8db646edd18caf195cfa1ccbad043af425c4c33a1"
    ),
    "flashpoint-sample-2026gacmp_qm89.zip": (
        "ff0502ca470a3012193b9fc150a54eb3fe48e3a0bc9f440489f6a2918e547e3d"
    ),
}
DEMO_BUDGET_MB = 15
EXIT_NO_CORPUS = 2
TUTORIAL_GROUP = "2026-gacmp-q7"  # the sample bundle's match (tools/build-sample-bundle.py)

# A 1x1 transparent GIF89a.
GIF = bytes.fromhex(
    "474946383961010001008000000000000000ff21f90401000000002c00000000010001000002024401003b"
)


VIEWS = REPO / "src" / "flashpoint" / "web" / "static" / "views"

# The named steps a manifest entry can run before its shot, each a short browser flow. `capture`
# runs them; a manifest entry naming one that isn't here is refused.
STEPS: dict[str, str] = {
    "none": "open the route and wait for `expect`",
    "replay-first-match": "open the first match in Replay's list",
    "replay-hottest-motor": "open the first match and select its hottest motor in the readout",
    "history-pick-motor": "pick the hottest motor's line in History",
    "anomaly-open-first": "open the first anomaly in the queue",
    "anomaly-triage": "open the first anomaly and choose INVESTIGATE",
    "live-can-shake": "wait for the fake robot's shake scenario to show dropouts and an episode",
    "live-can-episode": "wait for the fake robot's shake scenario to make a device sustained",
}


def manifest_problems(shots: list[dict[str, str]], views: Path = VIEWS) -> list[str]:
    """Entries that capture can't make, and views with no screenshot, by entry id or view."""
    problems = []
    for shot in shots:
        name = shot.get("id", "(no id)")
        if shot.get("kind") not in SUFFIXES:
            problems.append(f"{name}: kind {shot.get('kind')!r} isn't one of {sorted(SUFFIXES)}")
        if not str(shot.get("alt", "")).strip():
            problems.append(f"{name}: no alt text")
        if shot.get("steps") not in STEPS:
            problems.append(f"{name}: steps {shot.get('steps')!r} isn't a step the script defines")
        if not str(shot.get("route", "")).startswith("#") or not shot.get("expect"):
            problems.append(f"{name}: needs a route (#view=...) and an expect selector")
    screenshots = {s.get("id") for s in shots if s.get("kind") == "screenshot"}
    problems += [
        f"view {view.stem}: no screenshot entry with id {view.stem!r}"
        for view in sorted(views.glob("*.js"))
        if view.stem not in screenshots
    ]
    return problems


def load_manifest(path: Path = MANIFEST) -> list[dict[str, str]]:
    shots: list[dict[str, str]] = tomllib.loads(path.read_text(encoding="utf-8"))["shot"]
    return shots


def file_names(shots: list[dict[str, str]]) -> list[str]:
    """Every file the manifest's entries produce, in manifest order."""
    return [shot["id"] + suffix for shot in shots for suffix in SUFFIXES[shot["kind"]]]


def png() -> bytes:
    """A 1x1 transparent PNG."""

    def chunk(kind: bytes, data: bytes) -> bytes:
        crc = struct.pack(">I", zlib.crc32(kind + data))
        return struct.pack(">I", len(data)) + kind + data + crc

    header = struct.pack(">IIBBBBB", 1, 1, 8, 6, 0, 0, 0)  # 1x1, 8-bit RGBA
    pixels = zlib.compress(b"\x00\x00\x00\x00\x00")  # filter byte + one transparent pixel
    chunks = chunk(b"IHDR", header) + chunk(b"IDAT", pixels) + chunk(b"IEND", b"")
    return b"\x89PNG\r\n\x1a\n" + chunks


# One black 16x16 VP8 frame (made once with `ffmpeg -f lavfi -i color=c=black:s=16x16 -frames:v 1
# -c:v libvpx`); browsers play it, unlike a WebM with no frames.
WEBM = bytes.fromhex(
    "1a45dfa39f4286810142f7810142f2810442f381084282847765626d42878102428581021853806701000000"
    "000001ab114d9b74ba4dbb8b53ab841549a96653ac81a14dbb8b53ab841654ae6b53ac81c64dbb8c53ab8412"
    "54c36753ac8201134dbb8c53ab841c53bb6b53ac820195ec0100000000000059000000000000000000000000"
    "0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
    "0000000000000000000000000000000000000000000000000000000000000000001549a966a02ad7b1830f42"
    "404d80844c6176665741844c61766644898840440000000000001654ae6bc8ae010000000000003fd7810173"
    "c58800000000000000019c810022b59c83756e648881008685565f56503883810123e3838402625a00e090b0"
    "8110ba81109a810255b08455b981011254c367d07373cd63c08b63c588000000000000000167c89845a38745"
    "4e434f44455244878b4c617663206c696276707867c8a145a3884455524154494f4e44879330303a30303a30"
    "302e303430303030303030001f43b675a8e78100a3a3810000801002009d012a100010000047088585888584"
    "880202000c0d6000feffab50801c53bb6b91bb8fb38100b78af78101f1820168f08103"
)


MEDIA_SRC = re.compile(r"<(?:img|video|source)\b[^>]*?\ssrc=[\"']([^\"']+)[\"']", re.IGNORECASE)


# --- vendor: the diagram renderer, served by the docs site itself (docs-visual-polish, D2) ---

VENDOR = REPO / "docs" / "guide" / "assets" / "vendor"  # gitignored; written by `vendor`
# The release the theme's own loader asks unpkg for (`mermaid@12`), pinned. Bump by a deliberate
# PR: change both lines, and check How Flashpoint works renders.
MERMAID_VERSION = "12.3.0"
VENDORED = {
    "mermaid.min.js": (
        f"https://unpkg.com/mermaid@{MERMAID_VERSION}/dist",
        "336df803d87a38b70a01e736e666c8f7601d2ce42f5e47c8fafe5d721074b9a3",
    ),
}
DIAGRAM = re.compile(r"<pre\b[^>]*\sclass=[\"'](?:[^\"']*\s)?mermaid[\s\"']", re.IGNORECASE)


def vendor(out: Path = VENDOR) -> list[Path]:
    """Fetch each pinned file unless it's already there with the right SHA-256; a download that
    doesn't match its pin is refused, naming the file and both sums, and nothing is written."""
    fetch = _fetch_corpus()
    written: list[Path] = []
    for name, (url, digest) in VENDORED.items():
        target = out / name
        if not target.is_file() or fetch.sha256_of(target) != digest:
            out.mkdir(parents=True, exist_ok=True)
            part = out / f"{name}.part"
            fetch.download(name, url, part)
            got = fetch.sha256_of(part)
            if got != digest:
                part.unlink()
                raise SystemExit(f"vendor {name}: SHA-256 {got} doesn't match the pinned {digest}")
            part.replace(target)
        written.append(target)
    return written


def missing_renderer(site: Path) -> list[str]:
    """Each built page that shows a diagram when the site has no copy of the renderer."""
    if (site / "assets" / "vendor" / "mermaid.min.js").is_file():
        return []
    return [
        f"{page.relative_to(site).as_posix()}: shows a diagram, and the site has no"
        " assets/vendor/mermaid.min.js"
        for page in sorted(site.rglob("*.html"))
        if DIAGRAM.search(page.read_text(encoding="utf-8"))
    ]


def missing_media(site: Path) -> list[str]:
    """Every local image or video a built page shows whose file isn't in the site."""
    problems = []
    for page in sorted(site.rglob("*.html")):
        for source in MEDIA_SRC.findall(page.read_text(encoding="utf-8")):
            parts = urlsplit(source)
            if parts.scheme or parts.netloc or source.startswith("data:"):
                continue
            base = site if parts.path.startswith("/") else page.parent
            if not (base / unquote(parts.path).lstrip("/")).is_file():
                problems.append(f"{page.relative_to(site).as_posix()}: missing {source}")
    return problems


# --- capture: the corpus and the sample lake (task 8.3) --------------------------------------


def _fetch_corpus() -> ModuleType:
    spec = importlib.util.spec_from_file_location("fetch_corpus", FETCH_CORPUS)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def corpus_manifest(path: Path = CORPUS_MANIFEST) -> dict[str, Any]:
    with path.open("rb") as f:
        return tomllib.load(f)


def default_corpus_dir(manifest: dict[str, Any]) -> Path:
    root = os.environ.get("FLASHPOINT_CORPUS_DIR")
    base = Path(root) if root else Path.home() / ".cache" / "flashpoint" / "corpus"
    return base / str(manifest["version"])


def sample_entries(manifest: dict[str, Any]) -> list[dict[str, Any]]:
    """The corpus files the sample lake is built from, in manifest order."""
    return [e for e in manifest["file"] if e["group"] in SAMPLE_GROUPS]


def first_missing(corpus: Path, entries: list[dict[str, Any]]) -> str | None:
    """The first sample file that's absent or doesn't match the corpus manifest."""
    check = _fetch_corpus().is_valid
    return next((e["name"] for e in entries if not check(corpus / e["name"], e)), None)


def default_samples_dir() -> Path:
    root = os.environ.get("FLASHPOINT_SAMPLES_DIR")
    return Path(root) if root else Path.home() / ".cache" / "flashpoint" / "samples-v1"


def unpack_sample(archive: Path, folder: Path) -> list[Path]:
    """Unpack a sample zip into `folder` (once) and return its logs, each checked against the
    zip's SHA256SUMS."""
    sums = folder / "SHA256SUMS"
    if not sums.is_file():
        shutil.rmtree(folder, ignore_errors=True)
        with zipfile.ZipFile(archive) as unzipped:
            for name in unzipped.namelist():
                if name != "SHA256SUMS" and not (
                    name.startswith("logs/") and ".." not in Path(name).parts
                ):
                    raise SystemExit(f"sample {archive.name}: {name} is outside logs/")
            unzipped.extractall(folder)
    sha256_of = _fetch_corpus().sha256_of
    logs: list[Path] = []
    for line in sums.read_text(encoding="utf-8").splitlines():
        digest, name = line.split(maxsplit=1)
        path = folder / name.lstrip("*")
        if not path.is_file() or sha256_of(path) != digest:
            raise SystemExit(f"sample {archive.name}: {name} doesn't match its SHA256SUMS")
        logs.append(path)
    return logs


def fetch_extra_samples(cache: Path) -> list[Path]:
    """The extra samples' logs: each zip is downloaded unless it's cached with the right
    SHA-256, then unpacked and checked."""
    fetch = _fetch_corpus()
    logs: list[Path] = []
    for name, digest in EXTRA_SAMPLES.items():
        archive = cache / name
        if not archive.is_file() or fetch.sha256_of(archive) != digest:
            cache.mkdir(parents=True, exist_ok=True)
            part = archive.with_suffix(".zip.part")
            fetch.download(name, SAMPLES_RELEASE, part)
            if fetch.sha256_of(part) != digest:
                part.unlink()
                raise SystemExit(f"sample {name}: SHA-256 doesn't match the release's")
            part.replace(archive)
            shutil.rmtree(cache / name.removesuffix(".zip"), ignore_errors=True)
        logs += unpack_sample(archive, cache / name.removesuffix(".zip"))
    return logs


def build_sample_lake(
    work: Path,
    corpus: Path,
    entries: list[dict[str, Any]],
    theme: str,
    ok: tuple[int, ...] = (0,),
    extra: list[Path] | None = None,
) -> Path:
    """A lake of the sample matches, built with the real CLI; returns the lake folder.

    The configuration is a copy of the repository's `config/` (Ignite's robots, which these
    logs come from) plus `theme.toml`, so nobody's own configuration is read or written.
    """
    config = work / "config"
    lake = work / "lake"
    shutil.rmtree(work, ignore_errors=True)
    shutil.copytree(REPO / "config", config)
    (config / "theme.toml").write_text(theme, encoding="utf-8")
    env = {**os.environ, "FLASHPOINT_CONFIG": str(config), "FLASHPOINT_LAKE": str(lake)}
    files = [str(corpus / e["name"]) for e in entries] + [str(p) for p in extra or []]
    ingest = ["ingest", "--lake", str(lake), *files]
    retried: list[str] = []
    for run in range(1, INGEST_RUNS + 1):
        done = _flashpoint(ingest, env)
        found = parse_ingest_summary(done.stdout)
        if found is not None and found.counts["quarantined"]:
            if done.returncode not in ok:
                _fail(done, f"`flashpoint ingest` quarantined {', '.join(found.quarantined)}")
        elif found is not None and found.counts["failed"]:
            if run == INGEST_RUNS:
                _fail(done, f"still failed after {run} ingest runs: {', '.join(found.failed)}")
            sys.stderr.write(done.stdout + done.stderr)  # the reason, for #17
            print(
                f"ingest: retrying {', '.join(found.failed)} (run {run + 1} of {INGEST_RUNS})",
                flush=True,
            )
            retried += [name for name in found.failed if name not in retried]
            continue
        elif done.returncode not in ok:
            _fail(done, "`flashpoint ingest` failed")
        break
    if retried:
        print(f"ingest: retried {', '.join(retried)}; run {run} of {INGEST_RUNS} passed")
    done = _flashpoint(["report", "--lake", str(lake)], env)
    if done.returncode not in ok:
        _fail(done, "`flashpoint report` failed")
    return lake


INGEST_RUNS = 3  # an owlet crash (#17) leaves a file failed, and the next run reads it again
INGEST_COUNTS = re.compile(
    r"^(?P<ingested>\d+) ingested, (?P<skipped>\d+) skipped, (?P<failed>\d+) failed, "
    r"(?P<quarantined>\d+) quarantined, (?P<quarantined_earlier>\d+) quarantined earlier\b",
    re.MULTILINE,
)
INGEST_FAILED = re.compile(r"^\s*FAILED\s+(.+?): failed \(", re.MULTILINE)
INGEST_QUARANTINED = re.compile(r"^\s*QUARANTINED\s+(.+?): ", re.MULTILINE)


class IngestSummary(NamedTuple):
    counts: dict[str, int]
    failed: list[str]
    quarantined: list[str]


def parse_ingest_summary(stdout: str) -> IngestSummary | None:
    """This run's counts and file names from `flashpoint ingest`'s summary; None when absent.

    The count line is the last one: derive and Replay output can follow it.
    """
    lines = list(INGEST_COUNTS.finditer(stdout))
    if not lines:
        return None
    last = lines[-1]
    files = stdout[: last.start()]
    return IngestSummary(
        counts={key: int(value) for key, value in last.groupdict().items()},
        failed=INGEST_FAILED.findall(files),
        quarantined=INGEST_QUARANTINED.findall(files),
    )


def _flashpoint(args: list[str], env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    started = time.monotonic()
    cli = [sys.executable, "-m", "flashpoint", *args]
    done = subprocess.run(cli, env=env, check=False, capture_output=True, text=True)  # noqa: S603 - our own CLI
    print(f"{args[0]}: exit {done.returncode} in {time.monotonic() - started:.0f} s", flush=True)
    return done


def _fail(done: subprocess.CompletedProcess[str], message: str) -> NoReturn:
    sys.stderr.write(done.stdout + done.stderr)
    raise SystemExit(f"sample lake: {message}")


# --- capture: screenshots (task 8.4) --------------------------------------------------------

VIEWPORT = {"width": 1440, "height": 900}
SCALE = 2
CLOCK = "2026-04-12T12:00:00Z"
SCREENSHOT_BUDGET_KB = 500
WAIT_MS = 15_000
LIVE_WAIT_MS = 60_000  # the shake scenario takes a few updates to drop a device
DROPOUT = ".live-event[data-event='dropout']"
EPISODE_CARD = ".mech.mech--episode"
SUSTAINED_CARD = ".mech[data-state='sustained']"
LIVE_SEED = 6829  # the same dropouts every capture
LIVE_PERIOD_S = 0.5
# Always masked: the header's lake path names a folder on the capturing machine.
ALWAYS_MASK = ("#lake-path",)
MASK_COLOR = "#0A0806"  # the default amber palette's background, so a mask reads as blank


class ShotError(Exception):
    """A shot that can't be taken as specified: named, so the run says which entry failed."""


def _target(page: Any, selector: str, shot: dict[str, Any]) -> Any:
    """The first element for `selector`, or the first holding the entry's `target` text."""
    found = page.locator(selector)
    return (found.filter(has_text=shot["target"]) if shot.get("target") else found).first


# Pacing (docs-visual-polish D3): a recorded flow holds its start view, marks each element just
# before it's clicked, pauses after each click, and holds the result. Screenshots run the same
# steps unpaced.
START_HOLD_MS = 2000
MARK_MS = 800
STEP_PAUSE_MS = 1500
MARK_CLASS = "fp-docs-mark"
MARK_CSS = (
    f".{MARK_CLASS} {{ outline: 3px solid #FFFFFF !important; outline-offset: 3px !important;"
    " box-shadow: 0 0 0 7px rgba(255, 176, 0, 0.45) !important; }"
)


UNMARK = "mark => document.querySelectorAll('.' + mark).forEach(e => e.classList.remove(mark))"


def _press(page: Any, target: Any, pace: bool) -> None:
    """Click `target`; paced, scroll it into view and mark it first, and pause after."""
    if pace:
        target.scroll_into_view_if_needed()
        target.evaluate("(el, mark) => el.classList.add(mark)", MARK_CLASS)
        page.wait_for_timeout(MARK_MS)
    target.click()
    if pace:
        page.evaluate(UNMARK, MARK_CLASS)
        page.wait_for_timeout(STEP_PAUSE_MS)


def _first_match(page: Any, shot: dict[str, Any], pace: bool = False) -> None:
    _press(page, _target(page, ".match-btn:not(:has-text('NO ALIGNED SAMPLES'))", shot), pace)
    page.wait_for_selector(".match-btn[aria-current='page']", timeout=WAIT_MS)


def _open_first_anomaly(page: Any, shot: dict[str, Any], pace: bool = False) -> None:
    _press(page, _target(page, "#queue button.anom", shot), pace)
    page.wait_for_selector("#causes", timeout=WAIT_MS)


def _triage(page: Any, shot: dict[str, Any], pace: bool = False) -> None:
    """INVESTIGATE the first anomaly still new: an earlier entry may have triaged the first."""
    page.wait_for_selector("#queue button.anom", timeout=WAIT_MS)
    investigate = page.get_by_role("button", name="INVESTIGATE")
    queue = page.locator("#queue button.anom")
    items = queue.filter(has_text=shot["target"]).all() if shot.get("target") else queue.all()
    for item in items:
        _press(page, item, pace)
        page.wait_for_selector("#causes", timeout=WAIT_MS)
        if investigate.count():
            break
    else:
        raise ShotError("no anomaly in the queue is still new, so none can be triaged")
    _press(page, investigate, pace)
    save = page.locator("#triage-save")
    if save.count():
        _press(page, save, pace)
    page.get_by_role("button", name="MARK RESOLVED").wait_for(timeout=WAIT_MS)


def _nothing(_page: Any, _shot: dict[str, Any], _pace: bool = False) -> None:
    return None


def _hottest_motor(page: Any, shot: dict[str, Any], pace: bool = False) -> None:
    _first_match(page, shot, pace)  # no cursor: the readout lists match maxima, hottest first
    page.wait_for_selector("#readout tr", timeout=WAIT_MS)


def _pick_motor(page: Any, shot: dict[str, Any], pace: bool = False) -> None:
    _press(page, _target(page, "#rows tr button", shot), pace)


def _shake(page: Any, _shot: dict[str, Any], pace: bool = False) -> None:
    page.wait_for_selector(DROPOUT, timeout=LIVE_WAIT_MS)
    if pace:
        # The first dropout can arrive within a second: hold it, so the flow is long enough to
        # follow (it measured 5.9 s of the 6 s minimum without this).
        page.wait_for_timeout(STEP_PAUSE_MS)
    page.wait_for_selector(EPISODE_CARD, timeout=LIVE_WAIT_MS)


def _sustained(page: Any, _shot: dict[str, Any], _pace: bool = False) -> None:
    page.wait_for_selector(SUSTAINED_CARD, timeout=LIVE_WAIT_MS)


STEP_FUNCTIONS: dict[str, Any] = {
    "none": _nothing,
    "replay-first-match": _first_match,
    "replay-hottest-motor": _hottest_motor,
    "history-pick-motor": _pick_motor,
    "anomaly-open-first": _open_first_anomaly,
    "anomaly-triage": _triage,
    "live-can-shake": _shake,
    "live-can-episode": _sustained,
}
# What shows once each step's start view has loaded: a recording starts here, so its first frame
# is never the app's loading notice. A step not listed starts when its `expect` shows.
READY: dict[str, tuple[str, ...]] = {
    "replay-first-match": (".match-btn",),
    "replay-hottest-motor": (".match-btn",),
    "history-pick-motor": ("#rows tr button", "#chart canvas"),
    "anomaly-open-first": ("#queue button.anom",),
    "anomaly-triage": ("#queue button.anom",),
    "live-can-shake": ("#live-buses > *",),
    "live-can-episode": ("#live-buses > *",),
}


def run_steps(page: Any, shot: dict[str, Any], pace: bool) -> None:
    """The entry's steps; paced (recording only), after holding the start view."""
    if pace:
        page.add_style_tag(content=MARK_CSS)
        page.wait_for_timeout(START_HOLD_MS)
    STEP_FUNCTIONS[shot["steps"]](page, shot, pace)


def wait_until_ready(page: Any, shot: dict[str, Any], timeout: int = WAIT_MS) -> None:
    """The loading notice gone and the start view's own elements visible."""
    page.wait_for_selector("#app > .notice", state="detached", timeout=timeout)
    for selector in READY.get(shot["steps"], (shot["expect"],)):
        page.wait_for_selector(selector, state="visible", timeout=timeout)


class Watch:
    """Console errors, page errors and requests to anywhere but this laptop, during one shot."""

    def __init__(self) -> None:
        self.errors: list[str] = []
        self.remote: list[str] = []

    def problems(self, name: str) -> list[str]:
        return [f"{name}: console error: {e}" for e in self.errors] + [
            f"{name}: blocked a request to another host: {url}" for url in self.remote
        ]


def open_page(browser: Any, **context: Any) -> tuple[Any, Watch]:
    """A page with the docs' fixed context (design D-f), and its watch."""
    fixed = {"viewport": VIEWPORT, "device_scale_factor": SCALE, "color_scheme": "dark"}
    ctx = browser.new_context(**{**fixed, **context})
    page = ctx.new_page()
    page.clock.set_fixed_time(CLOCK)
    watch = Watch()

    def route(r: Any) -> None:
        url = urlsplit(r.request.url)
        if url.scheme in ("file", "data") or url.hostname in ("127.0.0.1", "localhost"):
            r.continue_()
        else:
            watch.remote.append(r.request.url)
            r.abort()

    page.on("console", lambda m: watch.errors.append(m.text) if m.type == "error" else None)
    page.on("pageerror", lambda e: watch.errors.append(str(e)))
    page.route("**/*", route)
    return page, watch


def encode_png(raw: bytes, budget_kb: int) -> bytes:
    """Optimise a screenshot; over budget, quantise it to 256 colours; still over, refuse."""
    import io

    from PIL import Image

    image = Image.open(io.BytesIO(raw))
    for candidate in (image, image.convert("RGB").quantize(256)):
        buffer = io.BytesIO()
        candidate.save(buffer, format="PNG", optimize=True)
        if buffer.tell() <= budget_kb * 1024:
            return buffer.getvalue()
    raise ShotError(f"over {budget_kb} KB even at 256 colours ({buffer.tell() // 1024} KB)")


def shoot(page: Any, watch: Watch, base_url: str, shot: dict[str, Any], out: Path) -> Path:
    """Take one screenshot entry: open its route, run its steps, wait for `expect`, save it."""
    name = shot["id"]
    page.goto(f"{base_url}/{shot['route']}")
    try:
        run_steps(page, shot, pace=False)
        page.wait_for_selector(shot["expect"], state="visible", timeout=WAIT_MS)
    except Exception as exc:  # Playwright raises its own error types; each names the shot
        raise ShotError(f"{name}: {shot['expect']!r} never showed ({exc})") from exc
    page.wait_for_load_state("networkidle")
    problems = watch.problems(name)
    if problems:
        raise ShotError("; ".join(problems))
    masks = [page.locator(s) for s in (*ALWAYS_MASK, *shot.get("mask", []))]
    raw = page.screenshot(full_page=False, mask=masks, mask_color=MASK_COLOR, animations="disabled")
    try:
        data = encode_png(raw, int(shot.get("budget_kb", SCREENSHOT_BUDGET_KB)))
    except ShotError as exc:
        raise ShotError(f"{name}: {exc}") from exc
    out.mkdir(parents=True, exist_ok=True)
    target = out / f"{name}.png"
    target.write_bytes(data)
    return target


# --- capture: animations and the reel (task 8.5) --------------------------------------------

VIDEO_SIZE = {"width": 1280, "height": 800}
ANIMATION_MIN_S = 6.0
ANIMATION_MAX_S = 20.0
GIF_BUDGET_KB = 3 * 1024
WEBM_BUDGET_KB = 2 * 1024
GIF_FPS = 12
GIF_WIDTH = 960
GIF_SMALLER = (10, 800)  # fps and width for a GIF that's over budget at the defaults
GIF_SMALLEST_FPS = 8  # and the last try, still over (design D3, risks)
REEL_MAX_S = 60.0
HOLD_MS = 3000  # keep the end state on screen this long before the recording stops
# A first frame with more than this share of its pixels within FLAT_LEVELS grey levels of its
# commonest shade is the loading notice (one short line on a flat background), not a loaded view.
# Calibrated 2026-11-23: the unpaced clips' loading frames measured 99.7 %, loaded views 72-84 %.
FIRST_FRAME_UNIFORM = 0.95
FLAT_LEVELS = 6
# The trimmed WebM: VP8 at a bitrate that keeps a 20 s flow inside WEBM_BUDGET_KB.
TRIM_VIDEO = ("-c:v", "libvpx", "-crf", "10", "-b:v", "750k", "-an")
DURATION = re.compile(r"Duration: (\d+):(\d+):(\d+(?:\.\d+)?)")


def ffmpeg() -> str:
    """The ffmpeg that imageio-ffmpeg bundles (docs group), so no system install is needed."""
    import imageio_ffmpeg

    return str(imageio_ffmpeg.get_ffmpeg_exe())


def _ffmpeg(*args: str) -> subprocess.CompletedProcess[str]:
    command = [ffmpeg(), "-hide_banner", "-y", *args]
    return subprocess.run(command, check=False, capture_output=True, text=True)  # noqa: S603 - the bundled ffmpeg


def duration_s(video: Path) -> float:
    """A video's length, from ffmpeg's own report of the file."""
    found = DURATION.search(_ffmpeg("-i", str(video)).stderr)
    if found is None:
        raise ShotError(f"{video.name}: ffmpeg reports no duration")
    hours, minutes, seconds = found.groups()
    return int(hours) * 3600 + int(minutes) * 60 + float(seconds)


def to_gif(webm: Path, gif: Path, fps: int = GIF_FPS, width: int = GIF_WIDTH) -> Path:
    """WebM to GIF: two-pass palette, 12 fps, 960 px wide (the README and Chief Delphi copy)."""
    palette = gif.with_suffix(".palette.png")
    scale = f"fps={fps},scale={width}:-1:flags=lanczos"
    steps = (
        ("-i", str(webm), "-vf", f"{scale},palettegen=stats_mode=diff", str(palette)),
        (
            "-i",
            str(webm),
            "-i",
            str(palette),
            "-lavfi",
            f"{scale}[x];[x][1:v]paletteuse=dither=bayer",
            str(gif),
        ),
    )
    try:
        for step in steps:
            done = _ffmpeg(*step)
            if done.returncode != 0:
                raise ShotError(
                    f"{gif.name}: ffmpeg failed: {done.stderr.strip().splitlines()[-1:]}"
                )
    finally:
        palette.unlink(missing_ok=True)
    return gif


def first_frame_uniformity(video: Path) -> float:
    """The share of the first frame's pixels near its commonest grey level (1.0: one flat shade)."""
    from PIL import Image

    still = video.with_name(video.name + ".first.png")
    try:
        done = _ffmpeg("-i", str(video), "-frames:v", "1", str(still))
        if done.returncode != 0 or not still.is_file():
            raise ShotError(f"{video.name}: ffmpeg can't read the first frame")
        with Image.open(still) as image:
            grey = image.convert("L").resize((160, 100))
    finally:
        still.unlink(missing_ok=True)
    counts = grey.histogram()
    commonest = max(range(256), key=counts.__getitem__)
    near = sum(counts[max(0, commonest - FLAT_LEVELS) : commonest + FLAT_LEVELS + 1])
    return float(near / (grey.width * grey.height))


def check_animation(name: str, webm: Path, gif: Path) -> None:
    """Everything capture asks of a recorded flow: long enough to follow, opening on a loaded
    view, and inside the length and size budgets."""
    length = duration_s(webm)
    if length < ANIMATION_MIN_S:
        raise ShotError(f"{name}: {length:.1f} s, under {ANIMATION_MIN_S:.0f} s")
    flat = first_frame_uniformity(webm)
    if flat > FIRST_FRAME_UNIFORM:
        raise ShotError(
            f"{name}: the first frame is {flat:.0%} one shade, like the app's loading screen"
        )
    check_budgets(name, webm, gif)


def check_budgets(name: str, webm: Path, gif: Path) -> None:
    length = duration_s(webm)
    if length > ANIMATION_MAX_S:
        raise ShotError(f"{name}: {length:.1f} s, over {ANIMATION_MAX_S:.0f} s")
    for path, budget in ((webm, WEBM_BUDGET_KB), (gif, GIF_BUDGET_KB)):
        size_kb = path.stat().st_size // 1024
        if size_kb > budget:
            raise ShotError(f"{name}: {path.name} is {size_kb} KB, over {budget} KB")


def trim(video: Path, start_s: float, target: Path) -> Path:
    """`video` from `start_s` on, re-encoded, so its first frame is the loaded start view."""
    done = _ffmpeg("-ss", f"{start_s:.3f}", "-i", str(video), *TRIM_VIDEO, str(target))
    if done.returncode != 0:
        raise ShotError(f"{target.name}: ffmpeg failed: {done.stderr.strip().splitlines()[-1:]}")
    return target


def record(
    browser: Any, base_url: str, shot: dict[str, Any], out: Path, scratch: Path
) -> list[Path]:
    """Record one animation entry, paced: WebM from Playwright, trimmed to start at the loaded
    view, then a GIF from it. Checks the length and size budgets; `capture` checks the rest
    (`check_animation`)."""
    name = shot["id"]
    videos = scratch / name
    # Playwright starts the video when the page opens, no earlier than this, so cutting at
    # (ready - started) never keeps a frame from before the view was ready.
    started = time.monotonic()
    # bypass_csp: the app's CSP (style-src 'self') refuses the marks' stylesheet. Only recordings
    # inject it; screenshots keep the app's own policy, so a CSP error still fails a capture.
    page, watch = open_page(
        browser,
        record_video_dir=str(videos),
        record_video_size=VIDEO_SIZE,
        viewport=VIDEO_SIZE,
        bypass_csp=True,
    )
    try:
        page.goto(f"{base_url}/{shot['route']}")
        wait_until_ready(page, shot, timeout=LIVE_WAIT_MS)
        ready_s = time.monotonic() - started
        run_steps(page, shot, pace=True)
        page.wait_for_selector(shot["expect"], state="visible", timeout=LIVE_WAIT_MS)
        page.wait_for_timeout(HOLD_MS)
    except Exception as exc:  # Playwright raises its own error types; each names the shot
        page.context.close()
        raise ShotError(f"{name}: {shot['expect']!r} never showed ({exc})") from exc
    video = page.video
    page.context.close()  # finishes the video file
    problems = watch.problems(name)
    if problems:
        raise ShotError("; ".join(problems))
    out.mkdir(parents=True, exist_ok=True)
    webm = trim(Path(video.path()), ready_s, out / f"{name}.webm")
    gif = to_gif(webm, out / f"{name}.gif")
    if gif.stat().st_size > GIF_BUDGET_KB * 1024:  # a busy screen: one smaller try, as PNGs get
        gif = to_gif(webm, gif, *GIF_SMALLER)
    if gif.stat().st_size > GIF_BUDGET_KB * 1024:  # still over: the README's GIF drops to 8 fps
        gif = to_gif(webm, gif, GIF_SMALLEST_FPS, GIF_SMALLER[1])
    check_budgets(name, webm, gif)
    return [webm, gif]


def reel(videos: list[Path], target: Path) -> Path:
    """Join the flow recordings into one video for the announcement (#81), 60 s at most."""
    total = sum(duration_s(v) for v in videos)
    if total > REEL_MAX_S:
        raise ShotError(
            f"{target.name}: the flows add up to {total:.1f} s, over {REEL_MAX_S:.0f} s"
        )
    listing = target.with_suffix(".txt")
    listing.write_text(
        "".join(f"file '{v.resolve().as_posix()}'\n" for v in videos), encoding="utf-8"
    )
    try:
        done = _ffmpeg(
            "-f", "concat", "-safe", "0", "-i", str(listing), "-c:v", "libx264",
            "-pix_fmt", "yuv420p", "-movflags", "+faststart", str(target),
        )  # fmt: skip
    finally:
        listing.unlink(missing_ok=True)
    if done.returncode != 0:
        raise ShotError(f"{target.name}: ffmpeg failed: {done.stderr.strip().splitlines()[-1:]}")
    return target


def take_live(shots: list[dict[str, Any]], config: Path, out: Path, scratch: Path) -> list[str]:
    """Live CAN entries: the fake robot's shake scenario on loopback, read by an in-process
    server, as `serve --robot-host 127.0.0.1` would (design D-f)."""
    import socket
    import threading

    from playwright.sync_api import sync_playwright

    from flashpoint.lake.paths import LakePaths
    from flashpoint.live.fake_robot import run_scenario
    from flashpoint.live.service import LiveCanService
    from flashpoint.live.slots import load_resolver
    from flashpoint.views.queries import HistoryQueries
    from flashpoint.web.server import FlashpointServer

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    stop = threading.Event()
    robot = threading.Thread(
        target=run_scenario, args=("shake", port, LIVE_PERIOD_S, stop, LIVE_SEED), daemon=True
    )
    robot.start()
    live = LiveCanService(["127.0.0.1"], port=port, resolver=load_resolver(config))
    lake = LakePaths(scratch / "live-lake")
    server = FlashpointServer(("127.0.0.1", 0), lake, HistoryQueries(lake), live=live)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    failed: list[str] = []
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch()
            for shot in shots:
                try:
                    made = _take(browser, base, shot, out, scratch)
                    print("made " + ", ".join(p.name for p in made), flush=True)
                except ShotError as exc:
                    failed.append(str(exc))
            browser.close()
    finally:
        stop.set()
        server.shutdown()
        server.server_close()
        server.queries.close()
        robot.join(timeout=5)
    return failed


def _take(browser: Any, base: str, shot: dict[str, Any], out: Path, scratch: Path) -> list[Path]:
    if shot["kind"] == "animation":
        webm, gif = record(browser, base, shot, out, scratch)
        check_animation(shot["id"], webm, gif)
        return [webm, gif]
    page, watch = open_page(browser)
    try:
        return [shoot(page, watch, base, shot, out)]
    finally:
        page.context.close()


# --- the hosted Replay demo (group 9) -------------------------------------------------------


def demo_problems(site: Path, expected: tuple[str, ...] = DEMO_MATCHES) -> list[str]:
    """What's wrong with an exported demo folder: missing matches, or over budget."""
    problems = [
        f"demo: match {key} wasn't exported"
        for key in expected
        if not (site / "data" / f"{key}.js").is_file()
    ]
    if not (site / "index.html").is_file():
        problems.append("demo: no index.html")
    size = sum(f.stat().st_size for f in site.rglob("*") if f.is_file())
    if size > DEMO_BUDGET_MB * 1024 * 1024:
        problems.append(f"demo: {size / 1048576:.1f} MB, over {DEMO_BUDGET_MB} MB")
    return problems


def export_demo(lake: Path, config: Path, site: Path) -> None:
    """`flashpoint report --static --no-raw` of the lake, with the demo theme in `config`."""
    shutil.rmtree(site, ignore_errors=True)
    (config / "theme.toml").write_text(DEMO_THEME, encoding="utf-8")
    env = {**os.environ, "FLASHPOINT_CONFIG": str(config)}
    args = ["report", "--lake", str(lake), "--static", str(site), "--no-raw"]
    command = [sys.executable, "-m", "flashpoint", *args]
    done = subprocess.run(command, env=env, check=False, capture_output=True, text=True)  # noqa: S603 - our own CLI
    print(done.stdout.strip(), flush=True)
    if done.returncode != 0:
        sys.stderr.write(done.stderr)
        raise SystemExit(f"demo: `flashpoint report --static` exited {done.returncode}")


def check_demo_in_browser(
    site: Path, expected: tuple[str, ...] = DEMO_MATCHES, browser: Any = None
) -> list[str]:
    """Open the demo from disk with every other host blocked: the matches are listed, the
    header names it as sample data, and the console stays clean."""
    if browser is None:
        from playwright.sync_api import sync_playwright

        with sync_playwright() as playwright:
            launched = playwright.chromium.launch()
            try:
                return check_demo_in_browser(site, expected, launched)
            finally:
                launched.close()
    page, watch = open_page(browser)
    try:
        page.goto((site / "index.html").resolve().as_uri() + "#view=replay&season=all")
        page.wait_for_selector(".match-btn", timeout=WAIT_MS)
        listed = page.eval_on_selector_all(".match-btn", "els => els.length")
        team = page.locator(".brand__team").text_content(timeout=WAIT_MS)
        page.wait_for_load_state("networkidle")
    finally:
        page.context.close()
    problems = watch.problems("demo")
    if listed < len(expected):
        problems.append(f"demo: Replay lists {listed} matches, not {len(expected)}")
    if team != DEMO_NAME:
        problems.append(f"demo: the header reads {team!r}, not {DEMO_NAME!r}")
    return problems


def demo(site: Path, corpus: Path | None, work: Path) -> int:
    """Build (or reuse) the sample lake, export the demo, and check it; nonzero on any problem."""
    lake = work / "sample" / "lake"
    if not (lake / "report" / "data").is_dir():
        manifest = corpus_manifest()
        corpus = corpus or default_corpus_dir(manifest)
        entries = sample_entries(manifest)
        missing = first_missing(corpus, entries)
        if missing is not None:
            print(f"corpus file missing or damaged: {corpus / missing}", file=sys.stderr)
            print("fetch the corpus first: python tools/fetch-corpus.py", file=sys.stderr)
            return EXIT_NO_CORPUS
        extra = fetch_extra_samples(default_samples_dir())
        build_sample_lake(work / "sample", corpus, entries, DOCS_THEME, extra=extra)
    export_demo(lake, work / "sample" / "config", site)
    problems = demo_problems(site) or check_demo_in_browser(site)
    for problem in problems:
        print(problem, file=sys.stderr)
    print(f"demo: {'failed' if problems else 'ok'} in {site}")
    return 1 if problems else 0


def capture(out: Path, corpus: Path | None, work: Path) -> int:
    manifest = corpus_manifest()
    corpus = corpus or default_corpus_dir(manifest)
    entries = sample_entries(manifest)
    missing = first_missing(corpus, entries)
    if missing is not None:
        print(
            f"corpus file missing or damaged: {corpus / missing}\n"
            "fetch the corpus first: python tools/fetch-corpus.py",
            file=sys.stderr,
        )
        return EXIT_NO_CORPUS
    extra = fetch_extra_samples(default_samples_dir())
    lake = build_sample_lake(work / "sample", corpus, entries, DOCS_THEME, extra=extra)
    os.environ["FLASHPOINT_CONFIG"] = str(
        work / "sample" / "config"
    )  # the in-process servers' theme
    empty = [e for e in manifest["file"] if e["group"] == "2026-gadal-q11-empty"]
    quarantine = build_sample_lake(
        work / "quarantine", corpus, empty, DOCS_THEME, ok=(0, 1)
    )  # 1: quarantined
    # Triage is permanent (the ledger only appends), so a second triage entry gets its own copy.
    triage = work / "triage" / "lake"
    shutil.rmtree(triage.parent, ignore_errors=True)
    shutil.copytree(lake, triage)
    # The first-event tutorial's shots show what a reader of it sees: the bundle's match alone.
    bundle = [e for e in manifest["file"] if e["group"] == TUTORIAL_GROUP]
    tutorial = build_sample_lake(work / "tutorial", corpus, bundle, DOCS_THEME)
    lakes = {"sample": lake, "quarantine": quarantine, "triage": triage, "tutorial": tutorial}
    shots = load_manifest()
    failed = take_media(lakes, [s for s in shots if s["view"] != "live"], out, work / "video")
    failed += take_live(
        [s for s in shots if s["view"] == "live"], work / "sample" / "config", out, work / "video"
    )
    for problem in failed:
        print(problem, file=sys.stderr)
    print(f"{len(shots) - len(failed)} of {len(shots)} entries in {out}")
    return 1 if failed else 0


def take_media(
    lakes: dict[str, Path], shots: list[dict[str, Any]], out: Path, scratch: Path
) -> list[str]:
    """Serve each lake on loopback and shoot or record its entries; returns the failures."""
    import threading

    from playwright.sync_api import sync_playwright

    from flashpoint.lake.paths import LakePaths
    from flashpoint.views.queries import HistoryQueries
    from flashpoint.web.server import FlashpointServer

    failed: list[str] = []
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        for lake_name, root in lakes.items():
            lake = LakePaths(root)
            server = FlashpointServer(("127.0.0.1", 0), lake, HistoryQueries(lake))
            threading.Thread(target=server.serve_forever, daemon=True).start()
            base = f"http://127.0.0.1:{server.server_address[1]}"
            try:
                for shot in (s for s in shots if s.get("lake", "sample") == lake_name):
                    try:
                        made = _take(browser, base, shot, out, scratch)
                        print("made " + ", ".join(p.name for p in made), flush=True)
                    except ShotError as exc:
                        failed.append(str(exc))
            finally:
                server.shutdown()
                server.server_close()
                server.queries.close()
        browser.close()
    return failed


def content(suffix: str) -> bytes:
    """The placeholder bytes for one media file type."""
    return {".png": png(), ".gif": GIF, ".webm": WEBM}[suffix]


def placeholders(out: Path, manifest: Path = MANIFEST) -> list[Path]:
    out.mkdir(parents=True, exist_ok=True)
    written = []
    for name in file_names(load_manifest(manifest)):
        target = out / name
        target.write_bytes(content(target.suffix))
        written.append(target)
    return written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    holders = commands.add_parser("placeholders", help="write a tiny stand-in for every entry")
    holders.add_argument("--out", type=Path, default=MEDIA, help=f"default: {MEDIA}")
    pinned = commands.add_parser("vendor", help="fetch the pinned diagram renderer by SHA-256")
    pinned.add_argument("--out", type=Path, default=VENDOR, help=f"default: {VENDOR}")
    check = commands.add_parser("check-site", help="fail on media a built page shows but lacks")
    check.add_argument("site", type=Path, help="the built site folder")
    shoot = commands.add_parser("capture", help="build the sample lake and capture every entry")
    shoot.add_argument("--out", type=Path, default=OUT, help=f"default: {OUT}")
    shoot.add_argument("--corpus-dir", type=Path, help="default: the fetch script's corpus folder")
    shoot.add_argument("--work", type=Path, default=REPO / "build" / "docs-media-lake",
                       help="where the sample lake is built")  # fmt: skip
    hosted = commands.add_parser("demo", help="export and check the hosted Replay demo (D-h)")
    hosted.add_argument("site", type=Path, help="where the demo goes, e.g. site/demo")
    hosted.add_argument("--corpus-dir", type=Path, help="default: the fetch script's corpus folder")
    hosted.add_argument("--work", type=Path, default=REPO / "build" / "docs-media-lake",
                        help="the sample lake (reused when capture built it)")  # fmt: skip
    joined = commands.add_parser("reel", help="join the captured flows into one video (#81)")
    joined.add_argument("--out", type=Path, default=OUT, help=f"the capture folder; default: {OUT}")
    args = parser.parse_args(argv)
    if args.command == "demo":
        return demo(args.site, args.corpus_dir, args.work)
    if args.command == "reel":
        flows = [args.out / f"{s['id']}.webm" for s in load_manifest() if s["kind"] == "animation"]
        missing = [f.name for f in flows if not f.is_file()]
        if missing:
            print(f"not captured yet: {', '.join(missing)}", file=sys.stderr)
            return 1
        print(reel(flows, args.out / "reel.mp4"))
        return 0
    if args.command == "capture":
        return capture(args.out, args.corpus_dir, args.work)
    if args.command == "vendor":
        for path in vendor(args.out):
            print(f"vendored {path}")
        return 0
    if args.command == "check-site":
        media = missing_media(args.site)
        renderer = missing_renderer(args.site)
        for problem in media + renderer:
            print(problem, file=sys.stderr)
        print(f"{len(media)} missing media files, {len(renderer)} diagrams without a renderer"
              f" in {args.site}")  # fmt: skip
        return 1 if media or renderer else 0
    written = placeholders(args.out)
    if not (DEMO_SITE / "index.html").is_file():
        DEMO_SITE.mkdir(parents=True, exist_ok=True)
        (DEMO_SITE / "index.html").write_text(DEMO_STAND_IN, encoding="utf-8")
    print(f"{len(written)} placeholders in {args.out}, and the demo's stand-in in {DEMO_SITE}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
