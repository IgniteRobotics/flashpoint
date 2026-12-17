"""Import details in Replay: the import light in the match header and its panel.

Spec: import-status ("Import details in Replay"). Design: import-status-view D-f.
"""

import json
from collections.abc import Iterator
from typing import Any

import pytest

from flashpoint import activity, config
from flashpoint.report.build import ReportBuilder
from flashpoint.report.export import export_static
from tests.report.lake import MatchLake, quiet_rows
from tests.web.test_browser import _open, _serve, _stop

pytestmark = pytest.mark.browser
playwright = pytest.importorskip("playwright.sync_api")
FIRST_SEEN = "2026-04-09T22:05:00+00:00"


@pytest.fixture(scope="module")
def site(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    root = tmp_path_factory.mktemp("replay-imports")
    lake = MatchLake(root / "lake")
    lake.add_match("2026gacmp_qm7", "q7", quiet_rows())
    q7_files = [dict(f) for f in lake.tables["files"]]
    lake.add_match("2026gacmp_qm8", "q8", quiet_rows(), start_utc="2026-04-09T22:30:00+00:00")
    names = {r["log_id"]: r["filename"] for r in lake.tables["logs"]}
    for f in lake.tables["files"]:
        f["first_seen"] = FIRST_SEEN
    lake.tables["aliases"] = [
        {"sha256": sha, "path": f"/Volumes/NO NAME/logs/{name}", "name": name,
         "seen": FIRST_SEEN}
        for sha, name in names.items()
    ]  # fmt: skip
    lake.tables["pulls"] = [
        {"source_kind": "volume", "source_id": "VOL-UUID-1",
         "remote_path": f"logs/{names[f['sha256']]}",
         "size": f["size"], "mtime_ns": 1, "sha256": f["sha256"], "status": "verified",
         "attempts": 0, "reason": None, "include_active": 0, "first_seen": FIRST_SEEN,
         "pulled_at": FIRST_SEEN}
        for f in q7_files
    ]  # fmt: skip
    built = lake.write_meta()
    cycle = activity.Run(built.meta, "acquire", environ={}, alive=False, trigger="acquire")
    cycle.start()
    cycle.event("pull-start", source="volume", label="NO NAME", files=len(q7_files))
    child = activity.Run(built.meta, "ingest", environ=cycle.child_env({}), alive=False)
    child.start(files=len(q7_files), skipped=0)
    for f in q7_files:
        child.event("file", name=names[f["sha256"]], sha256=f["sha256"], type=f["kind"],
                    result="success", reason=None, warnings=[], match="2026gacmp_qm7")  # fmt: skip
    child.end("ok", counts={})
    cycle.end("ok")
    builder = ReportBuilder(built, config.config_root())
    builder.build()
    builder.close()
    export = root / "export"
    export_static(built, export)
    server = _serve(built)
    yield {
        "served": f"http://127.0.0.1:{server.server_address[1]}/",
        "static": (export / "index.html").as_uri(),
        "names": names,
        "q7": [names[f["sha256"]] for f in q7_files],
    }
    _stop(server)


def _open_match(page: Any, url: str, key: str) -> Any:
    watch = _open(page, url, f"#view=replay&m={key}")
    page.wait_for_selector("#import-light[data-ready='true']")
    return watch


def test_q7_from_a_usb_stick(page: Any, site: dict[str, Any]) -> None:
    watch = _open_match(page, site["served"], "2026gacmp_qm7")
    light = page.locator("#import-light")
    assert light.get_attribute("aria-expanded") == "false"
    light.click()
    panel = page.locator("#import-details")
    assert light.get_attribute("aria-expanded") == "true" and panel.is_visible()
    rows = panel.locator("[data-file]")
    assert rows.count() == 3
    for name in site["q7"]:
        row = panel.locator(f"[data-file='{name}']")
        assert "USB stick" in row.inner_text() and "NO NAME" in row.inner_text()
    link = panel.locator("a[data-imports-row]")
    assert link.get_attribute("href").endswith("view=imports&event=2026gacmp&match=2026gacmp_qm7")
    assert watch.clean(), watch


def test_imported_before_the_journal(page: Any, site: dict[str, Any]) -> None:
    watch = _open_match(page, site["served"], "2026gacmp_qm8")
    page.click("#import-light")
    panel = page.locator("#import-details")
    rows = panel.locator("[data-file]")
    assert rows.count() == 3
    for i in range(3):
        text = rows.nth(i).inner_text()
        assert "arrival not recorded" in text and "2026" in text  # its first time in the lake
    assert watch.clean(), watch


def test_light_matches_the_audit_row(page: Any, site: dict[str, Any]) -> None:
    watch = _open_match(page, site["served"], "2026gacmp_qm7")
    level = page.locator("#import-light").get_attribute("data-level")
    reply = page.request.get(site["served"] + "api/imports/audit?event=2026gacmp")
    rows = {r["match_key"]: r for r in json.loads(reply.body())["events"][0]["rows"]}
    assert level == rows["2026gacmp_qm7"]["level"]
    assert page.locator("#import-light").get_attribute("aria-label") == f"Import status: {level}"
    page.click("#import-light")
    checks = page.locator("#import-details [data-check]")
    assert checks.count() == len(rows["2026gacmp_qm7"]["checks"])
    page.keyboard.press("Escape")
    assert page.locator("#import-light").get_attribute("aria-expanded") == "false"
    assert watch.clean(), watch


def test_static_export_shows_files_only(page: Any, site: dict[str, Any]) -> None:
    watch = _open(page, site["static"], "#view=replay&m=2026gacmp_qm7")
    page.wait_for_selector("#import-light[data-ready='true']")
    assert page.locator("#import-light").get_attribute("data-level") is None
    page.click("#import-light")
    panel = page.locator("#import-details")
    assert panel.locator("[data-file]").count() == 3
    text = panel.inner_text()
    assert "USB stick" not in text and "arrival" not in text
    assert panel.locator("[data-check]").count() == 0
    assert panel.locator("a[data-imports-row]").count() == 0
    assert watch.clean(), watch
