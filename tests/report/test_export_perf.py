"""Static export budget (design docs-refresh-full-demo D3): writing History and Anomalies for
the synthetic season (60 matches x 3 phases x 23 slots, 50 anomalies) takes at most 5 s and
1 GB peak memory."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = [
    pytest.mark.perf,
    pytest.mark.skipif(sys.platform == "win32", reason="peak RSS needs POSIX resource"),
]

BUDGET_S = 5.0
BUDGET_RSS_BYTES = 1 << 30

_EXPORT = """
import json, resource, sys, time
from pathlib import Path
from flashpoint import config
from flashpoint.report import export
from flashpoint.lake.paths import LakePaths

def own_peak():
    if sys.platform.startswith("linux"):
        with open("/proc/self/status") as status:
            for line in status:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) * 1024
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

lake, out = LakePaths(Path(sys.argv[1])), Path(sys.argv[2])
(out / "data").mkdir(parents=True)
keys = set(json.loads(sys.argv[3]))
started = time.perf_counter()
export._static_views(lake, out, keys, config.config_root(), "2026-12-14")
elapsed = time.perf_counter() - started
print(json.dumps({"export_s": elapsed, "peak_bytes": own_peak()}))
"""


def test_static_views_budget(tmp_path: Path) -> None:
    from tests.report.test_export import _season_anomalies
    from tests.views.season import build_season

    season = build_season(tmp_path / "lake")
    _season_anomalies(season.lake, season.match_keys, 50)
    done = subprocess.run(
        [sys.executable, "-c", _EXPORT, str(season.lake.root), str(tmp_path / "out"),
         json.dumps(season.match_keys)],
        capture_output=True, text=True,
    )  # fmt: skip
    assert done.returncode == 0, done.stdout + done.stderr
    found = json.loads(done.stdout.strip().splitlines()[-1])
    print(f"static History+Anomalies export: {found['export_s']:.2f} s,"
          f" peak {found['peak_bytes'] / 2**20:.0f} MB")  # fmt: skip
    assert found["export_s"] <= BUDGET_S
    assert found["peak_bytes"] <= BUDGET_RSS_BYTES
