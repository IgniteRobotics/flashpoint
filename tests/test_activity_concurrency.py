"""Processes writing the journal at once never interleave lines.

Spec: import-activity, "Journal writes never fail an import" ("Concurrent writers").
"""

import json
import subprocess
import sys
from pathlib import Path

WRITER = """
import sys
from pathlib import Path
from flashpoint import activity

run = activity.Run(Path(sys.argv[1]), sys.argv[2], environ={}, alive=False)
run.start(files=500)
for i in range(500):
    run.event("file", name=f"{sys.argv[2]}-{i:04}.hoot", n=i, pad="x" * 200)
run.end("ok")
print(run.id)
"""


def test_three_writers_at_once(tmp_path: Path) -> None:
    meta = tmp_path / "lake" / "meta"
    procs = [
        subprocess.Popen(
            [sys.executable, "-c", WRITER, str(meta), step],
            stdout=subprocess.PIPE,
            text=True,
        )
        for step in ("ingest", "rebuild", "acquire")
    ]
    ids = [p.communicate(timeout=120)[0].strip() for p in procs]
    assert all(p.returncode == 0 for p in procs)
    text = (meta / "activity.jsonl").read_text(encoding="utf-8")
    assert text.endswith("\n")
    lines = [json.loads(line) for line in text.splitlines()]  # every line is whole JSON
    assert len(lines) == 3 * 502
    for run_id in ids:
        mine = [line for line in lines if line["run"] == run_id]
        assert [m["kind"] for m in mine] == ["run-start"] + ["file"] * 500 + ["run-end"]
        assert [m["n"] for m in mine if m["kind"] == "file"] == list(range(500))
