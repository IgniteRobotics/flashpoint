"""The audit's time budget on a large lake.

Spec: import-status ("Audit budget": "Large lake"). The HTTP layer adds little on top; the API
tests cover the route.
"""

import time

import pytest

from flashpoint import config
from flashpoint.lake.paths import LakePaths
from flashpoint.views.audit import AuditQueries
from tests.views.audit_lake import CANIVORE, AuditLake, Hoot

pytestmark = pytest.mark.perf

EVENTS = ("gacmp", "gadal", "gasuw", "johnson", "gagai", "gaalb")
PER_EVENT = 50


@pytest.fixture(scope="module")
def large_lake(tmp_path_factory: pytest.TempPathFactory) -> LakePaths:
    build = AuditLake(tmp_path_factory.mktemp("audit-perf") / "lake")
    for e, code in enumerate(EVENTS):
        for n in range(1, PER_EVENT + 1):
            low = Hoot("rio", confidence="low", method="enable-edges")
            build.match(
                f"2026{code}_qm{n}",
                start=f"2026-0{e + 3}-0{1 + n % 3}T{8 + n % 10:02d}:{n % 60:02d}:00+00:00",
                hoots=(low if n % 7 == 0 else Hoot("rio"), Hoot(CANIVORE)),
                inventory="absent" if n % 2 else "present",
                unmapped=((CANIVORE, "TalonFX", 42),) if n % 5 == 0 else (),
                missing_signals=10,
            )
        build.quarantined(f"{code.upper()}_Q{PER_EVENT + 1}_rio_2026-03-08_12-30-00.hoot")
        build.schedule(f"2026{code}", list(range(1, PER_EVENT + 5)))
    return build.done()


def test_large_lake(large_lake: LakePaths) -> None:
    started = time.perf_counter()
    audit = AuditQueries(large_lake, config.config_root()).audit()
    all_events = time.perf_counter() - started
    assert sum(len(e["rows"]) for e in audit["events"]) >= len(EVENTS) * PER_EVENT
    assert all_events < 2.0, f"all events took {all_events:.2f} s"

    started = time.perf_counter()
    one = AuditQueries(large_lake, config.config_root()).audit(event="2026gacmp")
    one_event = time.perf_counter() - started
    assert [e["event"] for e in one["events"]] == ["2026gacmp"]
    assert one_event < 0.5, f"one event took {one_event:.2f} s"
