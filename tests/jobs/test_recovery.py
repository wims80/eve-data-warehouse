"""Startup recovery of what a killed process left behind."""

from datetime import UTC, datetime

from evedw.domain.registry import ObjectStatus, RunStatus, Trigger
from evedw.jobs.recovery import recover_interrupted
from evedw.store.base import Registry
from tests.store.test_registry_contract import discovered

NOW = datetime(2026, 11, 29, 12, tzinfo=UTC)


def test_objects_left_mid_fetch_or_import_are_picked_up_again(registry: Registry) -> None:
    keys = [f"2026/killmails-2026-10-0{d}.tar.bz2" for d in (1, 2, 3)]
    registry.upsert_objects([discovered(k) for k in keys], now=NOW)
    registry.mark("killmails", keys[0], ObjectStatus.FETCHING)
    registry.mark("killmails", keys[1], ObjectStatus.IMPORTING)
    run = registry.start_run("sync:killmails", Trigger.SCHEDULE, {}, now=NOW)

    assert recover_interrupted(registry, now=NOW, reason="interrupted") == (1, 2)
    for key in keys[:2]:
        obj = registry.get_object("killmails", key)
        assert obj is not None and obj.status is ObjectStatus.FAILED
        assert obj.last_error == "interrupted"
    untouched = registry.get_object("killmails", keys[2])
    assert untouched is not None and untouched.status is ObjectStatus.NEW
    finished = registry.get_run(run.run_id)
    assert finished is not None and finished.status is RunStatus.CANCELLED
    # FAILED is pending, so the next sync takes them again.
    assert recover_interrupted(registry, now=NOW, reason="interrupted") == (0, 0)
