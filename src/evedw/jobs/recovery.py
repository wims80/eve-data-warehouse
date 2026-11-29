"""Startup recovery: the state an earlier process left when it was killed mid-run.

Called when the writer lock is newly held, so nothing can still be working on it. A run
still queued or running is recorded as cancelled; an object still ``fetching`` or
``importing`` is marked failed, which a sync picks up again. Without the second step a
SIGKILL, OOM kill or power loss mid-object left it in a status no sync selects.
"""

import logging
from datetime import datetime

from evedw.domain.registry import ObjectStatus
from evedw.store.base import Registry

log = logging.getLogger(__name__)

UNFINISHED_OBJECT_STATUSES = frozenset({ObjectStatus.FETCHING, ObjectStatus.IMPORTING})


def recover_interrupted(registry: Registry, *, now: datetime, reason: str) -> tuple[int, int]:
    """Returns (runs cancelled, objects marked failed)."""
    runs = registry.cancel_unfinished_runs(now=now, error=reason)
    if runs:
        log.warning("recorded %d unfinished runs of an earlier process as cancelled", runs)
    objects = registry.objects(status=UNFINISHED_OBJECT_STATUSES)
    for obj in objects:
        registry.mark(obj.dataset, obj.object_key, ObjectStatus.FAILED, error=reason)
    if objects:
        log.warning(
            "marked %d objects an earlier process left %s as failed: %s",
            len(objects),
            "/".join(sorted(s.value for s in UNFINISHED_OBJECT_STATUSES)),
            ", ".join(f"{o.dataset}:{o.object_key}" for o in objects[:10]),
        )
    return runs, len(objects)
