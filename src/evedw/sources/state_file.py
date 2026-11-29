"""Small JSON state files the clients keep beside the warehouse (``policy.json``)."""

import json
import os
import threading
from pathlib import Path
from typing import Any


def write_state(path: Path, payload: dict[str, Any]) -> None:
    """Write ``payload`` to ``path`` atomically. The temporary file is named for the process
    and thread: the service and an operator's `evedw ... resume` can write the same policy
    at once, and with one shared ``.tmp`` name one could promote the other's half-written
    file. A failed write leaves no temporary file behind."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        with tmp.open("w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=1, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        tmp.replace(path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
