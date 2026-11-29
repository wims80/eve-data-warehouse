"""Atomic JSON state files."""

import json
from pathlib import Path

import pytest

from evedw.sources.state_file import write_state


def test_writes_atomically_and_leaves_nothing_behind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "esi" / "policy.json"
    write_state(path, {"stopped": None})
    assert json.loads(path.read_text()) == {"stopped": None}

    def interrupted(*_args: object, **_kwargs: object) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr("evedw.sources.state_file.json.dump", interrupted)
    with pytest.raises(KeyboardInterrupt):
        write_state(path, {"stopped": "HTTP 420"})
    assert json.loads(path.read_text()) == {"stopped": None}  # the old state stands
    assert [p.name for p in path.parent.iterdir()] == ["policy.json"]
