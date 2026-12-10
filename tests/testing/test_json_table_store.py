"""The file-backed table store that process-boundary children share."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from pipeloom.testing import memory
from pipeloom.testing.memory import JsonTableStore


def test_a_write_survives_a_transient_permission_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Windows answers PermissionError while a sibling child replaces the same table file."""
    real, calls = os.replace, []

    def flaky(src: Path, dst: Path) -> None:
        calls.append(src)
        if len(calls) < 3:
            raise PermissionError(5, "Access is denied")
        real(src, dst)

    monkeypatch.setattr(memory.os, "replace", flaky)
    monkeypatch.setattr(memory.time, "sleep", lambda _s: None)
    store = JsonTableStore(tmp_path)
    store["raw.payments"] = ({"id": 1},)
    assert len(calls) == 3
    assert store["raw.payments"] == ({"id": 1},)
    assert [p.name for p in tmp_path.iterdir()] == ["raw.payments.json"]


def test_a_permission_error_that_persists_is_raised_and_leaves_no_temp_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(src: Path, dst: Path) -> None:
        raise PermissionError(5, "Access is denied")

    monkeypatch.setattr(memory.os, "replace", refuse)
    monkeypatch.setattr(memory.time, "sleep", lambda _s: None)
    store = JsonTableStore(tmp_path)
    with pytest.raises(PermissionError):
        store["t"] = ({"id": 1},)
    assert list(tmp_path.iterdir()) == []
