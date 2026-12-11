"""The file-backed table store that process-boundary children share."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from pipeloom.testing import memory
from pipeloom.testing.memory import JsonTableStore, MemoryEngineOptions, _engine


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


def test_a_read_survives_a_transient_permission_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Opening a table file fails the same way while a sibling replaces it."""
    store = JsonTableStore(tmp_path)
    store["t"] = ({"id": 1},)
    real, calls = Path.read_text, []

    def flaky(self: Path, *args: object, **kwargs: object) -> str:
        calls.append(self)
        if len(calls) < 3:
            raise PermissionError(13, "Permission denied")
        return real(self, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(Path, "read_text", flaky)
    monkeypatch.setattr(memory.time, "sleep", lambda _s: None)
    assert store["t"] == ({"id": 1},)
    assert len(calls) == 3


def test_seeding_an_unchanged_table_does_not_rewrite_its_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every child of a process run seeds the same tables: only a change may replace a file."""
    opts = MemoryEngineOptions(tables={"raw.a": [{"id": 1}]}, root=tmp_path.as_posix())
    _engine(opts)
    monkeypatch.setattr(memory.os, "replace", lambda *_a: pytest.fail("rewrote an unchanged table"))
    _engine(opts)
