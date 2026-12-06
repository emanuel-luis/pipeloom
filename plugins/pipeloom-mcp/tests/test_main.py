"""The pipeloom-mcp entry point passes the resolved artifacts root to the server."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from pipeloom_mcp import server


class _Recorder:
    def __init__(self) -> None:
        self.roots: list[Path] = []
        self.transports: list[str] = []

    def build(self, root: Path) -> Any:
        self.roots.append(root)
        return self

    def run(self, transport: str) -> None:
        self.transports.append(transport)


@pytest.fixture
def recorder(monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    rec = _Recorder()
    monkeypatch.setattr(server, "build_server", rec.build)
    return rec


def test_artifacts_flag_sets_the_root(recorder: _Recorder, tmp_path: Path) -> None:
    server.main(["--artifacts", str(tmp_path)])
    assert recorder.roots == [tmp_path.resolve()]
    assert recorder.transports == ["stdio"]


def test_default_root_is_target_in_the_working_dir(
    recorder: _Recorder, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    server.main([])
    assert recorder.roots == [(tmp_path / "target").resolve()]
