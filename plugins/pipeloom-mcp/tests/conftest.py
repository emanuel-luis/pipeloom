from __future__ import annotations

from pathlib import Path

import pytest
from click.testing import CliRunner
from tests.conftest import make_project

from pipeloom.cli import main

YML = """config_version: 1
name: p
targets:
  ci:
    engine: {kind: memory}
    catalog: {kind: memory}
"""
MODELS = """models:
  - {name: a, sql: select 1 as x}
  - {name: b, sql: select * from a, inputs: {a: {ref: a}}}
"""
CHANGED = MODELS.replace("select 1 as x", "select 2 as x")


def run_project(root: Path, run_id: str) -> None:
    argv = ["run", "--project-dir", str(root), "--target", "ci", "--run-id", run_id]
    result = CliRunner().invoke(main, argv)
    assert result.exit_code == 0, result.output


@pytest.fixture
def artifacts(tmp_path: Path) -> Path:
    root = make_project(tmp_path, {"pipeloom.yml": YML, "models/m.yml": MODELS})
    run_project(root, "run-one")
    make_project(tmp_path, {"pipeloom.yml": YML, "models/m.yml": CHANGED})
    run_project(root, "run-two")
    return root / "target"
