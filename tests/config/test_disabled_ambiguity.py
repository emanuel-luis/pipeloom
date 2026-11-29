"""Decision 135 (ADR-0070 amendment): a bare name counts disabled source tables, so it stays
ambiguous (PLR210) in every target; an explicit source() binds, and a disabled one is PLR203."""

from __future__ import annotations

from pathlib import Path

import pytest

from pipeloom.api import Project, ProjectOptions
from tests.conftest import make_project

PROJECT = """\
config_version: 1
name: shop
sources:
  - name: raw
    format: memory
    location: raw
    tables:
      - name: orders
  - name: other
    format: memory
    location: other
    tables:
      - name: orders
targets:
  dev:
    engine: {kind: memory}
    catalog: {kind: memory}
  prod:
    engine: {kind: memory}
    catalog: {kind: memory}
    sources:
      - name: raw
        enabled: false
"""


def codes(root: Path, target: str) -> list[str]:
    outcome = Project(ProjectOptions(project_dir=root, target=target, env={})).validate()
    return sorted({d.code for d in outcome.diagnostics if d.severity.value == "error"})


@pytest.mark.parametrize("target", ["dev", "prod"])
def test_bare_name_is_ambiguous_in_every_target(tmp_path: Path, target: str) -> None:
    model = "from pipeloom import model\n\n\n@model\ndef stg(ctx, orders):\n    return orders\n"
    root = make_project(tmp_path, {"pipeloom.yml": PROJECT, "models/m.py": model}, convert=False)
    assert codes(root, target) == ["PLR210"]


def test_explicit_source_binds_and_a_disabled_one_is_plr203(tmp_path: Path) -> None:
    model = (
        "from pipeloom import model, source\n\n\n"
        "@model(inputs={'o': source('{group}', 'orders')})\ndef stg(ctx, o):\n    return o\n"
    )
    other = make_project(
        tmp_path / "other",
        {"pipeloom.yml": PROJECT, "models/m.py": model.replace("{group}", "other")},
        convert=False,
    )
    assert codes(other, "prod") == []
    raw = make_project(
        tmp_path / "raw",
        {"pipeloom.yml": PROJECT, "models/m.py": model.replace("{group}", "raw")},
        convert=False,
    )
    assert codes(raw, "dev") == []
    assert codes(raw, "prod") == ["PLR203"]


@pytest.mark.parametrize(
    "body",
    ['ctx.spark.table("orders")', 'ctx.spark.sql("select * from orders")', 'ctx.read("orders")'],
)
@pytest.mark.parametrize("target", ["dev", "prod"])
def test_body_names_are_ambiguous_in_every_target(tmp_path: Path, target: str, body: str) -> None:
    """ctx.spark names bind at compile time through the same rules as ctx.read (ADR-0069 points
    3 and 6), so disabled tables count for them too. Validation only: no Spark session."""
    model = f"from pipeloom import model\n\n\n@model\ndef stg(ctx):\n    return {body}\n"
    spark = PROJECT.replace(
        "{kind: memory}\n    catalog: {kind: memory}",
        "{kind: spark}\n    catalog: {kind: delta_path, root: w}",
    )
    root = make_project(tmp_path, {"pipeloom.yml": spark, "models/m.py": model}, convert=False)
    assert codes(root, target) == ["PLR210"]
