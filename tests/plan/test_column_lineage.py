"""Column lineage in the manifest (ADR-0060): outside the plan hash, incomplete without failing."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from click.testing import CliRunner

pytest.importorskip("sqlglot")

from pipeloom.api import Project, ProjectOptions
from pipeloom.cli import main
from pipeloom.plan.lineage import CACHE_FILE
from tests.conftest import make_project

CONFIG = (
    "config_version: 1\nname: lin\npython_paths: [src]\nmodel_paths: [src]\n"
    "sources:\n  - name: raw\n    tables:\n      - name: orders\n        table: main.orders\n"
    "targets:\n  dev:\n    engine: {kind: memory}\n    catalog: {kind: memory}\n"
    "default_target: dev\n"
)
MODELS = """\
from pipeloom import model, source


@model(inputs={"orders": source("raw", "orders")}, materialized="table")
def stg(ctx, orders):
    return ctx.sql("select id, amount * 2 as double_amount from orders where amount > 0")


@model(materialized="table")
def fct(ctx, stg):
    return ctx.sql("select id, sum(double_amount) as total from stg group by id")


@model(materialized="table")
def odd(ctx, stg):
    return ctx.sql("select a from stg join stg as s2 on stg.id = s2.id")


@model(materialized="table")
def broken(ctx, stg):
    return ctx.sql("selec nonsense (")
"""


def project(tmp_path: Path) -> Path:
    return make_project(tmp_path, {"pipeloom.yml": CONFIG, "src/m.py": MODELS})


def test_lineage_is_in_the_plan_but_not_in_its_hash(tmp_path: Path) -> None:
    root = project(tmp_path)
    opts = ProjectOptions(project_dir=root, env={})
    plain = Project(opts).compile().value
    plan = Project(opts).compile(lineage=True).value
    assert plain is not None and plan is not None
    assert plan.metadata.plan_hash == plain.metadata.plan_hash
    assert plain.nodes["model.lin.stg"].column_lineage is None
    stg = plan.nodes["model.lin.stg"].column_lineage
    assert stg is not None
    assert stg["double_amount"]["complete"] is True
    inputs = stg["double_amount"]["inputs"]
    assert {
        "input": "orders",
        "column": "amount",
        "kind": "DIRECT",
        "subtype": "TRANSFORMATION",
    } | {"node": "source.lin.raw.orders"} in inputs
    assert any(i["kind"] == "INDIRECT" and i["subtype"] == "FILTER" for i in inputs)
    fct = plan.nodes["model.lin.fct"].column_lineage
    assert fct is not None and fct["total"]["inputs"][0]["node"] == "model.lin.stg"
    assert fct["total"]["inputs"][0]["subtype"] == "AGGREGATION"


def test_unqualifiable_sql_is_incomplete_and_compile_exits_zero(tmp_path: Path) -> None:
    root = project(tmp_path)
    result = CliRunner().invoke(main, ["compile", "--project-dir", str(root), "--stable"])
    assert result.exit_code == 0, result.output
    nodes = json.loads((root / "target/manifest.json").read_text())["nodes"]
    assert nodes["model.lin.odd"]["column_lineage"]["a"]["complete"] is False
    assert nodes["model.lin.broken"]["column_lineage"]["*"]["complete"] is False
    assert nodes["model.lin.stg"]["column_lineage"]["id"]["complete"] is True
    assert (root / CACHE_FILE).exists()


def test_no_lineage_flag_leaves_the_field_out(tmp_path: Path) -> None:
    root = project(tmp_path)
    result = CliRunner().invoke(main, ["compile", "--project-dir", str(root), "--no-lineage"])
    assert result.exit_code == 0, result.output
    nodes = json.loads((root / "target/manifest.json").read_text())["nodes"]
    assert all("column_lineage" not in n for n in nodes.values())
    assert not (root / CACHE_FILE).exists()


def test_cache_is_reused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = project(tmp_path)
    opts = ProjectOptions(project_dir=root, env={})
    first = Project(opts).compile(lineage=True).value
    assert first is not None
    import pipeloom.plan.lineage as lin

    def boom(*a: object, **k: object) -> None:
        raise AssertionError("analysed again")

    monkeypatch.setattr(lin, "analyse", boom)
    # Project.compile saves the cache; the second compile reads it
    second = Project(opts).compile(lineage=True).value
    assert second is not None and second.nodes == first.nodes


def test_lineage_command_without_sqlglot_names_the_extra(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sys.modules["pipeloom.cli.lineage"], "_sqlglot_version", lambda: "")
    root = project(tmp_path)
    result = CliRunner().invoke(
        main, ["lineage", "--project-dir", str(root), "--column", "fct.total"]
    )
    assert result.exit_code == 2 and "pipeloom[sqlglot]" in result.output


def test_lineage_command_traces_upstream(tmp_path: Path) -> None:
    root = project(tmp_path)
    args = ["lineage", "--project-dir", str(root), "--column", "fct.total"]
    result = CliRunner().invoke(main, [*args, "--indirect"])
    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert lines[0] == "fct.total"
    assert "  stg.double_amount" in lines
    assert "    orders.amount" in lines
    assert "  [GROUP_BY] stg.id" in lines
    bad = CliRunner().invoke(main, ["lineage", "--project-dir", str(root), "--column", "fct.nope"])
    assert bad.exit_code == 2 and "columns:" in bad.output
    bad = CliRunner().invoke(main, ["lineage", "--project-dir", str(root), "--column", "fct"])
    assert bad.exit_code == 2


def test_lineage_cache_drops_entries_a_compile_no_longer_uses(tmp_path: Path) -> None:
    from pipeloom.plan.lineage import LineageCache

    path = tmp_path / "lineage.json"
    first = LineageCache(path)
    first.get("select 1 as a", None, {})
    first.get("select 2 as b", None, {})
    first.save()
    assert len(json.loads(path.read_text(encoding="utf-8"))["entries"]) == 2
    second = LineageCache(path)
    second.get("select 1 as a", None, {})
    second.save()  # nothing new was computed, but one entry went unused
    assert len(json.loads(path.read_text(encoding="utf-8"))["entries"]) == 1


def test_invalid_selector_leaves_the_lineage_cache_alone(tmp_path: Path) -> None:
    root = project(tmp_path)
    opts = ProjectOptions(project_dir=root, env={})
    assert Project(opts).compile(lineage=True).value is not None
    cache = root / CACHE_FILE
    before = cache.read_bytes()
    from pipeloom.graph.selectors import Selection

    bad = Project(opts).compile(selection=Selection(select=("unit:nope",)), lineage=True)
    assert bad.value is None
    assert cache.read_bytes() == before
