"""Reads in `pipeloom test` and binding (ADR-0069 points 3 and 4): given rows keyed by the alias a
read resolves to, ctx.spark names resolved as the compiler resolved them, and PLK602 for an
inputs= key only when the body does not read it."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from pipeloom.api import Project, ProjectOptions
from pipeloom.config.models import GivenConfig, UnitTestConfig
from pipeloom.discovery.loader import ModuleLoader
from pipeloom.engine.types import Column, ReadSpec, Relation, Schema
from pipeloom.platform import Identity
from pipeloom.runtime.context import RuntimeContext
from pipeloom.runtime.unit_tests import run_unit_test
from pipeloom.testing.clock import FakeClock
from tests.conftest import make_project

SPARK_PROJECT = """\
config_version: 1
name: shop
sources:
  - name: tpch
    format: parquet
    location: data
    tables:
      - name: nation
targets:
  dev:
    engine: {kind: spark}
    catalog: {kind: delta_path, root: warehouse}
"""
MODELS = """\
from pipeloom import model, source


@model
def by_read(ctx):
    return ctx.read(source("tpch", "nation"))


@model
def by_table(ctx):
    return ctx.spark.table("TPCH.Nation")


@model
def by_sql(ctx):
    return ctx.spark.sql("select * from tpch.nation")


@model
def stray(ctx, nation):
    return ctx.spark.table("elsewhere")
"""


class _Spark:
    """Stands in for a SparkSession: any call reaching it is a test failure."""

    def table(self, name: str) -> Any:
        raise AssertionError(f"the real session was asked for table {name}")

    def sql(self, query: str, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError(f"the real session was asked for {query}")


class _Rows:
    """A session with the plugin API 0.5 row methods and a Spark handle."""

    def from_rows(self, rows: Sequence[Mapping[str, Any]], schema: Schema) -> Relation:
        return Relation(list(rows), "fake", False)

    def to_rows(self, rel: Relation) -> list[dict[str, Any]]:
        return [dict(r) for r in rel.native]

    def schema(self, rel: Relation) -> Schema:
        return (Column("n_name", "string"),)

    def relation(self, native: Any) -> Relation:
        return Relation(native, "fake", False)

    def spark_handle(self, resolve: Any, read: Any) -> Any:
        from pipeloom_spark.handle import SparkHandle

        return SparkHandle(_Spark(), None, resolve, read)


def _rt(root: Path) -> RuntimeContext:
    return RuntimeContext(
        run_id="t",
        invocation_id="t",
        project="shop",
        target="dev",
        project_dir=root,
        clock=FakeClock(),
        identity=Identity("tester", "host"),
        vars={},
    )


def test_given_rows_reach_reads_and_spark_names(tmp_path: Path) -> None:
    root = make_project(
        tmp_path, {"pipeloom.yml": SPARK_PROJECT, "models/m.py": MODELS}, convert=False
    )
    outcome = Project(ProjectOptions(project_dir=root, env={})).compile()
    plan = outcome.value
    assert plan is not None, outcome.diagnostics
    names = ([n.name for n in plan.nodes.values()], [s.name for s in plan.sources.values()])
    rows = [{"n_name": "BRAZIL"}]
    case = UnitTestConfig(
        name="c", given={"nation": GivenConfig(rows=rows)}, expect=GivenConfig(rows=rows)
    )

    def run(model: str) -> Any:
        node = plan.nodes[f"model.shop.{model}"]
        with ModuleLoader(root, ["."]) as modules:
            return run_unit_test(
                _Rows(),  # type: ignore[arg-type]
                node,
                case,
                load=modules.load,
                rt=_rt(root),
                names=names,
            )

    assert run("by_read").passed
    assert run("by_table").passed  # TPCH.Nation is the input nation, whatever the case
    sql = run("by_sql")
    assert sql.code == "PLX115" and "no Spark SQL name" in sql.message
    stray = run("stray")
    assert stray.code == "PLX115" and "reads only given rows" in stray.message


def test_spec_for_given_rows_is_never_physical() -> None:
    from pipeloom_spark.handle import sql_name

    assert sql_name(None, ReadSpec("given")) is None


MEMORY = """\
config_version: 1
name: shop
targets:
  dev:
    engine: {kind: memory}
    catalog: {kind: memory}
"""


def test_plk602_only_when_the_body_does_not_read_the_key(tmp_path: Path) -> None:
    models = (
        "from pipeloom import model, ref\n\n\n"
        "@model\ndef a(ctx):\n    return ctx.sql('select 1 as id')\n\n\n"
        "@model(inputs={'src': ref('a')})\ndef read_it(ctx):\n    return ctx.read('src')\n\n\n"
        "@model(inputs={'src': ref('a')})\ndef ignore_it(ctx):\n    return ctx.sql('select 1')\n"
    )
    root = make_project(tmp_path, {"pipeloom.yml": MEMORY, "models/m.py": models}, convert=False)
    outcome = Project(ProjectOptions(project_dir=root, env={})).validate()
    found = [(d.code, d.context.get("model")) for d in outcome.diagnostics if d.code == "PLK602"]
    assert found == [("PLK602", "ignore_it")]
