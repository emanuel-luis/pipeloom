"""ctx.read end to end on polars (ADR-0069): reads become inputs and return the input frames."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
from tests.conftest import make_project

from pipeloom.api import Project, ProjectOptions
from pipeloom.builtins.fs_table import FsTable
from pipeloom.events.bus import EventBus
from pipeloom.runtime.run import RunOptions
from pipeloom.testing.clock import FakeClock

PROJECT = (
    "config_version: 1\nname: shop\n"
    "sources:\n  - name: raw\n    format: csv\n    location: raw\n    tables:\n"
    "      - name: orders\n        location: orders.csv\n"
    "      - name: customers\n        location: customers.csv\n"
    "targets:\n  polars:\n    engine: {kind: polars}\n"
    "    catalog: {kind: filesystem, root: target/warehouse}\n"
    "    state: {kind: json, path: .pipeloom/state}\n    naming: {kind: none}\n"
)
MODELS = """import polars as pl

from pipeloom import model, ref, source


@model
def customers_clean(ctx, customers):
    return customers.filter(pl.col("name").is_not_null())


@model
def enriched(ctx):
    orders = ctx.read(source("raw", "orders"))
    assert ctx.read("customers_clean") is ctx.read("customers_clean")
    return orders.join(ctx.read("customers_clean"), on="cid")


def make(name, upstream):
    @model(name=name, inputs={"src": ref(upstream)})
    def body(ctx):
        return ctx.read("src").select("oid")

    return body


order_ids = make("order_ids", "enriched")
"""


def test_reads_run_on_polars(tmp_path: Path) -> None:
    root = make_project(
        tmp_path,
        {
            "pipeloom.yml": PROJECT,
            "models/m.py": MODELS,
            "raw/orders.csv": "oid,cid\n1,10\n2,20\n3,30\n",
            "raw/customers.csv": "cid,name\n10,Ana\n20,\n30,Bia\n",
        },
        convert=False,
    )
    clock = FakeClock(datetime(2026, 1, 1, tzinfo=UTC), step=timedelta(0))
    proj = Project(ProjectOptions(project_dir=root, target="polars", env={}), clock=clock)
    plan = proj.compile().value
    assert plan is not None
    assert plan.nodes["model.shop.enriched"].reads == ("customers_clean", "orders")
    assert plan.nodes["model.shop.order_ids"].reads == ("src",)
    with EventBus([], clock=clock, invocation_id="inv") as bus:
        outcome = proj.run(RunOptions(run_id="r1", workers=2), bus)
    assert outcome.exit_code == 0, outcome.diagnostics
    wh = root / "target" / "warehouse" / "main"
    files = FsTable(wh / "order_ids", clock=FakeClock()).files()
    ids = pl.scan_parquet([str(f) for f in files]).collect().sort("oid")
    assert ids.to_dicts() == [{"oid": 1}, {"oid": 3}]
    results = json.loads((root / "target" / "runs" / "r1" / "run_results.json").read_bytes())
    assert {r["status"] for r in results["results"]} == {"succeeded"}
