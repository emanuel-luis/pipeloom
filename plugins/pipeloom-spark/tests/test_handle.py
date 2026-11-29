"""ctx.spark's handle over a stand-in session: no Spark needed (ADR-0069 point 6)."""

from __future__ import annotations

from typing import Any

import pytest

from pipeloom.engine.types import ReadSpec, Relation, TargetRef
from pipeloom_spark.handle import SparkHandle, sql_name


class _Catalog:
    def ident(self, target: TargetRef) -> str:
        return f"`{target.catalog}`.`{target.schema}`.`{target.name}`"


class _Session:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any, Any]] = []
        self.conf = "conf"

    def sql(self, query: str, *args: Any, **kwargs: Any) -> str:
        self.calls.append((query, args, kwargs))
        return "frame"

    def table(self, name: str) -> str:
        return f"table {name}"


SPECS = {
    "orders": ReadSpec("table", table=TargetRef("main", "s", "orders")),
    "nation": ReadSpec("delta", location="/w/nation"),
    "raw": ReadSpec("csv", location="/r/raw.csv"),
}


def handle(session: _Session) -> SparkHandle:
    return SparkHandle(
        session,
        _Catalog(),
        lambda name: SPECS.get(name.lower()),
        lambda name: Relation(f"read {name}", "spark", True),
    )


def test_sql_rewrites_input_names_and_passes_arguments() -> None:
    s = _Session()
    handle(s).sql("select * from ORDERS join nation n where x = :x", args={"x": 1})
    query, _, kwargs = s.calls[0]
    assert "`main`.`s`.`orders` AS ORDERS" in query and "delta.`/w/nation` AS n" in query
    assert kwargs == {"args": {"x": 1}}


def test_sql_without_inputs_is_unchanged_and_csv_has_no_name() -> None:
    s = _Session()
    handle(s).sql("select  1")
    assert s.calls[0][0] == "select  1"
    with pytest.raises(ValueError, match="no Spark SQL name"):
        handle(s).sql("select * from raw")


def test_table_reads_inputs_and_passes_other_names() -> None:
    h = handle(_Session())
    assert h.table("orders") == "read orders"
    assert h.table("other") == "table other"
    assert h.conf == "conf"


def test_sql_name_of_intermediate_is_its_delta_path() -> None:
    assert sql_name(_Catalog(), ReadSpec("intermediate", location="/a/b")) == "delta.`/a/b`"
    assert sql_name(_Catalog(), ReadSpec("ephemeral")) is None
