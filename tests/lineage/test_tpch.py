"""Golden column lineage over the TPC-H queries (ADR-0060). Also what the weekly sqlglot job runs."""

from __future__ import annotations

import json
from collections.abc import Callable

import pytest

pytest.importorskip("sqlglot")

from pipeloom.plan.lineage import analyse
from tests.lineage.tpch import QUERIES, SCHEMA


def test_tpch_lineage_goldens(golden: Callable[[str, str], None]) -> None:
    got = {name: analyse(sql, None, SCHEMA) for name, sql in QUERIES.items()}
    golden("lineage/tpch.json", json.dumps(got, indent=2, sort_keys=True) + "\n")


@pytest.mark.parametrize("name", sorted(QUERIES))
def test_every_tpch_query_is_complete(name: str) -> None:
    out = analyse(QUERIES[name], None, SCHEMA)
    assert out["complete"], out.get("reason")
    assert out["columns"] and out["indirect"]


def test_q3_revenue_and_indirect_columns() -> None:
    out = analyse(QUERIES["q03"], None, SCHEMA)
    assert out["columns"]["revenue"]["sources"] == [
        ["lineitem", "l_discount", "AGGREGATION"],
        ["lineitem", "l_extendedprice", "AGGREGATION"],
    ]
    assert ["customer", "c_mktsegment", "filter"] in out["indirect"]
    assert ["lineitem", "l_orderkey", "group"] in out["indirect"]


def test_window_and_union_and_star() -> None:
    w = analyse(
        "select sum(a) over (partition by b order by c) as t from x", None, {"x": ["a", "b", "c"]}
    )
    assert w["columns"]["t"]["sources"] == [["x", "a", "TRANSFORMATION"]]
    assert [["x", "b", "window"], ["x", "c", "window"]] == w["indirect"]
    u = analyse("select a as k from x union all select b from y", None, {})
    assert u["columns"]["k"]["sources"] == [["x", "a", "IDENTITY"], ["y", "b", "IDENTITY"]]
    star = analyse("select * from x", None, {})
    assert not star["complete"] and star["columns"]["*"]["sources"] == [["x", "*", "IDENTITY"]]
    assert analyse("select * from x", None, {"x": ["a", "b"]})["complete"]


def test_unqualifiable_and_unparsable_sql_is_incomplete_not_an_error() -> None:
    two = analyse("select a from x join y on x.k = y.k", None, {})
    assert not two["complete"] and "no table" in two["reason"]
    bad = analyse("selec nonsense (", None, {})
    assert not bad["complete"] and bad["columns"] == {}
    ctas = analyse("create table t as select 1", None, {})
    assert ctas["complete"] and ctas["columns"] == {"1": {"complete": True, "sources": []}}


def test_table_function_source_is_an_unsupported_source_not_a_crash() -> None:
    out = analyse("select u.c as k from x, unnest(x.arr) as u(c)", None, {})
    assert not out["complete"]
    assert "unsupported source" in out["columns"]["k"]["reason"]
