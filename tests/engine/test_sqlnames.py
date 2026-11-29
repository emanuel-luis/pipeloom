"""Table names of ctx.spark.sql queries (ADR-0069 point 6)."""

from __future__ import annotations

import pytest

from pipeloom.engine.sqlnames import SqlNamesError, rewrite, table_names

PHYSICAL = {
    "orders": "delta.`/w/orders`",
    "customer": "`main`.`s`.`customer`",
    "tpch.nation": "parquet.`/d/nation`",
}


def physical(name: str) -> str | None:
    return PHYSICAL.get(name.lower())


def test_names_skip_ctes_functions_subqueries_and_format_fields() -> None:
    q = "with o as (select 1) select * from o join customer c join range(3) join {df} join (select * from x) s"
    assert table_names(q) == ["customer", "x"]


def test_a_cte_named_like_a_model_is_not_a_read() -> None:
    assert table_names("with orders as (select 1) select * from orders") == []


def test_non_queries_have_no_names_and_pass_untouched() -> None:
    assert table_names("CACHE TABLE orders") == []
    assert rewrite("SET a = 1", physical) == "SET a = 1"


def test_rewrite_keeps_aliases_markers_and_fields() -> None:
    q = "select orders.id, n.n_name from orders join tpch.nation n where id > :lo and x = ? and y in (select v from {df})"
    out = rewrite(q, physical)
    assert "delta.`/w/orders` AS orders" in out
    assert "parquet.`/d/nation` AS n" in out
    assert ":lo" in out and "?" in out and "{df}" in out


def test_nothing_to_replace_is_byte_for_byte() -> None:
    q = "select  *\nfrom   samples.tpch.orders  -- three parts pass through"
    assert rewrite(q, physical) == q


def test_unparseable_query_raises() -> None:
    with pytest.raises(SqlNamesError):
        table_names("select from where (")
