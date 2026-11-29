"""Table names of ctx.spark.sql queries (ADR-0069 point 6)."""

from __future__ import annotations

import pytest

from pipeloom.engine.sqlnames import SqlNamesError, rewrite, table_names

PHYSICAL = {
    "orders": "delta.`/w/orders`",
    "customer": "`main`.`s`.`customer`",
    "tpch.nation": "parquet.`/d/nation`",
    "lineitem": "delta.`/w/lineitem`",
}


def physical(name: str) -> str | None:
    return PHYSICAL.get(name.lower())


def test_names_skip_ctes_functions_subqueries_hints_and_format_fields() -> None:
    q = (
        "with o as (select 1) select /*+ BROADCAST(customer) */ * from o join customer c "
        "join range(3) join {df} join (select * from x) s"
    )
    assert table_names(q) == ["customer", "x"]


def test_a_cte_named_like_a_model_is_not_a_read() -> None:
    assert table_names("with orders as (select 1) select * from orders") == []


def test_cte_scope_is_ordered() -> None:
    assert table_names("with orders as (select * from orders) select * from orders") == ["orders"]
    q = "with a as (select * from b), b as (select 1) select * from a join b"
    assert table_names(q) == ["b"]


def test_a_hint_is_not_rewritten() -> None:
    q = "select /*+ BROADCAST(customer) */ * from orders o join customer c on o.k = c.k"
    out = rewrite(q, physical)
    assert out == (
        "select /*+ BROADCAST(customer) */ * from delta.`/w/orders` o "
        "join `main`.`s`.`customer` c on o.k = c.k"
    )


def test_non_queries_have_no_names_and_pass_untouched() -> None:
    assert table_names("CACHE TABLE orders") == []
    assert rewrite("SET a = 1", physical) == "SET a = 1"


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (
            "select orders.id from orders  -- keep me\nwhere id > :lo and x = ?",
            "select orders.id from delta.`/w/orders` AS orders  -- keep me\nwhere id > :lo and x = ?",
        ),
        (
            "select * from orders VERSION AS OF 3 where 1 = 1",
            "select * from delta.`/w/orders` VERSION AS OF 3 AS orders where 1 = 1",
        ),
        (
            "select * from orders TIMESTAMP AS OF '2024-01-01' o",
            "select * from delta.`/w/orders` TIMESTAMP AS OF '2024-01-01' o",
        ),
        (
            "select * from `customer` TABLESAMPLE (10 PERCENT) join x",
            "select * from `main`.`s`.`customer` TABLESAMPLE (10 PERCENT) AS `customer` join x",
        ),
        (
            "select * from lineitem pivot (sum(a) for b in (1, 2))",
            "select * from delta.`/w/lineitem` AS lineitem pivot (sum(a) for b in (1, 2))",
        ),
        (
            "SELECT k, v FROM Tpch.Nation n WHERE n.k = ${min_key} QUALIFY row_number() OVER (ORDER BY k) = 1",
            "SELECT k, v FROM parquet.`/d/nation` n WHERE n.k = ${min_key} QUALIFY row_number() OVER (ORDER BY k) = 1",
        ),
        (
            "select *\n  from {df}\n  join orders on true",
            "select *\n  from {df}\n  join delta.`/w/orders` AS orders on true",
        ),
    ],
)
def test_rewrite_splices_names_into_the_original_text(query: str, expected: str) -> None:
    assert rewrite(query, physical) == expected


def test_nothing_to_replace_is_byte_for_byte() -> None:
    q = "select  *\nfrom   samples.tpch.orders  -- three parts pass through"
    assert rewrite(q, physical) == q


def test_unparseable_query_raises() -> None:
    with pytest.raises(SqlNamesError):
        table_names("select from where (")
