"""Gold, as polars LazyFrame code: two reports built from the silver tables."""

import polars as pl

from pipeloom import Expectation, ModelContext, model, row_count


def _order_lines(orders_enriched, lineitem_revenue):
    return orders_enriched.join(lineitem_revenue, on="order_key")


def _totals():
    return [
        pl.col("order_key").n_unique().cast(pl.Int64).alias("orders"),
        pl.col("net_revenue").sum().round(2).alias("net_revenue"),
    ]


@model(expectations=[Expectation(name="not_empty", check=row_count(min=1), on_violation="fail")])
def revenue_by_region_month(ctx: ModelContext, orders_enriched, lineitem_revenue):
    return (
        _order_lines(orders_enriched, lineitem_revenue)
        .with_columns(
            pl.col("order_date").dt.year().cast(pl.Int32).alias("order_year"),
            pl.col("order_date").dt.month().cast(pl.Int32).alias("order_month"),
        )
        .group_by("region", "nation", "order_year", "order_month")
        .agg(_totals())
    )


@model(expectations=[Expectation(name="not_empty", check=row_count(min=1), on_violation="fail")])
def top_customers(ctx: ModelContext, orders_enriched, lineitem_revenue):
    return (
        _order_lines(orders_enriched, lineitem_revenue)
        .group_by("customer_key", "customer_name", "nation", "region")
        .agg(_totals())
        .sort(["net_revenue", "customer_key"], descending=[True, False])
        .head(10)
    )
