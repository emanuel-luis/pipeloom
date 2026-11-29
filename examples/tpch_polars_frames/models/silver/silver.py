"""Silver, as polars LazyFrame code: one row per order with its customer, nation and region; one
row per line item with its net revenue.

`orders_enriched` names its four inputs in the body with `ctx.read`; `lineitem_revenue` takes
its one input as a parameter. Both bind the bronze model of that name.
"""

import polars as pl

from pipeloom import Expectation, ModelContext, model, not_null, unique


@model(
    expectations=[
        Expectation(
            name="keys_present", check=not_null("order_key", "customer_key"), on_violation="fail"
        ),
        Expectation(name="order_key_unique", check=unique("order_key"), on_violation="fail"),
    ],
)
def orders_enriched(ctx: ModelContext):
    orders = ctx.read("orders")
    customer = ctx.read("customer")
    nation = ctx.read("nation")
    region = ctx.read("region")
    return (
        orders.join(customer, left_on="o_custkey", right_on="c_custkey")
        .join(nation, left_on="c_nationkey", right_on="n_nationkey")
        .join(region, left_on="n_regionkey", right_on="r_regionkey")
        .select(
            pl.col("o_orderkey").alias("order_key"),
            pl.col("o_custkey").alias("customer_key"),
            pl.col("c_name").alias("customer_name"),
            pl.col("c_mktsegment").alias("market_segment"),
            pl.col("n_name").alias("nation"),
            pl.col("r_name").alias("region"),
            pl.col("o_orderdate").alias("order_date"),
            pl.col("o_orderstatus").alias("order_status"),
            pl.col("o_totalprice").alias("total_price"),
        )
    )


@model(
    expectations=[
        Expectation(
            name="keys_present", check=not_null("order_key", "line_number"), on_violation="fail"
        ),
    ],
)
def lineitem_revenue(ctx: ModelContext, lineitem):
    return lineitem.select(
        pl.col("l_orderkey").alias("order_key"),
        pl.col("l_linenumber").alias("line_number"),
        pl.col("l_quantity").alias("quantity"),
        pl.col("l_extendedprice").alias("extended_price"),
        pl.col("l_discount").alias("discount"),
        (pl.col("l_extendedprice") * (1 - pl.col("l_discount"))).alias("net_revenue"),
        pl.col("l_shipdate").alias("ship_date"),
    )
