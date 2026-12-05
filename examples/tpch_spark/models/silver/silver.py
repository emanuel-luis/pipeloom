"""Silver, with the PySpark DataFrame API: one row per order with its customer, nation and region;
one row per line item with its net revenue.

`orders_enriched` names its four inputs in the body with `ctx.read` and joins DataFrames.
`lineitem_revenue` runs Spark SQL through `ctx.spark.sql`: the name `lineitem` in the query is
the bronze model, replaced by its physical name on the target (a Delta path here, a Unity Catalog
table on Databricks), and it becomes an input when the project compiles.
"""

from pyspark.sql import functions as F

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
        orders.join(customer, orders.o_custkey == customer.c_custkey)
        .join(nation, customer.c_nationkey == nation.n_nationkey)
        .join(region, nation.n_regionkey == region.r_regionkey)
        .select(
            F.col("o_orderkey").alias("order_key"),
            F.col("o_custkey").alias("customer_key"),
            F.col("c_name").alias("customer_name"),
            F.col("c_mktsegment").alias("market_segment"),
            F.col("n_name").alias("nation"),
            F.col("r_name").alias("region"),
            F.col("o_orderdate").alias("order_date"),
            F.col("o_orderstatus").alias("order_status"),
            F.col("o_totalprice").alias("total_price"),
        )
    )


@model(
    expectations=[
        Expectation(
            name="keys_present", check=not_null("order_key", "line_number"), on_violation="fail"
        ),
    ],
)
def lineitem_revenue(ctx: ModelContext):
    return ctx.spark.sql("""
        select
          l_orderkey as order_key,
          l_linenumber as line_number,
          l_quantity as quantity,
          l_extendedprice as extended_price,
          l_discount as discount,
          l_extendedprice * (1 - l_discount) as net_revenue,
          l_shipdate as ship_date
        from lineitem
    """)
