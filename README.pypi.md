# pipeloom

Write data models as Python functions. Run them on DuckDB, polars, pandas or Spark, locally or from Databricks,
Airflow and Dagster, with one event stream.

Data pipelines are usually written for one engine and one orchestrator, so moving or testing them means a rewrite.
With pipeloom a model is a plain Python function marked with `@model`, and the project is YAML. pipeloom validates
everything before it runs, compiles an immutable plan, and runs it unchanged on any supported engine. Every run writes
one event stream and `run_results.json`, so you can ask what ran, what failed and what was quarantined without
reading logs.

```python
from pipeloom import ModelContext, model


@model
def revenue_by_customer(ctx: ModelContext, orders_clean):
    return ctx.sql(
        "select customer_id, round(sum(amount), 2) as revenue from orders_clean group by customer_id"
    )
```

```console
$ pip install "pipeloom[duckdb]"     # or pipeloom[polars], pipeloom[pandas], pipeloom[spark]
$ uvx --from "pipeloom[duckdb]" pipeloom demo     # a sample project, built and tested in one command
$ pipeloom init my_project && cd my_project
$ pipeloom validate && pipeloom run
```

It includes incremental models, merge, replace_partitions and scd2 writes, contracts, expectations with quarantine,
unit and data tests, retries, timeouts and cancellation, plan diffs for CI, and plugins for Databricks, Airflow,
Dagster and OpenLineage. Batch only, with no scheduler or server of its own.

- Documentation: https://emanuel-luis.github.io/pipeloom/latest/
- Why pipeloom: https://emanuel-luis.github.io/pipeloom/latest/why/
- Source: https://github.com/emanuel-luis/pipeloom
- License: Apache-2.0
