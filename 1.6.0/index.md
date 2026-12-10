# pipeloom

**Write data models as Python functions. Run them on any engine, from any orchestrator.**

Data pipelines are usually written for one engine and one orchestrator, so moving them or testing them on a laptop means a rewrite. In pipeloom a model is a Python function marked with `@model`: its parameters are its inputs, and its body returns a frame or runs SQL. pipeloom checks the project, compiles it into a plan, and runs that plan on DuckDB, polars, pandas or Spark, locally, as a Databricks job, as an Airflow DAG or as Dagster assets. Every run writes the same events and artifacts.

From models to results. Source: [how-it-works.d2](https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/how-it-works.d2).

## Try it

```
$ uvx --from "pipeloom[duckdb]" pipeloom demo
```

One command writes a sample project, runs its unit tests, builds it and writes its docs site. The [Quickstart](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/quickstart/index.md) explains each step, and [Why pipeloom](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/why/index.md) says what problem it solves and when it is the wrong tool.

```
from pipeloom import Expectation, ModelContext, model, row_count


@model(expectations=[Expectation(name="not_empty", check=row_count(min=1), on_violation="fail")])
def revenue_by_customer(ctx: ModelContext, orders_clean):
    return ctx.sql("""
        select customer_id, count(*) as orders, round(sum(amount), 2) as revenue
        from orders_clean
        group by customer_id
    """)
```

## What you get

- **One project, many engines**

  ______________________________________________________________________

  The same models run on DuckDB, polars, pandas and Spark. `ctx.sql` is written in the engine's dialect, or in a dialect the model declares and pipeloom translates (sqlglot extra), and [portable models](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/portable-models/index.md) use one frame API everywhere.

- **Checked before it runs**

  ______________________________________________________________________

  Layered validation with file and line diagnostics, contracts, unit tests with given and expected rows, and data tests after the write. Every diagnostic has a code you can [look up](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/errors/index.md).

- **Incremental and safe writes**

  ______________________________________________________________________

  Watermarks with a lookback, `merge` with deletes, `replace_partitions`, `scd2`, schema-change policies, quarantine, retries, timeouts and idempotent writes.

- **Runs where your data lives**

  ______________________________________________________________________

  Locally, as one Databricks job per pipeline, as an Airflow 3.2+ DAG with a task or a watcher per model, or as Dagster assets. Any other orchestrator follows the [orchestrator protocol](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/orchestrators/index.md).

- **Observable by default**

  ______________________________________________________________________

  One typed event stream feeds the console, JSON logs, webhooks and [OpenLineage](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/openlineage/index.md). Every run writes a manifest and `run_results.json` with published JSON Schemas.

- **Safe to change**

  ______________________________________________________________________

  `plan --diff` sorts each change into a category before it merges, and `state:modified` selectors run only what changed. Since 1.0 the CLI, config, plugin API and artifact schemas follow [Semantic Versioning](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/stability/index.md).

## Where to go next

- **New here**

  ______________________________________________________________________

  [Quickstart](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/quickstart/index.md) runs a project in a minute. [Why pipeloom](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/why/index.md) explains the problem and the approach. [Concepts](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/concepts/index.md) names the moving parts.

- **Evaluating**

  ______________________________________________________________________

  [Compared with other tools](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/compare/index.md) sets pipeloom beside dbt, SQLMesh, dlt, Dagster, Airflow, Hamilton and Kedro. [Examples](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/examples/index.md) walk through four complete projects.

- **Running it for real**

  ______________________________________________________________________

  Guides cover [running](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/running/index.md), [incremental models](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/incremental/index.md), [data quality](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/quality/index.md) and the [Databricks](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/databricks/index.md) and [Airflow](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/airflow/index.md) plugins.

- **Something broke**

  ______________________________________________________________________

  Look the code up in [Error codes](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/errors/index.md), or read [Troubleshooting](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/faq/index.md).
