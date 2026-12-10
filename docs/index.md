# pipeloom

**Write data models as Python functions. Run them on any engine, from any orchestrator.**

Data pipelines are usually written for one engine and one orchestrator, so moving them or testing them on a laptop
means a rewrite. In pipeloom a model is a Python function marked with `@model`: its parameters are its inputs, and its
body returns a frame or runs SQL. pipeloom checks the project, compiles it into a plan, and runs that plan on DuckDB,
polars, pandas or Spark, locally, as a Databricks job, as an Airflow DAG or as Dagster assets. Every run writes the
same events and artifacts.

<figure markdown="span">
  ![Python models and YAML are validated, compiled into a plan, run on an engine and a runner, and write tables, run artifacts and events.](diagrams/how-it-works.light.svg#only-light)
  ![Python models and YAML are validated, compiled into a plan, run on an engine and a runner, and write tables, run artifacts and events.](diagrams/how-it-works.dark.svg#only-dark)
  <figcaption>From models to results. Source: <a href="https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/how-it-works.d2">how-it-works.d2</a>.</figcaption>
</figure>

## Try it

```console
$ uvx --from "pipeloom[duckdb]" pipeloom demo
```

One command writes a sample project, runs its unit tests, builds it and writes its docs site. The
[Quickstart](quickstart.md) explains each step, and [Why pipeloom](why.md) says what problem it solves and when it is
the wrong tool.

```python
from pipeloom import Expectation, ModelContext, model, row_count


@model(expectations=[Expectation(name="not_empty", check=row_count(min=1), on_violation="fail")])
def revenue_by_region(ctx: ModelContext, orders_enriched, lineitem_revenue):
    return ctx.sql("""
        select o.region, round(sum(l.net_revenue), 2) as net_revenue
        from orders_enriched o
        join lineitem_revenue l on o.order_key = l.order_key
        group by o.region
    """)
```

## What you get

<div class="grid cards" markdown>

-   **One project, many engines**

    ---

    The same models run on DuckDB, polars, pandas and Spark. SQL in `ctx.sql` is translated to each engine's
    dialect, and [portable models](guide/portable-models.md) use one frame API everywhere.

-   **Checked before it runs**

    ---

    Layered validation with file and line diagnostics, contracts, unit tests with given and expected rows, and data
    tests after the write. Every diagnostic has a code you can [look up](reference/errors.md).

-   **Incremental and safe writes**

    ---

    Watermarks with a lookback, `merge` with deletes, `replace_partitions`, `scd2`, schema-change policies,
    quarantine, retries, timeouts and idempotent writes.

-   **Runs where your data lives**

    ---

    Locally, as one Databricks job per pipeline, as an Airflow DAG with a task or a watcher per model, or as Dagster
    assets. Any other orchestrator follows the [orchestrator protocol](guide/orchestrators.md).

-   **Observable by default**

    ---

    One typed event stream feeds the console, JSON logs, webhooks and [OpenLineage](guide/openlineage.md). Every run
    writes a manifest and `run_results.json` with published JSON Schemas.

-   **Safe to change**

    ---

    `plan --diff` sorts each change into a category before it merges, and `state:modified` selectors run only what
    changed. Since 1.0 the CLI, config, plugin API and artifact schemas follow [Semantic Versioning](reference/stability.md).

</div>

## Where to go next

<div class="grid cards" markdown>

-   **New here**

    ---

    [Quickstart](quickstart.md) runs a project in a minute. [Why pipeloom](why.md) explains the problem and the
    approach. [Concepts](concepts.md) names the moving parts.

-   **Evaluating**

    ---

    [Compared with other tools](compare.md) sets pipeloom beside dbt, SQLMesh, dlt, Dagster, Airflow, Hamilton and
    Kedro. [Examples](examples/index.md) walk through four complete projects.

-   **Running it for real**

    ---

    Guides cover [running](guide/running.md), [incremental models](guide/incremental.md),
    [data quality](guide/quality.md) and the [Databricks](plugins/databricks.md) and [Airflow](plugins/airflow.md) plugins.

-   **Something broke**

    ---

    Look the code up in [Error codes](reference/errors.md), or read [Troubleshooting](faq.md).

</div>
