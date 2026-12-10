# Compared with other tools

pipeloom overlaps with several well-known tools. This page says where it differs and when another tool is the better
choice. The descriptions of other tools come from their own documentation, linked in each section, and describe those
tools at the time of writing; check the links for their current state. The [market landscape](landscape.md) has the
wider research.

## In one table

| Tool | Models are written in | Where they run | Scheduling | A good fit when |
|---|---|---|---|---|
| pipeloom | Python functions, SQL through `ctx.sql` | DuckDB, polars, pandas, Spark, locally or rendered to Databricks, Airflow and Dagster | None: it renders to orchestrators | The same Python pipeline must run on a laptop and on a cluster, with typed artifacts other tools can read |
| dbt | SQL `select` statements, Python on some platforms | In the data platform, through adapters | Through the dbt platform; dbt Core runs from the command line | A SQL-first team works on one warehouse and wants the largest ecosystem |
| SQLMesh | SQL and Python | Execution engines, with SQL transpiled between dialects | A built-in scheduler | Virtual environments and change categorization matter most |
| dlt | Python sources and resources | Wherever Python runs, loading to a destination | None built in; runs inside Airflow and similar | The job is loading data into a warehouse, lake or database |
| Dagster | Python assets | Its own runtime and integrations | Schedules and sensors, with a UI | One product should orchestrate, observe and catalog data assets |
| Airflow | Python DAG files with tasks and operators | On workers, through operators | Yes, with a web UI | A general scheduler for many kinds of workflow |
| Hamilton | Python functions as dataflow nodes | In process, or on Spark, Ray, DuckDB and others | None | Python dataflows and feature engineering, often inside other applications |
| Kedro | Python nodes in pipelines, with a data catalog | One machine or deployed to many platforms | None | Data science projects that want a template and a catalog |

## What pipeloom does differently

- **One model, any engine.** SQL runs through `ctx.sql` and is translated to the target's dialect, and
  [portable models](guide/portable-models.md) use one frame API, so the same code runs on DuckDB in a test and on
  Spark in production. The [conformance kit](plugins/writing-an-engine.md) holds every engine to the same behavior.
- **No templating layer.** Models are plain Python, configuration is YAML with a JSON Schema, and there is no Jinja.
- **Artifacts are the contract.** The manifest, `run_results.json`, the events and the attempt files have published
  JSON Schemas under a stability policy. Orchestrators, lineage tools and the docs site read files, not internals.
- **Export, not a server.** pipeloom renders a plan for Databricks, Airflow or Dagster and leaves scheduling and any UI
  that starts runs to them.
- **Data quality in the write path.** Expectations judge each batch before the write and can quarantine rows,
  contracts check columns, and data tests judge the table after the write.

## dbt

dbt turns SQL `select` statements into models in your warehouse and handles materialization and execution order. Its
introduction also mentions Python DataFrame models, and Python models are supported on a few platforms, where the code
runs on the platform and not locally ([dbt introduction](https://docs.getdbt.com/docs/introduction),
[Python models](https://docs.getdbt.com/docs/build/python-models)).

Choose dbt for a SQL-first team on one warehouse, where its ecosystem and hiring pool matter. Choose pipeloom when
models are Python, or when the same logic must run on a local engine and on a cluster. They can coexist: pipeloom does
not replace a dbt project that is working.

## SQLMesh

SQLMesh runs SQL or Python transformations. Its documentation highlights virtual environments with a plan and apply
workflow, SQL transpiled across dialects, and a built-in scheduler; `sqlmesh run` evaluates missing intervals and
exits, so something such as cron triggers it ([SQLMesh docs](https://sqlmesh.readthedocs.io/en/stable/),
[scheduling](https://sqlmesh.readthedocs.io/en/stable/guides/scheduling/)).

SQLMesh is the closer relative in ideas: plans, change categories and dialect translation. Choose it when virtual
environments and promotion are the priority. Choose pipeloom when models are Python functions first and orchestration
stays in Airflow, Dagster or Databricks.

## dlt

dlt is a Python library that loads data from sources such as REST APIs, SQL databases and files into destinations,
with schema inference, incremental loading and contracts ([dlt introduction](https://dlthub.com/docs/intro)).

This is a different step. dlt gets data in, and pipeloom transforms it. A common pairing is dlt loading into DuckDB or a
warehouse and pipeloom reading those tables as sources.

## Dagster

Dagster is a data orchestrator built around assets that depend on one another, with lineage, observability, schedules
and sensors ([Dagster docs](https://dagster.io/docs)).

It orchestrates; pipeloom defines and runs transformations. The [Dagster plugin](plugins/dagster.md) loads a project as
one asset per model, with data tests as asset checks and interval models as time partitions.

## Airflow

Airflow is a platform for developing, scheduling and monitoring workflows as Python code, with DAGs, operators and a
web UI that can trigger runs, backfill and rerun failed tasks ([Airflow docs](https://airflow.apache.org/docs/apache-airflow/stable/index.html)).

Airflow is the scheduler and pipeloom is what it runs. The [Airflow plugin](plugins/airflow.md) renders a project as a
DAG with one task or one watcher per model, so Airflow keeps the schedule and pipeloom keeps the model logic.

## Hamilton

Apache Hamilton builds a dataflow from ordinary Python functions: parameters name the inputs, and the graph is derived
from them. It is a library that runs wherever Python runs and can use engines such as Spark, Ray and DuckDB. The project
is in Apache incubation ([Hamilton docs](https://hamilton.apache.org/)).

The authoring idea is close to `@model`. Hamilton is lighter and fits inside an application; pipeloom adds a project
file, validation layers, an immutable plan, write strategies, state, and runners for Databricks, Airflow and Dagster.

## Kedro

Kedro structures pipelines as nodes, wrapped Python functions, with a data catalog that maps names to storage and a
project template. Its docs describe deployment guides for single machines and for platforms such as Airflow, Databricks
and Dagster ([concepts](https://docs.kedro.org/en/stable/get_started/kedro_concepts.html),
[deployment](https://docs.kedro.org/en/stable/deploy/index.html)).

Kedro is aimed at data science project structure. pipeloom is aimed at table-producing transformations with write
strategies and quality checks built in. Teams that want a catalog of arbitrary datasets and ML tooling will find Kedro
closer.

## When to choose something else

- Your team writes SQL only and works on one warehouse: dbt or SQLMesh fit that workflow more directly.
- You need zero-copy development environments and promotion: SQLMesh's virtual environments do that, and pipeloom
  deliberately does not (it offers per-user naming and `--defer`).
- You want scheduling, sensors and a UI that starts runs: use an orchestrator such as Airflow or Dagster, and run
  pipeloom inside it.
- You need to ingest from APIs and databases: use a loader such as dlt first.
- You stream data continuously: pipeloom is batch only.

## Using pipeloom with them

- **Airflow** runs a project as a DAG with one task or one watcher per model ([Airflow plugin](plugins/airflow.md)).
- **Databricks** runs it as one job per pipeline ([Databricks plugin](plugins/databricks.md)).
- **Dagster** loads it as one asset per model ([Dagster plugin](plugins/dagster.md)).
- **OpenLineage** consumers such as Marquez receive its lineage ([OpenLineage guide](guide/openlineage.md)).
- Any other orchestrator can follow the [orchestrator protocol](guide/orchestrators.md).
