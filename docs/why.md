# Why pipeloom

## The problem

A data pipeline starts as a few transformations. Over time it picks up an engine and an orchestrator, and both leak
into the code:

- The transformations are written for one engine. A team that tests on a laptop with one tool and runs on a cluster
  with another keeps two versions of the same logic, or tests something different from what it ships.
- The shape of the pipeline lives in the orchestrator. Moving from one scheduler to another, or running one model by
  hand, means rewriting tasks.
- Mistakes surface late. A wrong reference, a missing column or a type the engine cannot handle shows up halfway through
  a run, after some tables are already written.
- Bad data reaches tables because checks are an extra job that runs afterwards, if at all.
- When something fails, the answer to "what ran, in what order, with how many rows" is in logs that only one person
  knows how to read.

## The approach

pipeloom separates what the pipeline is from where it runs.

1. Models are Python functions. A function marked with `@model` takes its inputs as parameters and returns a frame
   or runs SQL through `ctx.sql`. Editors, linters, type checkers and unit tests treat it as ordinary Python.
   Configuration is YAML with a published JSON Schema, so editors complete and check it.
2. The project is validated first. Validation runs in layers: YAML, schema, references, the dependency graph, plan
   semantics, engine capabilities and the Python callables. Diagnostics carry a code, a file and a line.
3. The result is an immutable plan. pipeloom compiles the project into a manifest of execution units with a
   `plan_hash` that changes when the pipeline changes. The plan does not depend on the engine or the runner.
4. Engines and runners are plugins. The same plan runs on DuckDB, polars, pandas or Spark. It runs locally, as a
   Databricks job, as an Airflow DAG or as Dagster assets. A conformance kit holds every engine to the same behavior.
5. Every run is one event stream. The console, JSON logs, webhooks, OpenLineage and the artifacts all read the same
   typed events. `run_results.json` has one row per model, and its schema is published.

<figure markdown="span">
  ![Python models and YAML are validated, compiled into a plan, run on an engine and a runner, and write tables, run artifacts and events.](diagrams/how-it-works.light.svg#only-light)
  ![Python models and YAML are validated, compiled into a plan, run on an engine and a runner, and write tables, run artifacts and events.](diagrams/how-it-works.dark.svg#only-dark)
  <figcaption>The same plan goes to any engine and runner.</figcaption>
</figure>

## What this gives you

- A laptop test on DuckDB exercises the same models that run on Spark in production. `ctx.sql` is written in the engine's dialect or in one the model declares, and pipeloom translates it when they
  differ (sqlglot extra). [Portable models](guide/portable-models.md) avoid dialect differences altogether.
- Errors appear before anything is written. `pipeloom validate` is cheap enough to run on every commit.
- Quality checks sit in the write path: [expectations](guide/quality.md) judge a batch before it is written and can
  quarantine rows, and data tests judge the table afterwards.
- Reviews can see what a change does. `pipeloom plan --diff` sorts each changed model into a category and can fail CI
  on breaking ones.
- Tools that need to know about your runs read files with published schemas instead of internals. The same files serve
  [lineage](guide/openlineage.md), the [docs site](guide/docs-site.md) and AI agents through the
  [MCP server](plugins/mcp.md).

## When not to use pipeloom

pipeloom is a young project with a small ecosystem. Choose something else when:

- Your team writes SQL only, on one warehouse. dbt or SQLMesh fit that workflow more directly, and dbt has far more
  adapters, packages and community answers.
- You need a scheduler, sensors or a UI that starts runs. pipeloom has none and does not plan to. Run it inside
  Airflow, Dagster or Databricks Jobs.
- You stream data. pipeloom is batch only.
- Your problem is loading data from APIs or databases. A loader such as dlt does that; pipeloom transforms what
  is already loaded.
- You need zero-copy development environments. SQLMesh's virtual environments do this. pipeloom offers per-user
  naming and `--defer`, which is less.
- One engine is a fixed decision and will not change. The engine-agnostic design then buys less, and the
  tool native to that engine may be simpler.

The [comparison](compare.md) goes through each neighbor in more detail, and [Concepts](concepts.md) explains the moving
parts if you want to see how they fit.
