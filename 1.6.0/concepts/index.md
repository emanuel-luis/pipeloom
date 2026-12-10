# Core concepts

This page names the moving parts and how they connect. The [glossary](#glossary) at the end has the short definitions, the [architecture](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/architecture/index.md) shows how the parts fit, and [internals](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/internals/index.md) has the rules for contributors.

In short: you write models and YAML, pipeloom compiles them into a plan, and a runner executes the plan on an engine while one event stream feeds logs, artifacts and lineage.

## A project

A project is a folder with a `pipeloom.yml`. It holds:

- **Models**: Python functions marked with `@model`, anywhere under the model paths. A model's name is the function name, and its parameters are its inputs: a parameter binds the model of that name, or a source table of that name.
- **Sources**: tables that exist outside the project, declared in groups under `sources:` in `pipeloom.yml`.
- **Properties files**: any other YAML file under the model paths. They describe and configure models by name (descriptions, columns, tests) and never declare a model.
- **Folder config**: the `models:` tree of `pipeloom.yml`, whose `+key` settings apply to every model in a folder.

When the same setting comes from several places, the most specific wins: the decorator, then the properties file, then the folder, then the project.

## Targets, engines and catalogs

A **target** is a named environment: which **engine** runs the models (DuckDB, polars, pandas, Spark), which **catalog** stores the tables (a DuckDB file, folders of Parquet or Delta, Unity Catalog), how names are built, and where run **state** (watermarks, run history) is kept. The same project runs on several targets, for example `dev` on DuckDB and `prod` on Databricks.

A model's **materialization** says what it becomes (`table`, `incremental`, `view`, `ephemeral`, `intermediate`), and its **write strategy** says how rows land (`append`, `overwrite`, `replace_partitions`, `merge`, `scd2`). See [write strategies](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/write-strategies/index.md).

## From project to plan

pipeloom never runs your files directly. It goes through fixed stages:

1. **Discover** the `@model` functions. Decorators with literal arguments are read with `ast`, without importing your code.
1. **Validate** in layers: YAML, schema, references, graph, plan semantics, engine capabilities and Python callables. Each problem is a diagnostic with a code, a file and a line.
1. **Compile** the dependency graph into an immutable **plan**. The plan is split into **units**: one persisted model plus any ephemeral models inlined into it. A unit is what a scheduler or an orchestrator runs.
1. **Write the manifest**, `manifest.json`: the plan as a document, with a **plan hash** that ties every run to the exact plan it ran. Per-model checksums let `state:modified` select only what changed.

## Running

A **run** executes a plan, or a selection of it, under one `run_id`. A ready-queue scheduler starts each unit as soon as its inputs are done; each try of a unit is an **attempt**, retried and timed out as configured. Expectations judge each batch before the write, contracts check the columns, and data tests judge the table after it.

Every run writes the same **artifacts** under `target/runs/<run_id>/`: the manifest, `run_results.json`, the events and one attempt file per unit. They have published [JSON Schemas](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/artifacts/index.md), so other tools can read them without importing pipeloom.

## Events

Everything that happens is a typed **event** on one bus: diagnostics, unit starts and ends, rows written, quality results. **Sinks** subscribe to it: the console, JSON logs, a webhook for alerts, OpenLineage. Logs, metrics and lineage come from the same stream, so they always agree.

## Orchestrators

pipeloom does not schedule. It **renders** a plan for an orchestrator, which then runs one unit per task with the same command and the same `run_id`, and finishes with `pipeloom finalize`. The Databricks, Airflow and Dagster plugins do this for you; for anything else, the [orchestrator protocol](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/orchestrators/index.md) describes the contract.

## Plugins

Engines, catalogs, state stores, sinks and orchestrator renderers are plugins found through Python entry points. The core never imports a plugin until a config names it, and every engine passes the same [conformance kit](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/writing-an-engine/index.md).

The pieces around pipeloom core. Source: [context.d2](https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/context.d2).

## Glossary

- **Project**: a directory with `pipeloom.yml`, Python model modules and properties YAML files.
- **Model**: a named dataset built from declared inputs. It is a Python function marked with `@model`, and its parameters are its inputs.
- **Source**: an external table declared in a named group under `sources:` in `pipeloom.yml`. Its id is `source.<project>.<group>.<table>`.
- **Properties file**: any other YAML file under `model_paths`. It describes and configures models by name and never declares one.
- **Folder config**: the `models:` tree of `pipeloom.yml`, whose `+key` settings apply to the models of a folder and its subfolders.
- **Target**: a named runtime environment: engine, catalog, naming, state store.
- **Materialization**: what a model becomes: `table`, `incremental`, `view`, `ephemeral` or `intermediate`.
- **Write strategy**: how rows land: `append`, `overwrite`, `replace_partitions`, `merge` or `scd2`.
- **Plan**: an immutable compiled graph of resolved models.
- **Execution unit** (unit): one schedulable node of the plan, holding one persisted model plus any ephemeral models inlined into it.
- **Boundary**: `process` (all units in one process) or `task` (each unit in its own process or orchestrator task).
- **Manifest**: the serialized plan, `manifest.json`, with its plan hash.
- **Run**: one execution of a plan, identified by `run_id`.
- **Invocation**: one process taking part in a run.
- **Attempt**: one try of a unit.
- **Watermark**: the high-water value of an incremental key.
- **Expectation**: a data-quality rule on a batch, with action `warn`, `drop` or `fail`.
- **Sink**: an event subscriber.
- **Renderer**: turns a plan into an orchestrator artifact.
- **Executor**: runs units inside one process.
- **Plugin API version**: the version of the protocol contract between the core and plugins.

## Lifecycle in short

`load`, `validate schema`, `resolve graph`, `validate plan`, `compile`, `execute`, `finalize`. The first four find problems before any data moves; compile freezes the plan and writes the manifest; execute runs the units; finalize writes `run_results.json` and commits run state. The [architecture](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/architecture/#lifecycle) walks through each stage.

## Where to go next

- [Quickstart](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/quickstart/index.md) to run a project.
- [Write strategies](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/write-strategies/index.md) and [incremental models](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/incremental/index.md) for how rows land.
- [Retries and cancellation](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/retries-and-cancellation/index.md) and [orchestrators](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/orchestrators/index.md) for running in production.
- [Internals](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/internals/index.md) for the contracts behind each part.
