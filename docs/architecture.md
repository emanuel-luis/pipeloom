# Architecture

pipeloom turns a project of Python models and YAML files into an immutable plan, then runs that plan on the engine and the runner you choose. This page shows how the parts fit. The rules behind them are in [Internals](internals.md), and the reason for each choice is in the [ADRs](adr/README.md).

<figure markdown="span">
  ![pipeloom in context: an author writes YAML and @model functions, the core runs them on the polars, pandas, DuckDB or Spark engine, writes tables, state and run artifacts, sends events to sinks and OpenLineage, and renders Databricks jobs, Airflow DAGs and Dagster assets.](diagrams/context.light.svg#only-light)
  ![pipeloom in context: an author writes YAML and @model functions, the core runs them on the polars, pandas, DuckDB or Spark engine, writes tables, state and run artifacts, sends events to sinks and OpenLineage, and renders Databricks jobs, Airflow DAGs and Dagster assets.](diagrams/context.dark.svg#only-dark)
  <figcaption>pipeloom in context. Source: <a href="https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/context.d2">context.d2</a>.</figcaption>
</figure>

## The parts

- **Core.** Reads the project, validates it, compiles the plan and schedules units. It imports no engine, no orchestrator and no sink; it knows them only through protocols.
- **Engines.** polars, pandas, DuckDB and Spark read and write tables and run the model code. One plugin per tool, all tested by the same [conformance kit](plugins/writing-an-engine.md).
- **Catalogs.** Decide where tables live: a DuckDB file, folders of Parquet or Delta, Unity Catalog, a Spark catalog.
- **State store.** Keeps watermarks, interval ledgers, run history and the run lock. SQLite, JSON files or a table.
- **Runners.** Run the plan: the built-in scheduler on one machine, a Databricks job, an Airflow DAG or a Dagster asset set. An orchestrator runs one unit per task with the same command and run id.
- **Events.** One typed event stream. The console, JSON logs, a webhook and OpenLineage subscribe to it, so logs, metrics and lineage agree.
- **Artifacts.** Every run writes the manifest, per-attempt files and `run_results.json` under `target/runs/<run_id>/`, with published [JSON Schemas](reference/artifacts.md).

## Lifecycle

Each stage is a pure function of the one before it, and every stage emits events.

<figure markdown="span">
  ![The lifecycle in five steps: load and resolve, validate, compile, execute, finalize. Compile writes manifest.json and finalize writes run_results.json.](diagrams/lifecycle.light.svg#only-light)
  ![The lifecycle in five steps: load and resolve, validate, compile, execute, finalize. Compile writes manifest.json and finalize writes run_results.json.](diagrams/lifecycle.dark.svg#only-dark)
  <figcaption>Lifecycle stages and the artifacts they write. Source: <a href="https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/lifecycle.d2">lifecycle.d2</a>.</figcaption>
</figure>

1. Load and resolve. Find the YAML files and the `@model` functions (decorators with literal arguments are read with `ast`; only modules with computed arguments are imported), check them against typed models, bind inputs, apply defaults and precedence, build physical names and apply selectors.
2. Validate. Check semantics, plugin capabilities and static code.
3. Compile. Fuse ephemeral models into units and freeze the plan. The manifest carries a plan hash that ties each run to the plan it ran.
4. Execute. The scheduler starts each unit as soon as its inputs are done, with retries, timeouts and cancellation.
5. Finalize. Merge the results, write `run_results.json`, commit run state and close the sinks.

Every problem found before a run is a diagnostic with a code, a file and a line; the codes are in the [error reference](reference/errors.md). The stage-by-stage table of codes and written files is in [Internals](internals.md#3-layers-and-lifecycle).

## Units and states

A unit is one schedulable node of the plan: one persisted model plus the ephemeral models inlined into it. Units never share memory, so the same plan runs in one process, in many, or as orchestrator tasks. A unit moves through pending, queued, running and one end state; a run moves through created, compiled, running and one end state. The diagram shows the same states.

<figure markdown="span">
  ![Unit states from pending through queued and running to succeeded, failed, timed out, cancelled or skipped, with retrying between attempts, and run states from created through compiled and running to succeeded, failed or cancelled.](diagrams/states.light.svg#only-light)
  ![Unit states from pending to succeeded, failed, timed out, cancelled or skipped, with retrying between attempts, and run states from created to succeeded, failed or cancelled.](diagrams/states.dark.svg#only-dark)
  <figcaption>Unit and run states. Source: <a href="https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/states.d2">states.d2</a>.</figcaption>
</figure>

The transition table and the retry, timeout and cancellation rules are in [Internals](internals.md#8-execution-and-scheduler); the user view is in [Retries and cancellation](guide/retries-and-cancellation.md).

## Events and artifacts

<figure markdown="span">
  ![Run stages, the scheduler and models emit to the EventBus; a redaction filter masks secrets before the console, jsonl, file, artifacts and openlineage sinks; the artifacts sink writes the run artifacts and the openlineage sink sends to a backend.](diagrams/events.light.svg#only-light)
  ![Run stages, the scheduler and models emit to the EventBus; a redaction filter masks secrets before the console, jsonl, file, artifacts and openlineage sinks; the artifacts sink writes the run artifacts and the openlineage sink sends to a backend.](diagrams/events.dark.svg#only-dark)
  <figcaption>Event fan-out. Source: <a href="https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/events.d2">events.d2</a>.</figcaption>
</figure>

A sink that keeps failing is disabled after a failure budget, and secrets are masked before any sink sees an event. The envelope and the event types are in [Internals](internals.md#11-events-logs-and-run-metadata).

## Extension points

Engines, catalogs, state stores, sinks, secret providers, executors, renderers, naming strategies and CLI commands are plugins found through Python entry points. The core reads their metadata and imports a plugin only when a config names its `kind`. A plugin declares the plugin API version it was built for, and the core rejects an incompatible one with PLU001. See [Writing an engine](plugins/writing-an-engine.md); the groups and version rules are in [Internals](internals.md#6-plugin-system-and-plugin-api-version).

## Principles

- Dependencies are declared (parameters, `inputs=`, literal reads), never traced at run time.
- One event stream feeds logs, metrics, artifacts and lineage.
- No global registries and no session-global mutation: a `Project` object owns plugins and config.
- Docs, the CLI reference, the JSON Schemas and the error catalog are generated from code.
- Execution units share no in-memory state; ephemeral models are inlined, intermediates are persisted.
- Each write option is applied by every strategy or rejected at validation.

The full list is in [Internals](internals.md#1-principles).

## Non-goals

These are outside pipeloom's scope:

- Streaming. Reading Auto Loader or Lakeflow Connect landing tables through `incremental` is supported, and checkpoint-based state is not.
- A scheduler service, or any UI or agent tool that starts, schedules or changes runs. MCP write tools fall under this.
- A portable SQL dialect.
- Jinja templating, and user code at compile time beyond [ADR-0050](adr/0050-python-first-authoring.md).
- Airflow 2 support.
- Zero-copy environments. Clone-only dev copies are allowed, promotion is not.
- A semantic layer, cross-engine data diff, and ML anomaly models beyond fixed statistics.

Engines beyond polars, pandas, Spark and DuckDB are community plugins tested by the conformance kit.

## Decisions and plans

- [ADR index](adr/README.md): each decision as context, options, decision and consequences.
- [Roadmap](roadmap.md): what shipped by version and what is planned.
- [Stability and deprecations](reference/stability.md): what stays stable within a major version.
