# Architecture

pipeloom turns a project of Python models and YAML files into an immutable plan, then runs that plan on the engine and the runner you choose. This page shows how the parts fit. The rules behind them are in [Internals](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/internals/index.md), and the reason for each choice is in the [ADRs](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/adr/index.md).

pipeloom in context. Source: [context.d2](https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/context.d2).

## The parts

- **Core.** Reads the project, validates it, compiles the plan and schedules units. It imports no engine, no orchestrator and no sink; it knows them only through protocols.
- **Engines.** polars, pandas, DuckDB and Spark read and write tables and run the model code. One plugin per tool, all tested by the same [conformance kit](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/writing-an-engine/index.md).
- **Catalogs.** Decide where tables live: a DuckDB file, folders of Parquet or Delta, Unity Catalog, a Spark catalog.
- **State store.** Keeps watermarks, interval ledgers, run history and the run lock. SQLite, JSON files or a table.
- **Runners.** Run the plan: the built-in scheduler on one machine, a Databricks job, an Airflow DAG or a Dagster asset set. An orchestrator runs one unit per task with the same command and run id.
- **Events.** One typed event stream. The console, JSON logs, a webhook and OpenLineage subscribe to it, so logs, metrics and lineage agree.
- **Artifacts.** Every run writes the manifest, per-attempt files and `run_results.json` under `target/runs/<run_id>/`, with published [JSON Schemas](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/artifacts/index.md).

## Lifecycle

Each stage is a pure function of the one before it, and every stage emits events.

Lifecycle stages and the artifacts they write. Source: [lifecycle.d2](https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/lifecycle.d2).

1. Load and resolve. Find the YAML files and the `@model` functions (decorators with literal arguments are read with `ast`; only modules with computed arguments are imported), check them against typed models, bind inputs, apply defaults and precedence, build physical names and apply selectors.
1. Validate. Check semantics, plugin capabilities and static code.
1. Compile. Fuse ephemeral models into units and freeze the plan. The manifest carries a plan hash that ties each run to the plan it ran.
1. Execute. The scheduler starts each unit as soon as its inputs are done, with retries, timeouts and cancellation.
1. Finalize. Merge the results, write `run_results.json`, commit run state and close the sinks.

Every problem found before a run is a diagnostic with a code, a file and a line; the codes are in the [error reference](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/errors/index.md). The stage-by-stage table of codes and written files is in [Internals](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/internals/#3-layers-and-lifecycle).

## Units and states

A unit is one schedulable node of the plan: one persisted model plus the ephemeral models inlined into it. Units never share memory, so the same plan runs in one process, in many, or as orchestrator tasks. A unit moves through pending, queued, running and one end state; a run moves through created, compiled, running and one end state. The diagram shows the same states.

Unit and run states. Source: [states.d2](https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/states.d2).

The transition table and the retry, timeout and cancellation rules are in [Internals](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/internals/#8-execution-and-scheduler); the user view is in [Retries and cancellation](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/retries-and-cancellation/index.md).

## Events and artifacts

Event fan-out. Source: [events.d2](https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/events.d2).

A sink that keeps failing is disabled after a failure budget, and secrets are masked before any sink sees an event. The envelope and the event types are in [Internals](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/internals/#11-events-logs-and-run-metadata).

## Extension points

Engines, catalogs, state stores, sinks, secret providers, executors, renderers, naming strategies and CLI commands are plugins found through Python entry points. The core reads their metadata and imports a plugin only when a config names its `kind`. A plugin declares the plugin API version it was built for, and the core rejects an incompatible one with PLU001. See [Writing an engine](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/writing-an-engine/index.md); the groups and version rules are in [Internals](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/internals/#6-plugin-system-and-plugin-api-version).

## Principles

- Dependencies are declared (parameters, `inputs=`, literal reads), never traced at run time.
- One event stream feeds logs, metrics, artifacts and lineage.
- No global registries and no session-global mutation: a `Project` object owns plugins and config.
- Docs, the CLI reference, the JSON Schemas and the error catalog are generated from code.
- Execution units share no in-memory state; ephemeral models are inlined, intermediates are persisted.
- Each write option is applied by every strategy or rejected at validation.

The full list is in [Internals](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/internals/#1-principles).

## Non-goals

These are outside pipeloom's scope:

- Streaming. Reading Auto Loader or Lakeflow Connect landing tables through `incremental` is supported, and checkpoint-based state is not.
- A scheduler service, or any UI or agent tool that starts, schedules or changes runs. MCP write tools fall under this.
- A portable SQL dialect.
- Jinja templating, and user code at compile time beyond [ADR-0050](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/adr/0050-python-first-authoring/index.md).
- Airflow 2 support.
- Zero-copy environments. Clone-only dev copies are allowed, promotion is not.
- A semantic layer, cross-engine data diff, and ML anomaly models beyond fixed statistics.

Engines beyond polars, pandas, Spark and DuckDB are community plugins tested by the conformance kit.

## Decisions and plans

- [ADR index](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/adr/index.md): each decision as context, options, decision and consequences.
- [Roadmap](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/roadmap/index.md): what shipped by version and what is planned.
- [Stability and deprecations](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/stability/index.md): what stays stable within a major version.
