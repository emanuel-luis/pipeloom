# ADR-0075: One read layer for run artifacts

Architecture: [Section 8, Run artifacts](../internals.md#8-execution-and-scheduler)

Builds on [ADR-0049](0049-artifact-schemas-and-orchestrator-protocol.md) (artifact schemas, unit graph), [ADR-0037](0037-airflow-packaging-and-rendering.md) (`group_by`) and [ADR-0071](0071-partition-spec-and-completeness-gate.md). It is the first two items of the 1.8 milestone.

## Context

Three readers are coming for the same files: the docs site, the MCP server and the UI. Today each command opens run_results.json, the manifest and the run folders on its own (`docs generate` and `runs --artifacts` each parse run_results.json with their own checks). Three more copies would drift, and a reader that takes a run id or an invocation id from a client needs one path-safety rule, not three.

## Options

- **Each reader keeps its own parsing.** No refactor, but every new reader repeats the schema checks and the path rules.
- **A read layer in `pipeloom.artifacts`.** The layer contract puts `artifacts` below `docs` and `runtime`, so docs, the CLI and later packages can import it, and it can import `plan` and `diagnostics`. It cannot import `pipeloom.state` (sibling in the same layer).
- **A new top-level package.** Needs a layer contract change for no gain.

## Decision

`pipeloom.artifacts.read` holds `ArtifactReader(root)` and plain frozen dataclasses, re-exported from `pipeloom.api`:

- `manifest(report, run_id=None)` reads the plan of a run (the root copy when `run_id` is None) through `read_manifest`.
- `results(run_id=None, project=None)` and `read_results(path, project)` return the run_results document after the schema and project checks that `docs generate` made; `ReadError` carries the same messages and the CLI turns it into a usage error.
- `runs(project, target)` returns `RunDocument` (a `RunSummary` and the result rows) for the finished runs; `runs ls --artifacts` now reads through it. `RunSummary` is not `state.RunRecord`, because `artifacts` cannot import `state`.
- `events(run_id, invocation_id, offset, limit)` returns an `EventPage`. The offset is in bytes and `next_offset` stops before a last line without its newline, so a tail reader never sees half an event. `invocations(run_id)` lists the event files.
- `catalog(plan)` lists the models and sources of a plan (unique id, kind, name, file, line, materialization, relation name, tags), sorted by unique id. "Catalog" here is the catalog of the project's nodes, not the engine `Catalog` protocol: the read layer never opens an engine or a table.

Run ids and invocation ids must be one path segment (`[A-Za-z0-9][A-Za-z0-9._-]*`), so a client cannot name `..` or a separator. The layer only reads, never opens a state store and never imports user code.

**group_by in the unit graph.** `pipeloom.unit_graph/1` gains three optional unit fields: `file`, `line` and `group_by` (`folder`, a list, and `tag`). They use the rule the Airflow renderer already applies (ADR-0037): the folder is the model file's directory below the leading folders every selected model shares, `root` for a model directly in it; the tag is the first tag or `untagged`. Orchestrators can group without recomputing it. The fields are optional in the schema, so a 1.0 document still validates, and they do not enter the plan hash. The Airflow renderer is not changed here.

## Consequences

- `docs generate` output is byte-identical before and after (checked on `fixtures/shop`).
- Adding a reader (MCP, UI) means calling the layer, not parsing files.
- Additive within 1.x: new API names and optional artifact fields only.
- Open: pipeloom-mcp (ADR-0062) still reads artifacts through its own adapter with its own run id rule; moving it onto `ArtifactReader` is a follow-up.
- Open: `runs` reads the artifacts root only; the state store stays behind `pipeloom.state`, and the MCP server will pick between the two.
