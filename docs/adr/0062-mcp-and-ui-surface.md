# ADR-0062: The MCP server and the UI surface

Architecture: [Agent and UI surface](../architecture.md)

Part of the 1.8 milestone (one read layer for people and agents). This file has one section per
surface: the MCP server first, then the UI server.

## MCP server (`pipeloom-mcp`)

### Context

Agents ask the same questions people ask of a finished run: which models exist, what changed
between two runs, what feeds this model, what does a diagnostic code mean. The answers already live
in run artifacts. The risk is that artifact text (model names, SQL, messages) is written by people
and models, so it can carry instructions aimed at the agent that reads it.

### Options

- **Put MCP in the core as an extra.** Adds an SDK and an async stack to a core that has neither.
  Rejected: a separate distribution keeps the core small and the import-linter rule simple.
- **Tools that run SQL or read rows.** Useful, and the main way to leak data or run unreviewed
  queries. Rejected for 1.8; an opt-in needs its own ADR.
- **Call `Project` (bind, compile) per request.** Imports project code and plugins. Rejected: the
  server reads artifacts only.
- **Read through the new read layer in `pipeloom.artifacts`.** The right end state; it was being
  built in parallel. Every read sits in one module, `pipeloom_mcp.adapter`, so switching is a change
  to that file.

### Decision

- Distribution `pipeloom-mcp` (workspace member `plugins/pipeloom-mcp`, release environment
  `pypi-mcp`), same version as the core, script `pipeloom-mcp`, stdio transport, SDK `mcp>=2.3,<3`.
- Six tools: `list_runs`, `list_models`, `get_node`, `explain_diagnostic` (the diagnostic catalog),
  `plan_diff` (`pipeloom.artifacts.plan_diff`), `lineage` (parent and child maps of the manifest,
  depth capped at 50). All carry `readOnlyHint=true` and `destructiveHint=false`. No tool takes a
  path: the artifacts root is fixed at start and a run id must match `[A-Za-z0-9][A-Za-z0-9._-]*`
  without `..`.
- Every answer is JSON inside `<pipeloom-data untrusted="true">...</pipeloom-data>`, with `<`
  escaped inside the JSON so data cannot close the envelope, and is cut at 200,000 characters. A
  failed read is an `error` object in the same envelope, with a message the server wrote.
- The server reads `manifest.json` through `read_manifest` (hash checked) and `run_results.json`.
  It never imports user code and returns no table data. The result rows of a unit are metadata
  written by the runner (status, timings, counts).
- Import-linter: the core may not import `pipeloom_mcp` or `mcp`; `pipeloom_mcp` may not import the
  runtime, discovery, engines, builtins, plugin loader or any plugin (direct or indirect imports of
  the shared model and diff modules are allowed).
- The threat is described in SECURITY.md. Test: an MCP client lists the tools, asserts each is
  read-only, calls each, and checks the artifacts folder is byte-identical.
- Plan API and artifact schemas: unchanged.

### Consequences

- An agent gets answers with no credentials and no engine. It cannot see data, only structure and run
  outcomes.
- The envelope reduces injection risk; it cannot remove it. SECURITY.md says so.
- `explain_diagnostic` reflects the installed version of pipeloom, not the project's.
