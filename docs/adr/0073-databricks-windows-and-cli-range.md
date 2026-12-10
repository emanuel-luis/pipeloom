# ADR-0073: Databricks window parameters and the CLI range

Architecture: [Section 12, The Databricks renderer](../internals.md#12-the-databricks-plugin)

Builds on [ADR-0035](0035-databricks-rendering-and-job-lifecycle.md) (rendering, bundles), [ADR-0049](0049-artifact-schemas-and-orchestrator-protocol.md) (orchestrator protocol), [ADR-0054](0054-interval-incrementals.md) (windows, backfill) and [ADR-0071](0071-partition-spec-and-completeness-gate.md) (partition keys). It is the Databricks item of the 1.5 milestone. It amends ADR-0035.

## Context

A Databricks job runs the whole pipeline for "now": an interval model catches up from its ledger. A person who wants to fill a given week (a backfill, a late source) had to run `pipeloom backfill` somewhere else. The job should take the window as a parameter, the bundle should be checked against the Databricks CLI that deploys it, and the CLI itself changed under us: version 1.20.0 removed the Terraform engine, and the direct engine is the only one left.

What the Databricks CLI documentation says (public docs, checked 2026-12-05):

- The direct deployment engine exists from CLI 0.279.0 (`DATABRICKS_BUNDLE_ENGINE=direct`), is the default for new bundles from 1.3.0, and is the only engine from 1.20.0.
- Python resources (`python.resources: ['resources:load_resources']` in `databricks.yml`) need CLI 0.275.0 and the `databricks-bundles` package in the environment that loads them.
- The newest release at the time of writing is 1.30.0.

Verified here: `databricks bundle validate` with the direct engine on CLI 1.18.0 (installed on the development machine, run against a stand-in workspace on 127.0.0.1). The CI legs run it on 0.279.0 and on the latest release; those two were not run by the author before the merge.

## Options

- **A partition key job parameter.** Reuses `pipeloom run --partition-key` (ADR-0072). It names one window, so a week of days is seven runs. Deferred: the roadmap names `window_start` and `window_end`, and the range covers the single window as well. The Airflow DATABRICKS mode does not take partitioned assets (PLA002), so nothing needs the key yet.
- **A new top-level flag on the task, or a new core flag for ranges.** The core already takes the range of `pipeloom backfill` as the hidden `run --backfill` JSON, which works with `--manifest` and `--select unit:...`, the shape every task uses. Reused as it is.
- **Window parameters on every job.** A job with no interval model has nothing to do with them, and adding them would change the settings hash and force a redeploy of every job. Chosen: only pipelines that hold an interval unit.
- **The `load_resources` hook.** See Decision.
- **A hard CLI floor in the bundle** (`bundle.databricks_cli_version`). An included file overrides the root's value, so a generated file cannot set it safely (ADR-0035). Rejected; a warning is enough.

## Decision

**Job parameters.** A job whose pipeline has at least one interval unit gets two more parameters after `full_refresh`: `window_start` and `window_end`, both empty by default. Every unit task (not finalize) passes `--window-start={{job.parameters.window_start}}` and `--window-end={{job.parameters.window_end}}` to the task wrapper. Other jobs render as before, so their settings hash and deployed jobs hold. A job of an interval pipeline gets a new settings hash once: `pipeloom databricks run` reports PLD008 until the job is deployed again, or `--ensure` is passed.

**The task wrapper.** Both values empty is a normal run. One empty, a value that is not an ISO date or date-time, or a start that is not before the end is exit 2 before anything runs; so is a window with `--full-refresh=true`. Naive values are UTC, as for `pipeloom backfill`. With a valid window the wrapper reads the shipped manifest and, when a unit of the task is an interval model, runs the core as `run --backfill=<json>` with the default `rerun: missing` and `on_failure: stop`: the ledger records each window and a window it holds is not run again, so a rerun of a repaired task is safe. A task whose units are all non-interval runs as a normal run, because the core refuses a backfill of a selection with no interval model (PLX132). A `{{...}}` that Databricks did not substitute in either parameter is PLD013, like the other parameters.

**`pipeloom databricks run`.** `--window-start` and `--window-end` (ISO, both or neither) become the two job parameters of `run-now`, normalized to UTC; with `--ephemeral` they are written literally into the one-time run. A window on a pipeline with no interval model, a half window, a bad value, or with `--full-refresh` is exit 2.

**Direct engine check.** A renderer test reads the generated job file and checks what the direct engine needs from a job file: the only substitutions are `${workspace.file_path}` and the task and job references of the runtime, the job names no other bundle resource, and every `depends_on` and `environment_key` resolves inside the job. A second test renders a bundle and runs `databricks bundle validate` with `DATABRICKS_BUNDLE_ENGINE=direct` against a stand-in workspace on 127.0.0.1 (a thread in the test that answers the current-user and folder calls), and fails on any "unknown field" warning. It needs no workspace, profile or token, and is skipped when no CLI is installed unless `PIPELOOM_TEST_DATABRICKS_CLI` is set. The stand-in answers only what `validate` asked for on the CLI versions above; a later CLI may ask for more.

**CLI range.** `pipeloom databricks bundle` reads `databricks --version` when a CLI is on the path and warns with the new code PLD016 when the version is below 0.279.0 or at 2.0.0 or later. The lower bound is the first CLI with the direct engine; the upper one is the next major version, so new minor releases never warn. Nothing is injected in the bundle and the command still writes its files and exits 0. A missing CLI, a CLI that does not answer in 10 seconds, or output with no version is silent: `deploy`, `run` and `repair` use the SDK and need no CLI. A bundle that sets `bundle.engine: terraform` is the user's file and still fails on CLI 1.20.0 and later, as documented.

**CI.** One new job, `databricks-bundle`, with the legs `min` (CLI 0.279.0) and `latest`. The check names are `databricks-bundle (min)` and `databricks-bundle (latest)`. Both run `test_bundle_cli.py` with the setup action of the CLI pinned by commit. A test keeps the `min` version equal to the floor of PLD016. Not a required check until two runs on main are green.

**`load_resources`: deferred.** The CLI supports it (0.275.0 and later), but the hook runs in the user's Python environment at deploy time and needs `databricks-bundles` installed there. A pipeloom-owned function would have to import pipeloom (and a plugin) in that environment to render jobs, which makes deploy depend on the project's engine packages, and the result would not be a reviewable file. The generated YAML covers the same need. Revisit when someone needs to add or modify resources from Python next to the generated jobs; the starting point would be a small `load_resources` that returns the jobs of the generated files.

## Consequences

- A week can be filled from the job page or `pipeloom databricks run --window-start 2026-11-01 --window-end 2026-11-08`, on serverless or job clusters, with the ledger as the guard. The 7-day workspace demo is a manual step and was not run.
- Interval pipelines redeploy once.
- Repair passes the job parameters again, so a repaired task reruns the same window.
- A window applies to every interval model of the run. Models of different grains clip it to their own windows.

Provenance: designed from this project's backfill and the public Databricks CLI and bundle documentation; no code was copied.

## Status

Accepted

## Date

2026-12-05
