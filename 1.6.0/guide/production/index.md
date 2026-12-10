# Production checklist

A project that runs on your laptop is not yet ready for a schedule. This page lists what to settle before you deploy, with a link to the page that explains each item. It is a checklist, not a tutorial: do each item once per project.

## Pick the target layout

- Keep one target per environment in `pipeloom.yml`, for example `dev` and `prod`, and select it with `--target`. A dev target never reads or writes the ledger or watermarks of prod.
- Set `default_target` to the safest one so a bare `pipeloom run` cannot touch production.
- Put anything that differs between environments in `vars` or the environment, and pass it with `--vars` or `${env:NAME}`. A change to an environment value that a model interpolates counts as a change for state selection.

## Use a state store that fits the runner

The state store holds watermarks, the interval ledger, run history and the run lock.

| Runner                                                              | Store                            |
| ------------------------------------------------------------------- | -------------------------------- |
| One process on one machine                                          | `json` or `sqlite`               |
| Many processes or machines (Airflow, Databricks, one unit per task) | The Spark plugin's `table` store |

The only shared store is the `table` store that comes with the Spark plugin, which keeps state in a Delta table. The `json` and `sqlite` stores are for one machine.

A store that the runner cannot share is rejected at validation (PLC503), before the first run. See [Choosing an engine](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/choosing-an-engine/#state-store).

## Make writes safe to repeat

- Give every run a stable id from the orchestrator (`--run-id`). A write carries the token `<run_id>:<unit_id>`, so rerunning a finished run changes nothing. See [Run ids and reruns](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/running/#run-ids-and-reruns).
- Pass the orchestrator's own run start with `--run-started-at` so every task of one run sees the same time.
- Choose a write strategy that fits a rerun: `merge` or `replace_partitions` for data that can arrive twice, `append` only with an incremental watermark. See [write strategies](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/write-strategies/index.md).
- Decide what happens when a column changes. The default, `on_schema_change: fail`, stops the run with PLM202. Choose a policy per model on purpose; see the [cookbook](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/cookbook/#add-a-column-to-an-existing-table).

## Locks

A run takes a lock named after the project and target, so two runs of one target do not overlap. The lock is a lease that a heartbeat renews, so a run that dies frees it within a minute, and a second run fails with PLX105 and names the holder. Do not use `--no-lock` in production. See [Locks](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/running/#locks).

## Retries and timeouts

Set `retries`, `retry_delay`, `retry_on` and `timeout` for models that read from systems that fail now and then, ideally as `+key` settings in the `models:` tree so a folder shares them. Under an orchestrator, the orchestrator owns retries: pipeloom hands it the numbers and does not retry a unit that runs as a single task. See [Retries, timeouts and cancellation](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/retries-and-cancellation/#who-retries).

## Quality gates

- Declare expectations on every model that reads data you do not control, with `drop` and a `quality.max_drop_ratio` so a bad feed fails the run instead of silently shrinking a table.
- Add model contracts to the tables other teams read, so a column change shows up at validate time.
- Add data tests for keys and foreign keys, and run `pipeloom build` so a failing check stops the run. See [Data quality](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/quality/index.md) and [Testing models](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/testing/index.md).

## Secrets

Never write a credential in YAML. Fields with secret-like names accept only `${secret:provider/path}` or `${env:NAME}`, and a literal is PLS104. A reference resolves when the command runs, inside the process that needs it, and every resolved value is masked in events, artifacts and state. Providers are `env` and `file` in the core, `databricks` for secret scopes and `airflow` for connections and variables. See [the cookbook](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/cookbook/#keep-a-secret-out-of-yaml).

## Alerts, history and lineage

- Add the [webhook sink](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/alerts/index.md) so a failed run posts to your chat once.
- Keep run artifacts. `target/runs/<run_id>/` holds the manifest, results, attempt files and events; on an orchestrator, set an artifacts root on shared storage and read it with `pipeloom runs ls` and `pipeloom runs show`. See [Run history](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/run-history/index.md).
- Send lineage to an OpenLineage backend with the [openlineage sink](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/openlineage/index.md), or traces with the [OpenTelemetry sink](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/otel/index.md).

## Check changes in CI

A pull request should prove three things before merge: the project validates, the tests pass, and you know what the change does to production.

```
$ pipeloom validate --target prod
$ pipeloom build --target dev
$ pipeloom plan --diff --state state
```

`state` holds the manifest compiled from main, kept with `pipeloom compile --stable`. `plan --diff` exits 1 on a breaking change by default, so a review is forced, and `--fail-on any` is stricter. In the dev loop, `--select "state:modified+" --defer` builds only what changed and reads the rest from the reference. See [Selection by state and defer](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/running/#selection-by-state-and-defer) and the [GitHub Actions recipe](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/recipe-github-actions/index.md).

## Choose how it is scheduled

| You have                                           | Use                                                                                                                                                                                        |
| -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Databricks and want Databricks to own the schedule | [Databricks plugin](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/databricks/index.md): one job per pipeline, deployed with `pipeloom databricks deploy`                    |
| Airflow 3                                          | [Airflow plugin](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/airflow/index.md): a DAG or task group, one task per unit, or the watcher mode for wide DAGs of short models |
| Dagster                                            | [Dagster plugin](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/dagster/index.md): assets                                                                                    |
| Something else (cron, Kestra, Argo, a CI job)      | The [orchestrator protocol](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/orchestrators/index.md): run each unit's `argv`, then `pipeloom finalize`                           |

Whatever runs it, the unit graph, exit codes and artifacts are the same, so you can move between them without changing a model.

## Before the first production run

- [ ] `pipeloom validate --target prod` exits 0.
- [ ] `pipeloom build --target dev` passes with the unit and data tests.
- [ ] The prod state store is shared by every process that will run.
- [ ] No secret is a literal in YAML or in a variable file.
- [ ] A failed run alerts someone, and the run folder survives the machine that made it.
- [ ] A rerun with the same run id changes nothing. Check it once on a copy.
- [ ] You know how to backfill a range and how to rebuild one model; see the [cookbook](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/cookbook/index.md).
