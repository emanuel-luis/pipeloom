# Airflow

`pipeloom-airflow` turns a compiled plan into an [Apache Airflow](https://airflow.apache.org) 3 DAG
(or a task group inside one): one Airflow task per execution unit, plus a finalize task that closes
the pipeloom run. Four execution modes are supported: `local`, `virtualenv`, `kubernetes` and
`databricks`. The design is in [architecture section 13](../architecture.md#13-the-airflow-plugin)
and ADR-0037 to ADR-0039. For another orchestrator, the same per-unit protocol is described in
[Orchestrator protocol](../guide/orchestrators.md).

```python
from datetime import datetime

from pipeloom_airflow.config import ExecutionConfig, ExecutionMode, ProjectConfig, RenderConfig
from pipeloom_airflow.dag import PipeloomDag

shop = PipeloomDag(
    dag_id="shop_daily",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    project_config=ProjectConfig(
        project_dir="/opt/pipelines/shop",
        manifest_path="/opt/pipelines/shop/target/manifest.json",
    ),
    target="prod",
    render_config=RenderConfig(select=("tag:daily",), group_by="folder", emit_assets=True),
    execution_config=ExecutionConfig(mode=ExecutionMode.LOCAL),
)
```

## Installation

Airflow is not a hard dependency. The extras pull what each mode needs:

| Extra | Adds |
| --- | --- |
| `airflow` | `apache-airflow>=3.2,<4` |
| `kubernetes` | the above and `apache-airflow-providers-cncf-kubernetes>=10.25,<11` |
| `databricks` | the first and `pipeloom-databricks` (not the Databricks Airflow provider) |

Install Airflow the way its project recommends, with a constraint file for your Airflow and Python
versions, so the resolver does not pick versions Airflow was never tested with:

```console
$ AIRFLOW_VERSION=3.4.0
$ PYTHON_VERSION=3.12
$ pip install "pipeloom-airflow[airflow]" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
```

Tested range: Airflow 3.2.2 (the floor), the 3.3 line and 3.4.0, which is the version the lock pins. CI runs the plugin tests on each of the three (legs `floor`, `af33` and `latest`). The floor is Airflow 3.2, the first release with Python 3.14 support. An older or missing Airflow is
reported as PLA005 when the DAG file is parsed, never as an `ImportError`. Installing the plugin
also needs the engine plugins your project uses (`pipeloom[polars]` and so on) on every machine
that runs a unit.

In DATABRICKS mode the **triggerer** must have `pipeloom-airflow[databricks]` installed too, since
the trigger code runs there. The workers that run the launch task need the project files and
`pipeloom-databricks`.

Importing `pipeloom_airflow` imports nothing from Airflow. The DAG classes live in
`pipeloom_airflow.dag` and the configs in `pipeloom_airflow.config`.

## Configuration

Three frozen dataclasses describe a DAG. Paths are strings and must be absolute; they are never
touched at parse time unless a load method reads them.

`ProjectConfig` says where the DAG file reads the project.

| Field | Default | Meaning |
| --- | --- | --- |
| `project_dir` | required | Project directory as the parser sees it. |
| `manifest_path` | `None` | Stable manifest. Required by the `manifest` load method. |
| `vars` | `{}` | Project variables, passed to every unit as `--vars` JSON. |
| `cache_dir` | `None` | Compile cache of the `project` load method. |

`RenderConfig` shapes the task graph.

| Field | Default | Meaning |
| --- | --- | --- |
| `load_method` | `LoadMode.MANIFEST` | `MANIFEST` or `PROJECT`, see below. |
| `select`, `exclude` | `()` | Selectors applied to the plan. A selection that renders no unit is PLA003. |
| `group_by` | `"none"` | `none`, `folder` or `tag`: visual task groups only. Every unit is still one task. Has no effect in DATABRICKS mode. |
| `emit_assets` | `False` | Each model task declares an `Asset` outlet. |
| `partitioned_assets` | `False` | Experimental, see [Partitioned assets](#partitioned-assets). Needs `emit_assets`, Airflow 3.3 or later and the LOCAL, VIRTUALENV or WATCHER mode. |
| `asset_uri` | `pipeloom://{project}/{target}/{relation}` | Template; placeholders `project`, `target`, `model`, `relation`, `unique_id`. Values are percent-encoded. |

`ExecutionConfig` says how and where units run.

| Field | Default | Meaning |
| --- | --- | --- |
| `mode` | `ExecutionMode.LOCAL` | `LOCAL`, `VIRTUALENV`, `KUBERNETES`, `DATABRICKS`, `WATCHER`. `DOCKER` is PLA001. |
| `project_dir`, `manifest_path` | those of `ProjectConfig` | Where units execute, when that differs from where the DAG is parsed (a pod, for example). |
| `virtualenv_dir` | `None` | Required by `VIRTUALENV`: a virtualenv created on every worker. |
| `kubernetes` | `None` | Required by `KUBERNETES`: `KubernetesConfig(image, namespace=None, python="python", pod_kwargs={})`. |
| `env` | `{}` | Extra environment for the unit process, or the pod environment. |
| `databricks_conn_id` | `"databricks_default"` | Airflow connection of the workspace. |
| `databricks_pipeline` | `"main"` | Which `deploy` pipeline to run. |
| `databricks_ensure_job` | `False` | Deploy the job from the project when it is missing or stale. |
| `databricks_poll` | `"per_task"` | `per_task` or `shared`, see [Poll modes](#poll-modes). |
| `databricks_poll_interval` | `30.0` | Seconds between polls. |
| `databricks_timeout` | `86400.0` | Seconds any single wait on the job run may last. |
| `watcher_workers` | `None` | WATCHER: `--workers` of the producer's run. `None` keeps the target's. |
| `watcher_poll_interval` | `10.0` | WATCHER: seconds between reads of a unit's files. |
| `watcher_timeout` | `86400.0` | WATCHER: the producer's execution timeout and each watcher's deadline for one try. |
| `watcher_artifacts_root` | `None` | WATCHER: absolute path that replaces the artifacts root read from `pipeloom.yml`. |

`PipeloomDag` takes `project_config`, `target`, `render_config`, `execution_config`, an optional
`operator_args` mapping that goes to every operator, and the usual `DAG` keywords.
`PipeloomTaskGroup(group_id, ...)` takes the same configs inside an existing DAG. A configuration
error raises `PipeloomAirflowError`, which Airflow shows as the DAG file's import error; warnings go
to the `pipeloom_airflow` logger. `operator_args` may not set `task_id`, `retries`, `retry_delay`,
`trigger_rule`, `outlets`, `execution_timeout` or `deferrable`, nor (in DATABRICKS mode) the
arguments the pipeloom operators set themselves; that is PLA002.

## Load methods

- `MANIFEST` (recommended) reads a stable manifest written by `pipeloom compile --stable`. Parsing
  reads one JSON file, imports no engine and runs no user code. The manifest must be for the same
  target (PLX107).
- `PROJECT` discovers the models on the parse path (ADR-0050): an AST pass resolves static `@model`
  decorators without importing, and only modules whose decorators have dynamic arguments are
  imported. The result is
  cached on disk, keyed by a hash of the installed pipeloom versions, the target, the variables and
  the path, size and modification time of `pipeloom.yml` and every file under `model_paths` and
  `python_paths`. An entry also stores a fingerprint of the environment variables the plan read, so
  a secret never lands on disk, and a hit needs the same fingerprints. The default directory is
  `pipeloom-airflow-cache` under the system temporary directory; the 8 newest entries per project
  are kept. A cache that cannot be written is PLA006: the project still compiles, only slower.

Airflow 3 parses the DAG file before every task, so a `PROJECT` cache miss costs a compile at task
start-up. Each unit still compiles and checks the plan hash itself, so no worker-local cache path
crosses a process boundary. Prefer `MANIFEST` for large projects.

## Execution modes

| Mode | A unit runs as | Needs |
| --- | --- | --- |
| `LOCAL` | `python -m pipeloom run` in a child process group of the worker, with the worker's interpreter | pipeloom and the engine installed where the worker runs |
| `VIRTUALENV` | the same, with the interpreter of `virtualenv_dir` | the virtualenv on every worker (a missing interpreter fails the task without retry, PLA002) |
| `KUBERNETES` | a pod from `KubernetesPodOperator` | an image with pipeloom; see below |
| `DATABRICKS` | a task of the Databricks job that `pipeloom-databricks` renders | see below |
| `WATCHER` | one `pipeloom run` for the whole selection, reported by one deferrable watcher per unit | pipeloom on the worker and the triggerer, one artifacts root shared with both; see below |

In LOCAL and VIRTUALENV, killing the task sends SIGTERM to the child's process group and SIGKILL
after the cancel grace. The grace is the core default of 30 seconds, not the target's
`cancel_grace`, because the manifest does not carry that setting. Child events are logged line by line to the task log.

### Kubernetes

`image`, `namespace` and `pod_kwargs` go to `KubernetesPodOperator`: volumes, mounts, resources,
service account. `ExecutionConfig.env` becomes the pod environment, and the cancel grace (the core default of
30 seconds, not the target's `cancel_grace`) the pod termination grace period. `project_dir` and `manifest_path` of the execution config are paths
inside the pod. Pods are never deferrable and push no XCom; the keys `cmds`, `arguments`, `image`,
`name`, `do_xcom_push` and `deferrable` in `pod_kwargs` are PLA002.

### Databricks

The DAG has `pipeloom_launch`, one sensor per Databricks task key (with the plan's edges) and a
`pipeloom_finalize` sensor on the job's finalize task. The launch compiles the project on the
worker, checks its plan hash against the DAG's (PLX103), and starts the job run named after the DAG
run. A missing job is PLD007 and a job deployed from other settings is PLD008, unless
`databricks_ensure_job=True` deploys it. A retried or cleared launch finds the same run: it attaches
to it, or repairs it when a task failed. Databricks owns the task retries.

### Watcher

LOCAL starts one Python process per unit. On a wide DAG of short models that start-up dominates.
WATCHER runs the whole selection once and keeps one Airflow task per model for its state, retries,
logs and asset events.

```python
execution_config = ExecutionConfig(
    mode=ExecutionMode.WATCHER,
    watcher_workers=4,
    watcher_poll_interval=10.0,
)
```

The DAG has a root task `pipeloom_run` (the producer), one watcher per unit and `pipeloom_finalize`.
The producer has no edge to the watchers. Watchers follow the plan's edges, so a failed unit leaves
its descendants `upstream_failed`. Finalize runs after the producer and every leaf. `virtualenv_dir`
is optional, as in VIRTUALENV.

- The producer runs `python -m pipeloom run` with the rendered selection (`--select name:*` when it
  is empty), the plan hash, the run id and `--workers` when `watcher_workers` is set. Exit 0 or 1
  is a success for the producer: the results belong to the watchers, and finalize fails the DAG run
  when the pipeloom run failed. Exit 2 or 130 fails it. Once the child exits, the producer checks that
  `runs/<run id>/run_results.json` is visible under the artifacts root, and raises PLA008 if it is
  not. A producer try above 1 is skipped, so it runs once per DAG run.
- Each watcher defers on a trigger that only reads the unit's attempt files. It succeeds when the
  latest attempt succeeded, and fails (without Airflow retry) when the attempt failed and the unit's
  `retries` and `retry_on` allow no more, or timed out, or was cancelled. If the producer ended and
  left no run results, the watcher raises PLA009 after a short grace, and a retry runs again.
- The watcher's log shows the attempt summary and the last 200 lines of the unit's log, or the error
  code, message and trace excerpt. A unit has a log of its own only with `boundary: task`;
  otherwise the watcher says that the unit's output is in the producer task's log.
- A unit the scheduler skipped (a failed or incomplete upstream, or `--fail-fast`) settles its watcher as skipped on the first try. The watcher does not run the unit itself.
- To rerun a unit, clear its failed watcher with Downstream. At try 2 or later, when the producer is
  no longer running the unit, the watcher runs the unit itself (same run id, one attempt), and the
  cleared descendants follow. Finalize then merges the new attempt.
- The watchers have no `execution_timeout`. `watcher_timeout` bounds one try, and a watcher that
  waits longer raises an Airflow exception and retries.
- The artifacts root is read at parse time from `<project_dir>/pipeloom.yml` as plain YAML:
  `targets.<target>.artifacts` replaces the top-level block, `root` falls back to `target`, and a
  relative root joins the execution `project_dir`. An unreadable file, or a `${...}` reference in the
  root, is PLA008 unless `watcher_artifacts_root` is set. The project is not bound in the worker for
  this.
- PLA002 covers `watcher_workers` below 1, a non-positive interval or timeout, and a selection made
  only of `unit:` selectors. PLA007 is not reported.
- Limit: a producer worker that dies can leave its child running, so PLA009 and a watcher retry may
  run a unit twice. A retry after a watch timeout can rerun a unit the producer finished meanwhile.

## Artifact store

All units of a run and the finalize task must see one `artifacts.root` directory: unit result files
are how the finalize task learns what happened. pipeloom 0.6 supports a shared POSIX path only; URI
stores such as fsspec are not supported, because create-once files and atomic replace are not
portable across their backends. State stores and filesystem catalogs need shared storage anyway.

| Setup | What `artifacts.root` can be |
| --- | --- |
| LocalExecutor | Any local path. |
| CeleryExecutor | A network mount at the same path on every worker: NFS, EFS or SMB. |
| Kubernetes pods | A ReadWriteMany persistent volume claim, or a CSI object-store mount, given in `pod_kwargs` as `volumes` and `volume_mounts`. |
| Databricks | Not an Airflow concern: the units run inside the job, which has its own artifact location. |

A unit task that Airflow saw succeed, with no attempt file visible under the root, fails the run
with PLA004. That is the sign of a root that is not shared. PLA007 warns when the target's boundary
is not `task`, since each unit runs in its own process.

In WATCHER mode the triggerer reads the unit files too. It needs `pipeloom-airflow` installed and the
artifacts root mounted at the same path as on the workers. On NFS, a stale directory listing can
hide a fresh attempt file, so the watcher also opens `attempt-1` up to `attempt-<retries + 1>` by
name and treats partial JSON as not visible. Mount with `lookupcache=positive` and a low `acdirmax`
(a few seconds) to keep the delay short. A file still hidden after the grace of 120 seconds is
PLA004.

## Task ids and selection

A task id is the unit id with characters outside `A-Za-z0-9_.-` replaced by `_`, as in 1.4. An id that collides with another unit's id (judged over the whole plan, not the selection), is longer than 200 characters, or equals a reserved id (`pipeloom_finalize`, `pipeloom_launch`, `pipeloom_run`) ends in `_` and 8 hex characters of the sha256 of the unit id. Changing `select` never renames a task. `select` and `exclude` are evaluated on the full plan; a rendered unit waits for its nearest rendered ancestors, even through units the selection left out.
## Run id

All tasks of a DAG run share one pipeloom run id: `af-` plus the first 16 hex characters of the
sha256 of `dag_id`, the Airflow `run_id` and, inside a `PipeloomTaskGroup`, the group id, joined by
a NUL byte. Joining with NUL keeps two different inputs from hashing alike, and the group id keeps
two groups of one DAG run apart. The id is stable across task retries, so a retry or a clear and
rerun continues the same pipeloom run and increments the unit's attempt. Each unit also records the
DAG id, run id, task id and try number as orchestrator ids.

## Retries

| Mode | Who retries | Rule |
| --- | --- | --- |
| LOCAL, VIRTUALENV | Airflow | The model's `retries` and `retry_delay` become the task's. A unit invocation never retries by itself. Exit 2 fails without retry. Exit 130 retries. Exit 1 fails without retry when the unit's error is permanent and `retry_on` is `transient`; otherwise it retries. |
| KUBERNETES | Airflow | The same counts and delay. `retry_on` is not enforced: Airflow sees only the pod's result, so every failure retries. |
| DATABRICKS | Databricks | Sensors have no retries. A sensor fails once the task's last attempt failed or the run is over. The launch retries twice and attaches to the same run. |
| WATCHER | The core scheduler, then Airflow | The producer has `retries=0` and the core applies the model's retries inside the one run. A watcher gets the model's `retries` and `retry_delay`: a failure the producer already reported fails it without retry, while PLA004, PLA009 and a watch timeout retry. A rerun at try 2 or later maps exit codes as LOCAL does. |

The task execution timeout is the model timeout plus the cancel grace plus 300 seconds, so the core
times a unit out before Airflow does. The grace here is the core default of 30 seconds, since the
manifest does not carry the target's `cancel_grace`.

## full_refresh

`PipeloomDag` adds the boolean param `full_refresh` (default false) unless you define it. Trigger
the DAG with `full_refresh` set to true to run every incremental model as a full refresh. A value
that is not a boolean is PLA002 at run time. Task groups read the param of the enclosing DAG and
use false when it is missing.

## Assets

With `emit_assets=True`, each model task (in WATCHER mode, each watcher) declares `Asset(name=uri, uri=uri)` outlets, one per
persisted model of the task. The URI comes from `asset_uri`. In DATABRICKS mode the sensor of a task
carries them.

## Partitioned assets

Experimental (ADR-0072); using it prints the warning PLW001. With `RenderConfig(emit_assets=True, partitioned_assets=True)`, one DAG run can mean one window of the interval models (ADR-0071).

```python
from airflow.sdk import Asset, PartitionedAssetTimetable

events = PipeloomDag(
    dag_id="events_daily",
    schedule=PartitionedAssetTimetable(assets=Asset("pipeloom://shop/prod/main.raw_events")),
    start_date=datetime(2026, 1, 1),
    project_config=ProjectConfig(project_dir="/opt/pipelines/shop", manifest_path="..."),
    target="prod",
    render_config=RenderConfig(select=("events_daily",), emit_assets=True, partitioned_assets=True),
)
```

- The schedule is yours. When the DAG run carries a partition key such as `2026-11-01`, each unit runs `pipeloom run --select unit:<id> --partition-key 2026-11-01` (in WATCHER mode the producer gets the flag), so an interval model runs exactly that window. A DAG run without a key runs as before.
- After an interval unit succeeds, each of its asset outlets gets one partition event: the key of the DAG run when the unit ran that window or found it already in the ledger (so the downstream partition is not stuck), or else the keys of the windows the unit ran. A key before the model's `begin` or in the future fails the unit (PLM209) and emits nothing. Units that are not interval models emit no partition.
- Airflow 3.3 or later is needed, because a task cannot add partitions to an asset event on 3.2 (PLA010). KUBERNETES and DATABRICKS are not supported (PLA002).
- A key that no selected interval model can read under its partition format is PLX133. Keep one grain and one `partition_format` per partitioned DAG.
- The Astro example was not run for this option (it needs Docker and a 3.3 runtime); the behavior is covered by tests with a fake task context.

## Finalize and DAG failure

`pipeloom_finalize` runs with trigger rule `all_done` after every leaf task. In LOCAL, VIRTUALENV and KUBERNETES
it has one retry; in DATABRICKS it is a sensor with no retries. In
LOCAL and VIRTUALENV it reads the states of the unit tasks from Airflow and passes them to
`pipeloom finalize --unit-states`. An attempt file always wins. Without one, a task that
succeeded or failed becomes a failed unit with PLA004, `upstream_failed` becomes skipped, and a
skipped task becomes skipped with `not_run`. The finalize task merges the unit files into
`run_results.json` and **fails the DAG run when the pipeloom run failed** (exit 1, no retry).

In KUBERNETES the finalize pod gets the states inline (`--unit-states-json`). In DATABRICKS the
finalize task of the job does the merge and the `pipeloom_finalize` sensor mirrors its result.

## Databricks connection

The Airflow connection named by `databricks_conn_id` is read by pipeloom itself; the Databricks
Airflow provider is not used, so an existing `databricks_default` connection works.

| Field | Meaning |
| --- | --- |
| Host | Workspace URL. `https://` is added when missing. |
| Password | Personal access token. `extra.token` works as well. |
| Extra `service_principal_oauth` | When true, OAuth machine-to-machine: login is the client id and password its secret. |

No profile, `~/.databrickscfg` or `DATABRICKS_*` variable is read, so a worker's environment cannot
change the authentication. A connection that cannot be used (no host, no token, Azure-only extras)
is PLD010; the message names the connection id and never a value. Secrets are masked in task logs
and a trigger serializes only the connection id.

## Poll modes

| Mode | Behavior | API cost |
| --- | --- | --- |
| `per_task` (default) | The launch returns right after run-now or repair. Each sensor makes one `get_run` call and, with no verdict yet, defers on its own trigger. | One call per waiting sensor per interval. |
| `shared` | The launch defers on one trigger that polls the whole run. Sensors read its final snapshot and make no call. | One call per interval in total, but a task's result shows only when the whole run is over. |

The trigger retries a transient API error (429, 5xx, no answer) up to 5 times in a row, with sleeps
of one, two and then four intervals, and fails the task at once on any other API error (an
authentication error, for example) or when the retries run out. The same holds for a sensor's first
call, except that a transient error there defers instead of failing the task. After a repair, a sensor with no verdict yet waits until the run reports the repair, so it
never decides on the failed run from before the repair. Every deferral stops after
`databricks_timeout` (24 hours by default). A wide DAG should raise `databricks_poll_interval` or
use `shared`.

## Limits

- Airflow does not run on Windows, so neither do the DAG classes. The pure modules (configs,
  rendering, ids) do.
- No `DOCKER` mode: it is PLA001.
- No deferrable pods. `deferrable` is PLA002 for the Kubernetes mode.
- `retry_on` is enforced only in LOCAL and VIRTUALENV.
- `group_by` has no effect in DATABRICKS mode.
- The cancel grace of a unit is the core default (30 seconds), not the target's `cancel_grace`.
- The artifact root must be shared (see above). There is no fsspec store.
- The finalize pod takes the unit states inline, capped at 120 KiB because one Linux exec argument
  is limited to 128 KiB. Above that it fails with PLA002; split the project with `select`.
- A DATABRICKS-mode DAG needs the project files on the worker that runs the launch, and each wait
  is bounded by `databricks_timeout`.
- On Airflow 3.2, `dag.test()` fails in the finalize task and in WATCHER sensors: they read task
  states through the Task SDK, and the in-process Execution API that `dag.test()` starts on 3.2
  answers that call with a server error. A real deployment on 3.2 is not affected, and `dag.test()`
  works from Airflow 3.3.0.

## Diagnostics

PLA001 unsupported mode or missing extra, PLA002 invalid configuration, PLA003 the selection renders
no unit, PLA004 a task ended without a unit result, PLA005 unsupported Airflow version, PLA006 the
compile cache is unusable, PLA007 the target boundary is not `task`, PLA008 the WATCHER artifacts
root is not resolved or the producer's run left no `run_results.json` under it, PLA009 the WATCHER
producer ended without run results, PLA010 partitioned assets need Airflow 3.3 or later, PLW001 an experimental feature is in use. See the
[error code reference](../reference/errors.md).

<figure markdown="span">
  ![LOCAL, VIRTUALENV or KUBERNETES mode: the manifest is read at parse time, one task per unit follows the plan's dependencies with all_success, a finalize task runs with all_done, and every task writes to a shared artifacts root.](../diagrams/airflow-task-per-unit.light.svg#only-light)
  ![LOCAL, VIRTUALENV or KUBERNETES mode: the manifest is read at parse time, one task per unit follows the plan's dependencies with all_success, a finalize task runs with all_done, and every task writes to a shared artifacts root.](../diagrams/airflow-task-per-unit.dark.svg#only-dark)
  <figcaption>LOCAL, VIRTUALENV and KUBERNETES modes: one Airflow task per unit. Source: <a href="https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/airflow-task-per-unit.d2">airflow-task-per-unit.d2</a>.</figcaption>
</figure>

<figure markdown="span">
  ![DATABRICKS mode: a launch task runs or repairs the saved Databricks job, one sensor per unit polls its task, and a finalize task runs with all_done.](../diagrams/airflow-databricks.light.svg#only-light)
  ![DATABRICKS mode: a launch task runs or repairs the saved Databricks job, one sensor per unit polls its task, and a finalize task runs with all_done.](../diagrams/airflow-databricks.dark.svg#only-dark)
  <figcaption>DATABRICKS mode: launch, mirror sensors, finalize; repair stays in Databricks. Source: <a href="https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/airflow-databricks.d2">airflow-databricks.d2</a>.</figcaption>
</figure>

<figure markdown="span">
  ![WATCHER mode: one producer task runs the selection and writes unit files to the shared artifacts root, one watcher per unit reads its file, and finalize waits for the producer and every leaf.](../diagrams/airflow-watcher.light.svg#only-light)
  ![WATCHER mode: one producer task runs the selection and writes unit files to the shared artifacts root, one watcher per unit reads its file, and finalize waits for the producer and every leaf.](../diagrams/airflow-watcher.dark.svg#only-dark)
  <figcaption>WATCHER mode: one producer, one watcher per unit. Source: <a href="https://github.com/emanuel-luis/pipeloom/blob/main/docs/diagrams/airflow-watcher.d2">airflow-watcher.d2</a>.</figcaption>
</figure>
