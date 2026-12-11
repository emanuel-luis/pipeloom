### Changed

- `pipeloom runs ls --artifacts` and `runs show --artifacts` read only the head of each run_results.json (and one run in full for `show`), and the MCP server does the same to pick the latest run. `ArtifactReader` gains `summaries`, `document` and `read_run_header`; `events` with a limit stops reading at the limit.
- The history checks (`row_count` with `change_vs_last` or `anomaly`) can read the units of each earlier run once for all checks of a unit: `comparable_many` in `pipeloom.quality.history`.

### Fixed

- `pipeloom-airflow`: a child process that prints a byte that is not UTF-8 no longer fails the task while the child keeps running.
- `pipeloom-airflow`: `operator_args` that name a constructor argument pipeloom sets itself (`env`, `unit_id`, `command`, `venv_dir`, `task_group`, `select`, `workers` and `poll_interval` in watcher mode, the pod image, namespace and env in kubernetes mode, and others; a test checks the set against what the DAG passes) are reported as PLA002 instead of a TypeError at DAG parse.
- `pipeloom-dagster`: after a Dagster retry, a child that dies before writing an attempt file no longer reports the previous attempt's row.
- `pipeloom docs serve` also rebuilds the page when `pipeloom.yml` or a properties file changes, as the guide says.
