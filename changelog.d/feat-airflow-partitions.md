### Added

- `pipeloom run --partition-key KEY`: each selected interval model runs exactly the window the key names under its own partition spec, through the path of `pipeloom backfill`. A key no selected interval model can read is PLX133, and a key before `begin` or in the future fails the unit (PLM209). Models that are not interval models run as in a normal run ([ADR-0072](docs/adr/0072-airflow-partitions-and-watcher-settling.md), [ADR-0049](docs/adr/0049-artifact-schemas-and-orchestrator-protocol.md) amendment).
- Airflow, experimental and opt-in: `RenderConfig(partitioned_assets=True)`. A DAG run that carries a partition key runs exactly that window, and an interval unit's assets get one partition event per window (the run's key, even for an up-to-date unit). Prints the warning PLW001 (first code of the experimental layer). Needs Airflow 3.3 or later (PLA010) and the LOCAL, VIRTUALENV or WATCHER mode.
- Tests: a bounded-XCom test with 200 WATCHER units and one failure, and parse-time budget tests that time a slow parse again before they fail.

### Changed

- Airflow task ids keep the 1.4 rule; collisions are now looked for over every unit of the plan, so `select` never renames a task. A plan without collisions renders the ids of 1.4.1. In a plan where two unit names clean to the same id and only one of them was selected, that task now gets the hashed id once, the same id it gets when both are selected ([ADR-0037](docs/adr/0037-airflow-packaging-and-rendering.md) amendment).
- Airflow `select` and `exclude` keep the ordering between rendered units that depend on each other through units the selection left out.

### Fixed

- The Airflow WATCHER sensor no longer runs a unit the scheduler skipped (`upstream_failed`, `upstream_incomplete`, `fail_fast`) inside the sensor. It settles the task as skipped on its first try ([ADR-0048](docs/adr/0048-airflow-watcher-mode.md) amendment).

### Documentation

- The Airflow plugin page covers partitioned assets, task ids and selection, and the tested Airflow range. The orchestrator guide lists `--partition-key`.
