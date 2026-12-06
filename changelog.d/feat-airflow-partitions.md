### Added

- `pipeloom run --partition-key KEY`: each selected interval model runs exactly the window the key names under its own partition spec, through the path of `pipeloom backfill`. A key no selected interval model can read is PLX133 ([ADR-0072](docs/adr/0072-airflow-partitions-and-watcher-settling.md), [ADR-0049](docs/adr/0049-artifact-schemas-and-orchestrator-protocol.md) amendment).
- Airflow, experimental and opt-in: `RenderConfig(partitioned_assets=True)`. A DAG run that carries a partition key runs exactly that window, and an interval unit's assets get one partition event per window (the run's key, even for an up-to-date unit). Needs Airflow 3.3 or later (PLA010) and the LOCAL, VIRTUALENV or WATCHER mode.
- Tests: a bounded-XCom test with 200 WATCHER units and one failure, and parse-time budget tests that time a slow parse again before they fail.

### Changed

- Airflow task ids depend on the unit id alone, so changing `select` never renames a task. A unit id with unsafe characters, or one that is too long or reserved, gets a hash suffix even when no other unit collides with it, which renames those tasks once.
- Airflow `select` and `exclude` keep the ordering between rendered units that depend on each other through units the selection left out.

### Fixed

- The Airflow WATCHER sensor no longer runs a unit the scheduler skipped (`upstream_failed`, `upstream_incomplete`, `fail_fast`) inside the sensor. It settles the task as skipped on its first try ([ADR-0048](docs/adr/0048-airflow-watcher-mode.md) amendment).

### Documentation

- The Airflow plugin page covers partitioned assets, task ids and selection, and the tested Airflow range. The orchestrator guide lists `--partition-key`.
