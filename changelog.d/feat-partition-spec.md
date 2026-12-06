### Added

- Typed partition spec for interval models: each window has a partition key (`2026-11-01` for a day), optionally spelled with `incremental.interval.partition_format`. `partition_keys` is an optional field of run_results rows, of the `unit.succeeded`, `unit.failed` and `unit.skipped` events and of the OpenLineage run facet `pipeloom_partitions`; each `intervals` entry has `partition_key` ([ADR-0071](docs/adr/0071-partition-spec-and-completeness-gate.md)).
- PLP418 reports an invalid partition key format at validate time.
- Completeness gate: an interval unit runs the windows its upstream interval models have processed and lists the others in the optional row field `held_back`. With no ready window it settles as skipped with `upstream_incomplete`, and so do its descendants. The run does not fail.
- Optional `outcome: up_to_date` on the row and on `unit.succeeded` of an interval unit with nothing to run. Its status stays succeeded.

### Changed

- The OpenLineage sink closes the run of a unit that settled `unit.skipped` after `unit.started`, as COMPLETE.
- The Airflow watcher treats an attempt skipped with a non-failing reason as a final success.

### Documentation

- Incremental guide and artifacts reference describe partition keys, the gate and the skip reasons. ADR-0020 notes that a running unit may settle skipped.
