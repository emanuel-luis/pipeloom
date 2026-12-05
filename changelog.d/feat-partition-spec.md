### Added

- Typed partition spec for interval models: each window has a partition key (`2026-11-01` for a day), optionally spelled with `incremental.interval.partition_format`. `partition_keys` is an optional field of run_results rows, of the `unit.succeeded`, `unit.failed` and `unit.skipped` events and of the OpenLineage run facet `pipeloom_partitions`; each `intervals` entry has `partition_key` ([ADR-0071](docs/adr/0071-partition-spec-and-completeness-gate.md)).
- PLP418 reports an invalid partition key format at validate time.
- Completeness gate: an interval unit whose upstream interval model has not processed a window settles as skipped with `upstream_incomplete`, and so do its descendants. The run does not fail.

### Changed

- An interval unit with nothing left to run now settles as skipped with `up_to_date` (non-failing, children run) instead of succeeded with zero rows.

### Documentation

- Incremental guide and artifacts reference describe partition keys, the gate and the skip reasons.
