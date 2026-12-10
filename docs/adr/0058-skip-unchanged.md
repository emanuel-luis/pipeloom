# ADR-0058: build --skip-unchanged and the data version protocol

## Context

The 1.6 roadmap asks for an opt-in `build --skip-unchanged`. A unit is skipped when nothing that could change its output changed since its last successful run. The scheduler already treats a unit that settles as `skipped` with a non-failing reason like a success: it releases the children (ADR-0071, `up_to_date`). The skip reason `up_to_date` was reserved for this feature (ADR-0056).

## Decision

**Fingerprint.** A sha256 over the canonical JSON of: the engine name and version, the run variables, a digest of every Python file under the project's `python_paths` (so an edited helper module counts, not only the model file), and for each node the unit runs (inlined ephemeral models included) its checksum and relation. It also covers each source the unit reads (the source definition plus its data version) and each parent unit (the parent's stored fingerprint plus the data version of the parent's table).

**Data versions.** A new optional protocol `VersionedCatalog.data_version(target) -> str | None`, plugin API (1, 3). A catalog without it is valid. A source reads a version from `Catalog.data_version` when it is a table, or from the size and mtime of the local files when it has a local location. A source with a remote location, or any input whose catalog reports no version, makes the unit run, with the reason logged as an info `model.log` event. In-tree implementations: the memory catalog (a hash of the rows, so rewriting the same rows is no change), the filesystem catalog (commit version and time) and the Spark catalogs (the latest Delta version from `DESCRIBE HISTORY`). DuckDB reports none yet, so its units that read sources through it always run.

**Stamp storage.** Each unit's stamp (fingerprint, the version of its own table after the write, and whether its data tests ran) is a watermark of the existing state store under the key `<unit>#fingerprint`. No new state store protocol, so every executor and store sees it. Before a unit runs it is marked dirty and it is stamped only after a successful write and data tests, so a failed run never leaves a valid stamp. A child then finds its parent's stamp missing and runs.

**Decision point.** A unit skips when its fingerprint equals its stamp, its table exists and its table's data version equals the stamped one (when the catalog reports one). A unit that runs without `--skip-unchanged` marks its stamp invalid, so a plain run cannot leave a stale stamp behind. A unit with data tests is not skipped by a run that runs data tests when its stamp was written by a run that did not. When data tests run, the target of each relationships test (a model or a source) is added to the fingerprint like a parent, although it is no input edge. Never skipped: a full refresh, a backfill, an interval model (its windows move with time), a unit with an unversioned input, parent table or own table, and a parent not selected in this run that has no stamp.

**Scheduler.** The decision is taken in the runner when the unit starts, not before QUEUED. It needs the stored stamps of the parents, which exist only once they finished, and under `boundary: task` it must run in the unit's own process. The transition is RUNNING to SKIPPED, which ADR-0071 already allows. The scheduler needs no change: a `skipped` completion with the reason `up_to_date` releases the children like a success, while `upstream_incomplete` skips them. The row has `status: skipped`, `skip_reason: up_to_date` and no warning; `unit.skipped` carries the same reason. `--warn-error` does not count it.

**Flag.** `--skip-unchanged` on `build` and `run`, off by default, passed to child processes. `run_results.args.skip_unchanged` is present only when set. `retry` does not inherit it. No new config field, so manifest checksums and plan hashes are unchanged.

## Consequences

- External writes to a model's table are detected only when its catalog reports a version. Code that reads the clock, random numbers or remote services is not detected; a team that has such models should not use the flag for them.
- Plugin API moves to (1, 3); (1, 0) to (1, 2) plugins still load.
- Gaps left: a DuckDB `data_version`, and `retry` support.
- Provenance: designed from this project's own scheduler and public descriptions of state-aware runs in other tools; no code was copied.

## Status

Accepted

## Date

2026-12-06
