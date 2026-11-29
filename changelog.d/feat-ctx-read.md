### Added

- `ctx.read("name")` and `ctx.read(source("group", "table"))` read an input inside the model body. The compiler finds literal reads and makes them inputs, so they order the run and show in lineage; aliases bound only by reads are listed in the optional manifest node field `reads` ([ADR-0069](docs/adr/0069-ctx-read.md), [guide](docs/guide/reading-inputs.md)).
- `ctx.spark` on the Spark engine: `ctx.spark.table` reads inputs, and `ctx.spark.sql` replaces model and source names with their physical names on the current target, leaving the rest of the query text as written. `pipeloom-spark` now depends on `pipeloom[sqlglot]` and `sqlglot<31`.
- Plugin API (1, 2): the capability `spark_session` and the optional protocol `SupportsSparkHandle` with the core helper `spark_handle`.
- Diagnostics PLR211 (read alias unavailable), PLK607 (read cannot be resolved at compile time), PLC515 (`ctx.spark` without a Spark session), PLC516 (`ctx.spark.sql` names an input with no Spark SQL name) and PLX123 (read of something that is not an input). PLK603 counts read aliases as declared.

### Changed

- The discovery cache schema is 2; the first compile after the upgrade parses every model file again.
- An `inputs=` alias that is not a parameter no longer needs `**kwargs` when the body reads it with `ctx.read`.
