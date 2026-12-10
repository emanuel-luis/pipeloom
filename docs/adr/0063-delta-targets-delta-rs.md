# ADR-0063: Delta targets through delta-rs

Architecture: [Internals, section 5, Core protocols](../internals.md#5-core-protocols). Builds on [ADR-0022](0022-filesystem-table-format.md) and [ADR-0025](0025-filesystem-tables-v2.md), which rejected Delta for the default catalog because it needed a heavy dependency.

## Context

- Only the Spark engine writes Delta tables ([ADR-0032](0032-delta-writes-and-idempotency.md)). A project on polars, pandas or DuckDB cannot produce a table that Spark or Databricks reads without a cluster in the loop.
- The `deltalake` package (delta-rs) writes the Delta log from Python without Spark. It is a wheel with no JVM, but it is still a dependency the default catalog must not require.
- 1.x constraints: changes are additive, plugin API unchanged ([ADR-0016](0016-versioning-and-plugin-api.md), [stability](../reference/stability.md)).

## Options

- **A new catalog kind for Delta.** Rejected: the filesystem catalog already owns layout, tokens and views, and a second kind would copy them.
- **Each engine writes Delta with its own library.** Rejected: polars, pandas and DuckDB would each need their own idempotency and schema handling.
- **A `delta` value for the filesystem catalog format, with the table logic in the core behind a lazy import.** Chosen.

## Decision

`FilesystemCatalog(format="delta")` returns a `DeltaFsTable` (`pipeloom.builtins.delta_table`) instead of an `FsTable`. Part files stay plain Parquet; a commit registers them with add and remove actions through delta-rs, so Spark, DuckDB and polars read the directory as a Delta table. pipeloom's state (idempotency token, write result, logical schema) rides in each commit's `commitInfo` under the key `pipeloom`. `deltalake` is imported on first use and lives in the extra `delta` of `pipeloom`, `pipeloom-polars`, `pipeloom-pandas` and `pipeloom-duckdb`. The core still imports no engine.

DuckDB has its own catalog, so `delta_root` on its catalog options switches tables to Delta directories under that root. The database file keeps views over the committed files, rebuilt from the Delta logs when a session opens. Writes load the table into a scratch table, run the strategy, and publish the result as one overwrite commit that carries the token.

Limits: files that a commit replaces stay on disk until `VACUUM`; `partition_by` is not mirrored into Delta partitioning; a column type Delta cannot hold is refused. No new plugin API member and no new diagnostic code. The `pipeloom-spark` test suite reads a table written by delta-rs and checks that the schema matches.

## Consequences

- The Delta contract cells run on polars, pandas and DuckDB with the same engine contract suite as the other formats.
- Concurrent writers are serialized by the Delta commit: a stale expected version raises `CommitConflict`.
- A Delta state store through delta-rs is not part of this change. The `table` state store of [ADR-0033](0033-delta-table-state-store.md) stays Spark only; the sqlite and JSON stores cover the other engines.
