# ADR-0064: Iceberg tables on Spark

Architecture: [Internals, section 9, Write strategies](../internals.md#9-incremental-processing-write-strategies-schema-change). Builds on [ADR-0032](0032-delta-writes-and-idempotency.md), which fixed the write contract for Delta, and sits next to [ADR-0063](0063-delta-targets-delta-rs.md) in the 1.9 theme.

## Context

- The Spark engine writes Delta tables only. A team whose lakehouse is Iceberg (a REST catalog, Unity Catalog's Iceberg REST endpoint, a Hadoop catalog) cannot use pipeloom's targets.
- The Iceberg Spark runtime adds a catalog class and SQL extensions to a session. It publishes jars for Spark 4.0 and 4.1 only (Iceberg 1.12). pipeloom's `local` extra allows pyspark 4.0.1 up to, not including, 4.3.
- Iceberg keeps a snapshot log with a free-form summary. A write can add its own properties to the snapshot it commits (`snapshot-property.*` write options), which is where an idempotency token can ride without any session conf.
- 1.x constraints: changes are additive and the plugin API stays as it is ([ADR-0016](0016-versioning-and-plugin-api.md)).

## Options

- **A format flag on `delta_path` or `spark_catalog`.** Rejected: the catalogs own identity and creation rules that differ (Iceberg tables always live in a named catalog, and a table is created through DataFrameWriterV2).
- **A new catalog kind `iceberg` in `pipeloom-spark`, with its own writer.** Chosen.
- **`DataFrameWriterV2.overwrite(expr)` for `replace_partitions` and `replace_range`.** Rejected: it deletes whole files only, so a window that does not align with the partitions fails, and `overwritePartitions` replaces everything on an unpartitioned table where Delta's `replaceWhere` replaces the matching tuples.

## Decision

Catalog kind `iceberg` (option `catalog`: the name of a Spark catalog that holds Iceberg tables) in `pipeloom-spark`, compatible with the `spark` engine, without views. A cluster or a session someone else owns brings its own Iceberg. For a session the engine builds (local and local Connect), the engine option `iceberg` adds the `iceberg-spark-runtime` jar through `spark.jars.packages`, the Iceberg SQL extensions and one `SparkCatalog` per entry of `iceberg.catalogs`. Delta and Iceberg can share a session: intermediates stay Delta tables at a path, because they are scratch results of one run and not a target.

Token. Every write carries `pipeloom.token`, `pipeloom.meta` (the commit metadata) and, when the writer keeps one, `pipeloom.result` in the summary of the snapshot it commits. A write first looks for its token in `<table>.snapshots` and returns the stored result with `skipped=True`. A write that changed nothing commits no snapshot, so it gets an empty append that carries the token. Metrics come from the snapshot summary. Unlike Delta there is no transaction version, so there is no PLM207 guard: a replayed token is detected, a stale run is not refused.

Strategies.
- append: `append()`; new columns are added with `ALTER TABLE` first.
- overwrite: `createOrReplace()`, one commit for data and schema, with the partitioning of the config.
- merge: SQL `MERGE INTO` (same statement as Delta), then an empty append with the token and the counts read from the MERGE snapshot. Soft and hard deletes work as on Delta.
- replace_partitions and replace_range: when the columns the predicate tests (`partition_by`, or the window column) are identity partition columns of the table, `overwrite(predicate)`: one commit that drops only the files of the replaced partitions and writes the batch. Otherwise one `MERGE INTO ... ON false` with `WHEN NOT MATCHED THEN INSERT *` and `WHEN NOT MATCHED BY SOURCE AND <predicate> THEN DELETE`: every target row is "not matched by source", so the predicate selects what goes and data and batch change in one snapshot. Spark's grammar needs the insert clause before the by-source clause. An empty batch of `replace_partitions` writes only the token commit.
- scd2: the shared MERGE over a staged source ([ADR-0008](0008-incremental-and-state.md) amendment), then the token commit.

Schema policy. Added and removed columns are `ALTER TABLE` statements before the write. A type change Iceberg allows in place (int to long, float to double, wider decimal) is `ALTER COLUMN TYPE`; any other change copies through a column named `__pipeloom_retype_<column>` (add, update, drop, rename). Each step is a commit that carries no token and does not count in the metrics. A write first finishes or undoes an interrupted copy-through: with the original column gone it renames the new one, with both present it drops the new one and the diff redoes the change.

Limits. Spark 4.0 and 4.1 only: a session on another line fails with a message that names the supported ones, and the project must pin pyspark and delta-spark to the same line (`local` allows 4.2, which has no Iceberg jar yet). No views. The Delta state store of [ADR-0033](0033-delta-table-state-store.md) is unchanged and still writes Delta. No new diagnostic code: write failures use the existing PLM codes.

## Consequences

- The engine contract suite runs on Iceberg with a Hadoop catalog on every checkout that has Spark, and with a REST catalog when `PIPELOOM_TEST_ICEBERG_REST` names one. CI has its own leg for both.
- The aligned path rewrites no data files beyond the replaced partitions. The MERGE fallback rewrites every data file of the table (copy on write does no file pruning for `NOT MATCHED BY SOURCE`), so a table that is not partitioned by the `partition_by` columns (identity) pays for the whole table on each replace, and `bytes_written` counts all of it. Partition the table by those columns, or revisit with merge on read.
- Iceberg 1.12 and Spark 4.2: the check is a list in `pipeloom_spark.session`; extend it when the jar exists.

## Status

Accepted

## Date

2026-12-10

Provenance: designed from the public Iceberg Spark documentation (write options, snapshot summary, procedures and MERGE support) and the existing Delta writer of this repository. No code from other projects was used.
