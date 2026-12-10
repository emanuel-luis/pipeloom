### Added

- Iceberg tables on Spark: catalog kind `iceberg` and engine option `iceberg` in `pipeloom-spark`. Every write strategy, idempotency by token in the snapshot summary, and a runtime jar set up for local sessions on Spark 4.0 and 4.1 ([ADR-0064](docs/adr/0064-iceberg-on-spark.md), [Spark guide](docs/plugins/spark.md#iceberg-tables)).
