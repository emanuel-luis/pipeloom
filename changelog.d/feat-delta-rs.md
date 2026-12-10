### Added

- Delta targets without Spark: `format: delta` on the filesystem catalog and `delta_root` on the DuckDB catalog write Delta tables through delta-rs for polars, pandas and DuckDB. Install the `delta` extra. A table written this way reads in Spark with the same schema ([ADR-0063](https://emanuel-luis.github.io/pipeloom/latest/adr/0063-delta-targets-delta-rs/)).
