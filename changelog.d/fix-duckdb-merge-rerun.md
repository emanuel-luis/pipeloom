### Fixed

- The DuckDB engine no longer fails with PLM201 (`TypeError: int() argument must be ... 'NoneType'`) when a `merge` or `scd2` write, or a row quality check, sees an empty batch, as on the rerun of an incremental model with no new rows. DuckDB's `count_if` is NULL over zero rows; the counts now use `count(*) FILTER`. The engine contract gained empty-batch merge and scd2 cases.
