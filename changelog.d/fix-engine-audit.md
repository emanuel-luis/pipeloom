### Changed

- Partitioned writes split a frame in one sorted pass instead of one filter per partition: on a million rows in 1000 partitions the polars split drops from 11 s to well under a second.

### Fixed

- Incremental runs on polars with a timestamp cursor in a non-UTC zone no longer fail with PLM205: the stored watermark is converted to the column's zone before the comparison.
- The DuckDB engine keeps its Delta scratch table in an in-memory database, so a killed process no longer leaves a table that makes the next write fail.
- A merge or scd2 write whose `deletes.column` is missing from the batch now fails with PLM206 on every engine instead of an engine-specific error or a silent skip.

### Removed

- The unused `portable.replace_partition_frames` and `portable.decode_partition_value`.
