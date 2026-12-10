### Added

- `nodes[].column_lineage` in the manifest: per output column, the input columns that feed it (DIRECT, with the OpenLineage subtypes) and the ones that filter, join, group or window the rows (INDIRECT), with a completeness flag. It stays outside the plan hash, results are cached in `.pipeloom/cache/lineage.json`, and `compile --no-lineage` turns it off ([ADR-0060](../docs/adr/0060-column-lineage.md)).
- `pipeloom lineage --column MODEL.COLUMN [--indirect]` traces a column upstream through the models' literal `ctx.sql` queries.
- A weekly `sqlglot-latest` workflow and golden lineage tests over the TPC-H queries.

### Changed

- The `sqlglot` extra is bounded: `>=26,<31`.
