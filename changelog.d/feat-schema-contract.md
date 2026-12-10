### Added

- `write.schema_contract`: a mode (`evolve`, `fail` or `drop_value`) per kind of schema change: `new_table`, `new_column` and `type_change`. It wins over `on_schema_change` ([ADR-0059](docs/adr/0059-schema-contract.md)).
- `pipeloom run --schema-contract freeze` fails any new column, removed column or type change, for CI.
- Each `schema_changes` entry of run_results records its `entity` and `mode`.

### Deprecated

- `write.on_schema_change` (warning PLV050). It keeps working through 1.x.
