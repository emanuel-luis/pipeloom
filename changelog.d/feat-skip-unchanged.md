### Added

- `build --skip-unchanged` (and `run --skip-unchanged`): a unit whose code, config, upstream fingerprints and input data versions are unchanged is skipped with reason `up_to_date` ([ADR-0058](docs/adr/0058-skip-unchanged.md)).
- Optional `Catalog.data_version(target)` protocol (`VersionedCatalog`), implemented by the memory, filesystem and Spark catalogs. Plugin API (1, 3).
