### Added

- `pipeloom contract export MODEL` writes an ODCS v3.1 data contract from a model's columns, expectations and data tests, as YAML or JSON ([ADR-0074](docs/adr/0074-odcs-export.md)).
- PLQ355 and PLQ356 warn when a column type or a check has no ODCS mapping.
- `pipeloom.quality.threshold.Threshold(op, value)`, a comparison shared with the anomaly checks.
