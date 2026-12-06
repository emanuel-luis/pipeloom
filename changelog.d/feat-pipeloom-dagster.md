### Added

- New distribution `pipeloom-dagster` (`pipeloom[dagster]`): `definitions()` loads a project into Dagster as one `multi_asset` per unit, with data tests as asset checks and interval models as time partitions that run one window. Supports `dagster>=1.10,<2`. See [ADR-0066](docs/adr/0066-dagster-plugin.md) and the [Dagster plugin guide](docs/plugins/dagster.md).
