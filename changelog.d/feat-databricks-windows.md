### Added

- Databricks jobs of pipelines with interval models take the job parameters `window_start` and `window_end`. With both set, each unit task runs its interval models over that range like `pipeloom backfill`; empty means a normal run. `pipeloom databricks run` has `--window-start` and `--window-end` ([ADR-0073](docs/adr/0073-databricks-windows-and-cli-range.md)).
- PLD016 (warning): `pipeloom databricks bundle` found a Databricks CLI below 0.279.0 or at 2.0.0 and later. Nothing is injected into the bundle.
- CI job `databricks-bundle` with the legs `min` and `latest`: a generated bundle must pass `databricks bundle validate` on the direct deployment engine.

### Changed

- The job of a pipeline with interval models has two more parameters, so its settings hash changes once: redeploy it, or pass `--ensure` to `run`.

### Documentation

- ADR-0073 records the window parameters, the CLI range, and why the `load_resources` hook is deferred. The Databricks guide has an Interval windows section.
