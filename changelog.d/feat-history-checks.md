### Added

- `row_count` expectations take `change_vs_last` (a threshold on the relative change from the last comparable run) and `anomaly` (z-score over the last 14 comparable runs, sigma 3, warmup 7). Retry, backfill and full-refresh runs stay out of the baseline and a config change resets it ([ADR-0057](docs/adr/0057-history-checks-and-reconcile.md)).
- `reconcile` data test: per-group aggregates of a model against a model or source, with filters on both sides, absolute or relative tolerance, and groups missing on either side.
- `pipeloom sources freshness` and a `freshness` block on source tables. PLQ340 reports a stale source and PLX140 a source that cannot be read.
- `anomaly.warmup` above `anomaly.window` is rejected. `contract export` reports history checks and reconcile as PLQ356.
- `pipeloom.quality.threshold.Threshold`, shared by the history checks and the contract export.
