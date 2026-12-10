# ADR-0057: History checks, reconcile and source freshness

Architecture: [Section 8, Quality](../architecture.md)

Builds on [ADR-0045](0045-unit-and-data-tests.md) (data tests) and [ADR-0056](0056-run-outcome-fields.md) (run outcome fields). It is the first half of roadmap item 1.6, "Run history does the work".

## Context

Expectations judge one batch against fixed limits. Teams also want to ask "is this count normal for this model", "is the source still loading" and "does this table still add up to its parent". The state store already keeps every run and unit record, and the artifacts already carry each check's measured value, so the history needs no new storage.

## Decisions

### Threshold

`pipeloom.quality.threshold.Threshold(op, value)` is a frozen dataclass with `passes(x)`. The ops are `<`, `<=`, `>`, `>=`, `==` and `!=`. History checks and the ODCS export share it. The config model `ChangeThreshold` has the same two fields.

### row_count history

`row_count` gains two optional keys, both None by default and dropped from dumps by `drop_unset`, so checksums and plan hashes of existing projects hold.

- `change_vs_last: {op, value}`: the absolute relative change from the newest comparable value, `|x - last| / |last|`, must pass the threshold. With a last value of 0 the change is 0 for 0 and infinite otherwise. No comparable value means no verdict.
- `anomaly: {window: 14, sigma: 3, warmup: 7}`: the sample z-score of the count against the last `window` comparable values fails when its absolute value exceeds `sigma`. Fewer than 2 points give no score. Fewer than `warmup` points give no verdict. A flat baseline scores 0 for the same value and infinity for any other. `warmup` cannot exceed `window`, since such a baseline would never give a verdict.

The statistics are plain Python (`statistics`) over `StateStore.list_runs` and `list_units`; nothing is added to the plugin API. The check fails or warns according to the expectation's `on_violation`, like `min` and `max`. The measured count is the batch count that the expectation already records as `value`.

A value is comparable when it comes from a run of the same project and target that has no `parent_run_id` (retries are out), where the unit succeeded and the entry is not marked `baseline: false`. The runner marks entries of a full refresh or a backfill that way. Each history-checked entry also carries `config_hash`, the node's config checksum (ADR-0052). The walk back stops at the first entry with another hash, so a config change resets the baseline. Both are optional keys of the open expectation objects in run_results. A run scans at most 200 runs. A state store without `list_runs` gives an empty history, so the checks pass.

Outliers that were only warned stay in later baselines. A lasting level shift therefore warns until `warmup` points of the new level exist; this is the price of not hiding history.

With `on_violation: fail` the failed unit is not a success, so it never enters the baseline, and after a real level shift the check keeps failing. The ways out are to change the model's config (which resets the baseline), to run a full refresh or a backfill (those runs are left out of the baseline, so they do not reseed it on their own), or to use `warn` for history checks.

### reconcile data test

`data_tests[].check.reconcile` compares per-group aggregates of the written table with another relation (`to: {ref}` or `{source}`):

- `group_by` and optional `parent_group_by` (parallel names), `agg` (sum, count, min, max, mean; default sum), `measure` and optional `parent_measure`;
- `where` and `parent_where`: lists of `{column, op, value}` applied to each side;
- `abs_tolerance` and `rel_tolerance`: a group matches when the gap is at most the absolute tolerance, or at most the relative tolerance times the parent's absolute value. Both default to 0 (exact).

The failed count is groups only on the model side, plus groups only on the parent side, plus matched groups outside the tolerance. The run's warning names the three counts and never a group value. Aggregation is portable code (`engine.portable.group_aggregate` on Narwhals frames), so it needs no plugin API change and runs on polars, pandas and DuckDB, and on Spark, where the frame stays lazy and only the grouped rows reach the driver; the in-memory test engine holds rows rather than frames, and a reconcile there reports PLQ302. The parent unit is ordered before the child like a relationships parent, and PLP415 and PLR201 and PLR203 apply to it the same way. `reconcile` is dropped from a data check's dump while unset.

### Source freshness

A source table takes `freshness: {column, max_age}`, the same shape as the `freshness` expectation. `pipeloom sources freshness` reads each source that declares it, takes the newest value of the column and compares its age with `max_age` using the same judge as the expectation. Exit 0 when all are fresh. A stale source (or an empty column) reports PLQ340 and a source that cannot be read reports PLX140; both exit 1. The block is not part of the plan, so plan hashes are unchanged.

## Consequences

- No manifest, plan hash or plugin API change; artifacts gain optional keys.
- Each history check costs up to `window` unit-record reads per run.
- The ODCS export (ADR-0074) reports history checks and reconcile as PLQ356, since ODCS has no mapping for them.
- Deferred to the rest of 1.6: `--skip-unchanged` (ADR-0058) and schema contracts (ADR-0059).
