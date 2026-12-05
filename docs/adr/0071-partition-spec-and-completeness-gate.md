# ADR-0071: Partition spec and the completeness gate

Architecture: [Section 9, Write strategies and idempotency](../architecture.md)

Builds on [ADR-0054](0054-interval-incrementals.md) (windows, ledger) and [ADR-0056](0056-run-outcome-fields.md) (skip reasons). The 1.5 roadmap named ADR-0056 for this item; the work is large enough for its own record, so it takes the next free number outside the range the roadmap reserves.

## Context

The 1.5 items that follow (Airflow partitioned assets, Databricks window parameters, Dagster time partitions) all need the same three things from the core: a name for each window that an orchestrator can use as a partition key, a way to learn that name from the artifacts, and a rule for a unit whose upstream has not produced the window yet. Without them each orchestrator plugin would invent its own key format and its own skip behavior.

## Options

- **Derive keys from the interval id.** The id is `<start>_<end>` as compact UTC text. It is stable, but unreadable as an asset key and not what Airflow or Dagster show (`2026-11-01`). Rejected as the key; it stays the idempotency name.
- **A free-form key template with a general parser.** Flexible, but a template that does not name one window (no day in a day grain) silently maps two windows to one key. Rejected for a small token set that is checked against the grain.
- **A new run or unit status for an incomplete upstream.** Breaks `/1` readers (stability policy). Rejected: a skip reason is an open string.
- **Make the gate a scheduler feature.** The scheduler knows units, not windows. The runner already loads ledgers, so the gate lives there and only reports its outcome.

## Decision

**Partition spec.** An interval model has a spec: its grain and a key format. The format is `incremental.interval.partition_format`, optional, with tokens `%Y`, `%m`, `%d`, `%H` and `%%` and literal text. Defaults: hour `%Y-%m-%dT%H`, day `%Y-%m-%d`, week `%Y-%m-%d` (the Monday that starts the week), month `%Y-%m`, year `%Y`. Every token the grain needs appears exactly once and none finer does, so a key names exactly one window. A key is read back through an anchored regex (`\A...\Z`) built from the format, then checked to be a real window start (a week key must be a Monday). Keys are UTC, like the windows. `PartitionSpec` in `pipeloom.config.partitions` has `key(start)` and `window_start(key)`; it is pure, so orchestrator plugins can use it without importing the runtime.

**Validation.** L4 reports the new code PLP418 for an invalid format, listing each problem. Nothing else changes in validation. `partition_format` is dropped from dumps while unset, so checksums and plan hashes of 1.4 projects hold.

**Artifacts.** The run_results row of an interval unit gains the optional `partition_keys`: the keys of the windows the unit was asked to run, first to last. Each entry of `intervals` gains `partition_key`. The events `unit.succeeded`, `unit.failed` and `unit.skipped` gain the same optional `partition_keys`, left out of `data` while unset and optional in the schema, so frozen 1.0 documents still validate and no event of a non-interval unit changes. The OpenLineage sink adds a custom run facet `pipeloom_partitions` with the keys to the COMPLETE and FAIL events of a unit that has them. A unit that settled `up_to_date` has an empty list.

**Completeness gate.** Before a unit runs its first window, `completeness(window, now, upstreams)` answers `(satisfied, unreachable, reason)` for each window it would run. The upstreams are the interval models the unit reads directly (ephemeral inputs resolved, as in the unit graph). A window is satisfied when each upstream ledger covers it up to the run start, the same test the ledger uses for the unit's own windows. It is unreachable when the window starts before the first window of an upstream, which no run of that upstream can fill; the reason says so and suggests moving a `begin`. Otherwise a gap is reachable: the upstream may still run. The gate is all or nothing: when any window is not satisfied, the unit runs none of them and settles `skipped` with `skip_reason: upstream_incomplete`, a warning with the reason, and the `partition_keys` it was asked to run. Non-interval upstreams are not gated.

**Scheduler.** A unit may now settle `skipped` itself (state transition RUNNING to SKIPPED). `upstream_incomplete` skips its descendants with the same reason, since their input is not there either. `up_to_date` releases its children like a success: the data is as current as it will get, and each child decides for its own windows. Neither reason fails the run (ADR-0056 class rule), and `pipeloom retry` selects skipped units. The skipped row of a descendant carries no `failed_upstream`, which stays for `upstream_failed` rows.

**`up_to_date`.** An interval unit whose ledger already covers every window settles `skipped` with `up_to_date` after its data tests passed (a failing test still fails it). Before 1.5 it reported `succeeded` with zero rows. A `--mark-done` backfill still reports `succeeded`. The orchestrator signal for `up_to_date` is a documented no-op in the core: pipeloom has no orchestrator-facing signal of its own, and the row and the `unit.skipped` event carry the reason and the keys. Orchestrator plugins decide what to emit; the Airflow work of this milestone emits the asset event for the key even for an `up_to_date` unit, so a downstream partition is not stuck.

## Consequences

- One key per window, spelled the same in artifacts, events, lineage and (later) in Airflow, Databricks and Dagster.
- A unit that reported `succeeded` with zero rows now reports `skipped`. Readers that follow the class rule treat it as non-failing; a reader that counted only succeeded units will see fewer. The changelog lists it under Changed.
- A downstream whose `begin` is earlier than its upstream's never runs those windows. This is deliberate: it cannot see the upstream data it joins. Moving a `begin` fixes it.
- Gating is by ledger, so it needs the same state store as the interval run, and a deferred upstream (`--defer`) is judged by this run's state.
- Left for the next 1.5 items: renderers that pass a key, Airflow partitioned assets, Dagster partitions, and a per-window (rather than all or nothing) gate if it is needed.

Provenance: designed from this project's own windows and ledger and public descriptions of partitioned assets in orchestrators; no code was copied.

## Status

Accepted

## Date

2026-12-05
