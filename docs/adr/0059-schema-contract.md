# ADR-0059: schema_contract

Architecture: [Section 8, Writes](../architecture.md)

Builds on [ADR-0056](0056-run-outcome-fields.md) (run_results fields). It is the schema item of the 1.6 milestone. It supersedes the policy table of `on_schema_change` without removing it.

## Context

`write.on_schema_change` is one word (`fail`, `ignore`, `append_new_columns`, `sync_all_columns`) that bundles three separate questions: what to do with a new column, with a type change and with a removed column. A team that wants new columns to flow but type changes to fail has to pick the policy that is closest. CI has no way to say "no schema change at all" without editing every model.

## Options

- **Keep the four policies and add a fifth.** Every new combination needs a name. Rejected.
- **A contract per kind of change.** Chosen.
- **`quarantine_row` mode.** The roadmap lists it. It needs a place to put rows and a rule for rows that fail a cast, which is a data-quality feature, not a schema one. Deferred; the modes here are `evolve`, `fail` and `drop_value`.

## Decision

**Config.** `write.schema_contract` is optional (default None) with three keys, each optional and `evolve` when unset:

- `new_table`: `evolve` or `fail`. `fail` rejects the first build of a table.
- `new_column`: `evolve`, `fail` or `drop_value`. `fail` also rejects a removed column. `drop_value` drops the new column and keeps the target's shape.
- `type_change`: `evolve`, `fail` or `drop_value`. `evolve` accepts only a lossless widening; `drop_value` casts the batch column to the target's type.

`schema_contract` wins over `on_schema_change` when both are set. The four legacy policies map onto a contract (`LEGACY` in `runtime/schema_policy.py`), so one code path decides.

**Deprecation.** A model that sets `on_schema_change` gets the warning PLV050 at validate time. It keeps working through 1.x; a new major may remove it.

**Freeze.** `pipeloom run --schema-contract freeze` turns new columns, removed columns and type changes into failures for every model, whatever it sets. It applies to every strategy, including those that replace the table; a `--full-refresh` run is exempt because it rebuilds the table. The first build of a table is still allowed. `pipeloom retry` carries the flag over from the run it retries. The flag is passed on to child processes and recorded in the `args` of run_results.

**Failures.** A rejected change is PLM202 as before; its message says `schema_contract` when the contract rejected it.

**Records.** Each entry of `schema_changes` in run_results keeps its fields and adds `entity` (`new_column`, `removed_column`, `type_change`, `new_table`) and `mode`.

**Compatibility.** `write.schema_contract` is dropped from the manifest when unset, so manifests of existing projects do not change. The plugin API does not change: the contract is resolved in the core and engines receive the final columns.

## Consequences

- A cell per entity and mode runs on the shared engine suite.
- `quarantine_row` stays on the roadmap until row-level rejection has a design.
- Two ways to say the same thing exist through 1.x; PLV050 points to the new one.
