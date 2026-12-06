# ADR-0060: Column lineage from the manifest

Architecture: [Section 6, The plan](../architecture.md). Builds on [ADR-0052](0052-split-checksums-and-change-categories.md) (fields outside the plan hash) and [ADR-0069](0069-ctx-read.md) (literal reads). It is the first item of the 1.7 milestone.

## Context

- People ask which input columns feed an output column, and the OpenLineage sink (item 2 of 1.7) needs the same answer.
- Models are Python functions. Only a function that returns one literal `ctx.sql("...")` query has SQL the compiler can read; frame code is opaque.
- sqlglot reads the SQL. Its lineage misses indirect dependencies (a filter, a join, a group, a window decide which rows exist but feed no column), and its public API moved between 26 and 30 (renamed scope attributes, a new `Expr` base class). Lineage must not overstate what it knows.
- The plan hash must not move: a 1.6 project keeps its hash after the upgrade (ADR-0052, stability policy).

## Options

- **Reuse `sqlglot.lineage.lineage`.** One call per column, no indirect pass, and it raises on a column it cannot qualify. Rejected.
- **Walk sqlglot's scopes ourselves.** Chosen: one mechanism gives direct and indirect inputs, works through CTEs, derived tables, unions and correlated subqueries, and reports what it could not resolve.
- **Where the field lives.** In the plan hash: rejected, a sqlglot upgrade would change every hash. Outside it, like `checksums` and `sql`: chosen.
- **When it is computed.** In every compile: rejected, `run` and `plan` never read it. Computed by `pipeloom compile` (on by default, `--no-lineage` turns it off), by `pipeloom lineage`, and by `Project.compile(lineage=True)`. Other callers get none.
- **Frame models.** No lineage in 1.7. Their node has no `column_lineage`.

## Decision

1. **Field.** `nodes[].column_lineage`, optional, never in the plan hash (added to the unhashed node fields next to `checksums` and `sql`). Absent when the model has no literal `ctx.sql` query or sqlglot is missing. It maps each output column to:

   ```json
   {"complete": true,
    "inputs": [{"input": "orders", "node": "source.shop.raw.orders", "column": "amount",
                "kind": "DIRECT", "subtype": "AGGREGATION"}]}
   ```

   `input` is the table name in the SQL. `node` is the unique id of the model or source bound to that alias; it is absent for a table that is not an input. Direct subtypes follow OpenLineage: IDENTITY (a bare column), AGGREGATION (inside an aggregate), TRANSFORMATION (anything else); through a derived table or CTE the strongest one wins. An optional `reason` says why a column is incomplete.
2. **Indirect pass.** Columns in WHERE, HAVING and QUALIFY (subtype FILTER), ON and USING (JOIN), GROUP BY (GROUP_BY) and the PARTITION BY and ORDER BY of a window (WINDOW) are INDIRECT inputs. They shape the rows of the whole result, so they are listed on every output column, as OpenLineage does. A subquery in a predicate adds the columns it selects. ORDER BY of the query is not recorded.
3. **Completeness.** A column is complete when every column it reads resolved to an input table. It is incomplete for a star without known input columns (the column is named `*`, with the table's `*` as its input), an unqualified column that sqlglot cannot place, or an indirect column that cannot be placed (every column is then incomplete). A query that cannot be parsed, is not a query, or is not the one literal query the function returns gives one incomplete column named `*` with a `reason`. A function that runs more than one query, or does anything with the result, is not analysed. Compile never fails for lineage and exits 0; any exception becomes an incomplete record.
4. **Schema.** Input columns come from the contract (`columns`) of an input model. A source has no columns, so an unqualified column over a join of sources is incomplete until qualified in the SQL. With one source in a scope an unqualified column is taken to belong to it; that is a guess when the column is really an outer query's (correlated) and is the one place the result can be wrong while marked complete.
5. **Cache.** `<project>/.pipeloom/cache/lineage.json`, keyed by the sha256 of the SQL, the dialect and the schema hash (column names only). The file records the sqlglot version and is dropped when it changes. A corrupt or unwritable file is ignored. Entries use table names, so a change of bindings needs no new entry.
6. **Dialect.** The call's `dialect=`, then the model's `sql_dialect`, then the engine's, as at run time. Names follow sqlglot's normalization for that dialect (lower case by default), and tables match inputs ignoring case.
7. **CLI.** `pipeloom lineage --column MODEL.COLUMN [--indirect]` prints the direct inputs followed upstream through every model that has lineage, one indent per hop, with incomplete columns marked. Exit 2 for an unknown model, column, or a model without lineage.
8. **sqlglot range.** The extra and the dev group pin `sqlglot>=26,<31`: a major version is a bound, a minor is not. The scope API is read through one helper that accepts both names for the set-operation scopes. Golden lineage tests over the TPC-H queries (`tests/lineage`) run in the normal suite. A weekly workflow, `sqlglot-latest`, installs the newest sqlglot, ignoring the range, and runs those tests plus the manifest lineage tests; its failure is the signal to widen the range or fix the walker. It is not a required check.
9. **Performance.** `tests/perf` adds `lineage_cold` and `lineage_warm` (1,000 models, empty and warm cache) to the budget of ADR-0050. Plain `compile` without lineage is as fast as before.

## Consequences

- A manifest from 1.7 has a field older readers ignore; a plan read back keeps it. The plan hash and the checksums equal 1.6's.
- OpenLineage can build its column-lineage facet from this field without parsing SQL again.
- Frame models, sources with columns, and a multi-query function stay unknown until a later release.
- Names are not read from the engine: a star over an input without a contract stays incomplete.

## Status

Accepted

## Date

2026-12-06
