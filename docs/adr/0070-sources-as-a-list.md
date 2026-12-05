# ADR-0070: Sources as a list of named groups

Architecture: [Section 4, Configuration](../architecture.md#4-configuration). Amends [ADR-0050](0050-python-first-authoring.md) point 4.

## Context

- Since 0.9, `sources` in `pipeloom.yml` maps a group name to a group, and `tables` maps a table name to a table entry or null (ADR-0050 point 4). `targets.<t>.sources.<group>` deep-merges over a group.
- Properties files describe models as a list of entries with `name` (ADR-0050 point 6). The author decided that from 1.4 sources take the same shape, the one most users know from dbt source files.
- `config_version: 1` is stable through 1.x. Rejecting a configuration that was valid is breaking, and a deprecated item keeps working until the next major, after at least one minor that warned (ADR-0016 amendment 1.0). The prefix PLV is reserved for deprecation warnings and has no code yet.
- What identifies a source is not the YAML shape: its unique id `source.<project>.<group>.<table>`, its name `group.table`, and the `PlanSource` fields in the manifest (no JSON pointer). The same holds for dataset names ([ADR-0055](0055-canonical-dataset-identity.md)).

## Options

- **Keep the mapping form.** No work, but sources stay the only named entries written as a mapping beside list-shaped properties.
- **List form only in 1.4.** Rejected: it breaks every 1.x project.
- **List form documented, mapping form read with a PLV warning until 2.0.** Chosen.
- **Both forms documented and accepted forever.** Rejected: two forms to teach, and no end date.
- **JSON Schema.**
  - List form only. Rejected: editors would flag valid 1.x files as errors.
  - Both branches, with the mapping branch marked deprecated. Chosen.
- **Internal model.**
  - New list-native models through bind and resolve. More code touched, for no gain.
  - Normalize the list form to the existing name-keyed `SourceGroupConfig` and `SourceTableConfig`, with a map of JSON pointers. Chosen.
- **Migration.** A one-shot `pipeloom` rewrite, or a guide only (chosen, see point 9).

## Decision

1. **List form.** `sources` is a list of groups.
   - A group has `name`, `description`, `format`, `location`, `schema`, `options`, `tags`, `meta` and `tables`.
   - `tables` is a list of tables. A table has `name` and the keys of today's table entry: `description`, `location` or `table`, `schema`, `format`, `options`, `tags`, `meta`.
   - The mapping entry `orders:` (null) becomes `- name: orders`.
   - Merge rules, PLS108 and the qualification and joining rules do not change.

   ```yaml
   sources:
     - name: tpch
       format: parquet
       location: ${var:tpch_dir}
       tables:
         - name: orders
           location: orders.parquet
         - name: customer
   targets:
     prod:
       sources:
         - name: tpch
           format: table
           location: null
           schema: samples.tpch
           tables:
             - name: orders
               location: null
   ```

2. **Where each form is read.**
   - The top-level `sources` and `targets.<t>.sources` each accept either form, so a top-level list with a target mapping, or the reverse, is valid.
   - Inside one block the form is uniform: a group of the list form has a list `tables`. Anything else is the usual L1 type error, because it was never valid.
   - A target override in list form merges over the base by group name, then by table name, with today's deep merge. An explicit null removes a key, and a group or table the base lacks is added, as today.

3. **Duplicates.** In the list form, a group name repeated in one block, or a table name repeated in one group, is PLS109 (L1 E). It is located at the second entry's `name`, and the message gives the line of the first. The same table name in two groups is valid; binding it by bare name is still PLR210. In the mapping form, a duplicate key stays PLY002.

4. **Normalization.**
   - `ProjectConfig.sources` and `TargetConfig.sources` become a union discriminated by the Python type, list or dict, through a callable discriminator, so a malformed block reports the errors of its own branch only.
   - The list branch is validated by two new models. `SourceGroup` is the group keys plus `name` and a list of `SourceTable`. `SourceTable` is `SourceTableConfig` plus `name`. Their shared keys come from one base class with `SourceGroupConfig`, so the two forms cannot drift.
   - After validation, one function turns either form into `dict[str, SourceGroupConfig]` in file order, plus the JSON pointer of each group and table. `_bind_sources` and resolve work on that and are otherwise unchanged.
   - Pointers follow the form written: `/sources/0/tables/1/location` in a list, `/sources/tpch/tables/orders/location` in a mapping.
   - `from_validation_error` drops the union's tag segment from the location.

5. **Identity and hashes.**
   - Source ids, `group.table` names, `InputConfig.source`, `PlanSource` fields, source order, dataset names and Airflow asset URIs do not change.
   - An equivalent project has the same manifest bytes, plan hash, 1.0 checksums and split checksums in either form. A source enters `upstream` by id only.
   - A test compiles every example and fixture in both forms and compares the stable manifests. The 1.0 dataset-name golden must still pass.

6. **Deprecation.**
   - Each mapping-form block emits PLV001 (Deprecations, W), "The mapping form of sources is deprecated", once per block, at its `sources` key.
   - The message says that 2.0 removes the mapping form, and the hint links the migration guide.
   - This adds the layer "Deprecations" and the `PLV` prefix to the catalog.
   - The stability page gets the row "`sources` as a mapping | 1.4 | a list of groups with `name` | 2.0", and the CHANGELOG lists it under Deprecated.
   - A warning never fails a command.

7. **JSON Schema.**
   - `schema export` writes `oneOf` with the list branch first. The mapping branch has `"deprecated": true` (an annotation of draft 2020-12, the dialect the export uses) and a description that names the replacement.
   - Editors keep accepting 1.x files, and completion shows the list form.
   - 2.0 removes the mapping branch.

8. **Writers.** `init` templates, `demo`, the examples, the docs (architecture section 4, the quickstart, guides and the Spark plugin page) and the reference fixture `tests/fixtures/shop` all use the list form. One case project keeps the mapping form for PLV001 and the equivalence test.

9. **Migration.** pipeloom offers no rewrite command. The reasons:
   - The YAML loader is PyYAML ([ADR-0019](0019-yaml-dialect.md)), which cannot write a file back with its comments, anchors and `${...}` text intact. A safe rewrite needs a round-trip YAML library, a new dependency for a one-off change.
   - The edit is mechanical and short: each key becomes `- name: key`.
   - ADR-0050 set the precedent: a guide, no `migrate` command.

   `docs/guide/migrate-1.x.md` gains a before-and-after section.

## Consequences

- One documented shape for named entries in YAML. Sources in properties files, rejected today, could later reuse it.
- Two forms are read until 2.0, behind one normalization function.
- Diagnostics in a list-form project point at list indexes. Their text names the group and table.
- 2.0 deletes the mapping branch, its models and PLV001's emitter. PLV001 keeps its catalog entry, because codes are never reused.

## Amendment (decision 133, before release): `enabled` and override locations

- **`enabled`.** Groups and tables gain `enabled` (bool, default true) in both forms. `enabled: false` at the top level leaves the group or table out for every target; in `targets.<t>.sources` it leaves it out for that target only. Overrides merge as in point 2 and the merged value wins, so a target may set `enabled: true` again on what the top level switched off. A disabled group drops all its tables. Point 2 gains this rule.
- **Bare names count disabled tables** (decision 135). A parameter, an `inputs=` bare name, `ctx.read("t")`, or a one-part name in `ctx.spark.table` or a literal `ctx.spark.sql` (bound at compile time by the same rules, ADR-0069) that matches tables in several groups is PLR210 in every target, even where some of them are disabled; it never binds silently to the one left enabled. An explicit `source("g", "t")` binds as usual, and naming a disabled table that way is PLR203.
- **The null entry.** In a mapping-form target block, `orders:` with a null value removes the table, as before. Its list-form equivalent is `- name: orders` with `enabled: false`; an entry with no keys merges nothing. The migration guide shows this mapping.
- **Locations.** A list-form target override that fails validation after the merge (PLS101, PLS108) points at the entry written, `/targets/<t>/sources/<i>/tables/<j>/<key>`.

## Status

Accepted

## Date

2026-11-29
