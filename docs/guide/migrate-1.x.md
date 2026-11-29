# Migrating within 1.x

Every 1.x release keeps 1.0 projects working. This page covers the changes you can opt into, and the deprecated forms to move away from
before 2.0.

## Sources as a list (1.4) {#sources-as-a-list}

Since 1.4 `sources` in `pipeloom.yml` is a list of groups, and `tables` a list of tables, each
with `name` ([ADR-0070](../adr/0070-sources-as-a-list.md)). The 0.9 mapping form still works
through 1.x, and each block of it prints the warning PLV001. 2.0 removes it.

The edit is mechanical: each group key and each table key becomes `- name: key`, and the keys
under it stay where they are. An empty table entry (`orders:`) becomes `- name: orders`. In a
target block a null entry removes the table for that target, so there it becomes
`- name: orders` with `enabled: false` (since 1.4 `enabled` works in both forms, at the top level
for every target or in a target block for that target). A disabled table still counts for bare
names: if `orders` exists in two groups, a parameter `orders` is PLR210 in every target, even
one that disables one of them. Bind it with `source("group", "orders")` instead. Target
blocks change the same way and still merge by group name, then by table name. There is no
rewrite command, because the YAML loader cannot write a file back with its comments, anchors and
`${...}` text intact.

Before:

```yaml
sources:
  tpch:
    format: parquet
    location: ${var:tpch_dir}
    tables:
      orders:
        location: orders.parquet
      customer:
targets:
  prod:
    sources:
      tpch:
        format: table
        location: null
        schema: samples.tpch
        tables:
          orders:
            location: null
```

After:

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

Nothing else changes: source ids, `source("tpch", "orders")`, the manifest, plan hashes and
checksums are the same in both forms, so `state:modified` selects nothing after the edit. A
group name repeated in one block, or a table name repeated in one group, is PLS109 in the list
form. The top-level block and a target block may be migrated one at a time.

## From a watermark model to an interval model (1.3)

A 1.0 incremental model with `incremental.column` reads the rows after the largest value it has
seen. An interval model ([Interval models](incremental.md#interval-models)) runs windows of event
time and keeps a ledger of the windows it has processed. To convert a model without reprocessing
the history it already holds:

1. Find the model's watermark: the `watermark_after` of its row in the `run_results.json` of
   its last run. Say it is `2026-03-14T17:20:00Z`.
2. Change the config: drop `incremental.column` and add `incremental.interval`, with the same
   column as `event_time`, a `grain`, and `begin` set to the first day of your data. The write
   strategy must be `append`.

    ```python
    @model(
        inputs={"raw": source("raw", "events")},
        materialized="incremental",
        incremental={
            "input": "raw",
            "interval": {"event_time": "ts", "grain": "day", "begin": "2025-01-01"},
        },
    )
    def daily_events(ctx, raw):
        return raw
    ```

3. Seed the ledger with the time the table already holds, up to the start of the window that
   holds the watermark:

    ```bash
    pipeloom backfill --select daily_events --mark-done --start 2025-01-01 --end 2026-03-14
    ```

    `--mark-done` runs nothing and records `[start, end)` as given. It is safe to repeat.

4. Run as usual. A backfill over the seeded range reruns zero windows. The next `pipeloom run`
   starts at the first window the ledger does not cover, the one that holds the watermark, plus
   the `lookback` windows just before it. Those windows run in full and replace their rows, so the rows
   the watermark model appended to them are not duplicated.

`--end` can also be the watermark itself. A window the ledger covers only in part is not
covered, so the window that holds the watermark still runs in full. Never set `--end` at or past
the end of that window: whole windows the watermark model never loaded would count as done, and
their rows would come back only with `pipeloom backfill --rerun all` over them.
