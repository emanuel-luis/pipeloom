# Cookbook

Short answers to tasks you will meet once a project is running. Each recipe was run against the project from the [tutorial](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/tutorial/index.md), on DuckDB. They link to the guide that explains the setting in full.

## Run part of the project

Select models by name, tag, folder or graph position. A `+` after a name adds everything downstream, and before a name adds everything upstream:

```
$ pipeloom run --select large_orders        # one model
$ pipeloom run --select "orders_clean+"     # it and everything that reads it
$ pipeloom run --select tag:gold            # every model tagged gold
$ pipeloom run --exclude large_orders       # everything except one model
```

`pipeloom ls` takes the same selectors, so you can see what a selection picks before you run it. The full syntax is in [Running a pipeline](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/running/index.md).

## Build only what changed

Keep the manifest of your main branch as a reference, then select the models that differ from it and what depends on them:

```
$ pipeloom compile --stable --out state/manifest.json
$ pipeloom run --select "state:modified+" --state state
```

Add `--defer` and the parents you did not select are read from the reference relation instead of being rebuilt, so a dev run of one model can read production upstreams. `pipeloom ls --state state --why` prints how each listed model differs. See [Selection by state and defer](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/running/#selection-by-state-and-defer).

## Rerun after a failure

```
$ pipeloom retry --from <run_id>
```

This runs the units that failed, were skipped or were cancelled, and keeps what already succeeded. It does not rebuild an upstream that succeeded with bad data: when the fix is in the data, run the affected models again with `--select`. See [Retrying a run](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/running/#retrying-a-run).

## Make a rerun a no-op

Pass a stable run id. Every write carries the token `<run_id>:<unit_id>`, so a unit that already committed under that id is not written twice:

```
$ pipeloom run --run-id nightly-2026-12-10
$ pipeloom run --run-id nightly-2026-12-10   # same rows, same data, near-zero time per unit
```

## Backfill a range

For an interval model, name the range. `--rerun missing` (the default) fills only the windows the ledger does not cover, and `--rerun all` restates the range:

```
@model(
    materialized="incremental",
    incremental={
        "input": "orders_clean",
        "interval": {"event_time": "order_date", "grain": "month", "begin": "2026-01-01"},
    },
    write={"strategy": "append"},
)
def monthly_orders(ctx, orders_clean):
    return ctx.sql("select order_id, customer_id, order_date, amount from orders_clean")
```

```
$ pipeloom backfill --select monthly_orders --start 2026-02-01 --end 2026-03-01 --rerun all
1/1 OK     monthly_orders ......... incremental/append       2 rows
$ pipeloom backfill --select monthly_orders --start 2026-01-01 --end 2026-04-01
1/1 OK     monthly_orders ......... incremental/append       0 rows
```

The first command rebuilt February and wrote its two rows. The second asked for January to March and wrote nothing, because every window was already covered. A window that is rerun replaces its old rows, so a restatement never duplicates. See [Backfilling a range](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/incremental/#backfilling-a-range).

## Add a column to an existing table

A table that is rebuilt from scratch takes any new schema. A table that is appended to or merged into refuses the change by default:

```
large_orders: schema changed on gold.large_orders (policy fail, rejected): +order_date date
1/1 FAIL   large_orders ........... PLM202
```

Choose a policy for the model. `append_new_columns` adds the column and keeps old rows null in it:

```
@model(
    materialized="incremental",
    incremental={"input": "orders_clean", "column": "order_id"},
    write={"strategy": "append", "on_schema_change": "append_new_columns"},
)
```

```
large_orders: schema changed on gold.large_orders (policy append_new_columns, applied): +order_date date
```

The other policies are `ignore` and `sync_all_columns`. Their rules, including which type changes are accepted, are in [Schema changes](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/write-strategies/#schema-changes).

## Point the project at other data

A value that changes between environments goes in `vars`, and `--vars` overrides it for one run. In `pipeloom.yml`:

```
vars:
  data_dir: data
sources:
  - name: raw
    format: csv
    location: ${var:data_dir}
    tables:
      - name: orders
        location: orders.csv
```

```
$ pipeloom run --vars '{"data_dir": "/mnt/exports/2026-12"}'
```

Use `${env:NAME}` to read the process environment instead. Do not use either for a credential.

## Keep a secret out of YAML

A field with a secret-like name, such as the URL of a webhook, takes only a reference. A literal fails validation:

```
$ pipeloom validate
error PLS104 pipeloom.yml:27:19 literal value in secret-like field 'secret_url'
      hint: use ${secret:provider/path} or ${env:NAME}
```

In `pipeloom.yml`:

```
events:
  sinks:
    - kind: webhook
      secret_url: ${secret:env/PIPELOOM_ALERT_URL}
```

The reference resolves when the command runs, never at compile time, so the manifest and the artifacts hold only the reference text. The `file`, `databricks` and `airflow` providers work the same way. See [Alerts with the webhook sink](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/alerts/index.md) and the secrets decision in [ADR-0014](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/adr/0014-secrets-by-reference/index.md).

## Fail on a bad feed, not on one bad row

An expectation with `on_violation: drop` moves bad rows to a quarantine table. Add a ratio so a feed that is mostly bad still fails the run. In the model's properties file, for example `models/orders.yml`:

```
models:
  - name: orders
    config:
      quality:
        max_drop_ratio: 0.1
```

See [Data quality](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/quality/#drops-quarantine-and-the-drop-ratio) for the exact keys and what the run records.

## Find out why a run failed

```
$ pipeloom runs ls
$ pipeloom runs show <run_id>
$ pipeloom explain PLQ301
```

`runs show` prints each unit's status. The run folder `target/runs/<run_id>/` also has one event file with a record per step and one attempt file per try, with the error, hint and file and line of the model. [Error codes](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/errors/index.md) explains every code.

## Look at the plan an orchestrator will see

```
$ pipeloom graph --units --output json
```

The unit graph lists each unit with its command line, edges and retry settings. It is what the [orchestrator protocol](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/orchestrators/index.md) hands to Airflow, Databricks or your own scheduler.
