# Tutorial: a bronze, silver and gold project

This tutorial builds a small project from raw CSV to three layers of tables on DuckDB. You will run it, add an incremental model, make a quality check fail and fix it, test the logic, and rebuild only what you changed. Every command was run as shown. Output is trimmed to the lines that matter, and run ids and timings will differ on your machine.

You need Python 3.11 or newer. DuckDB runs in process, so there is nothing else to install or start.

## 1. Install and create the project

```
$ pip install "pipeloom[duckdb]"
$ pipeloom init shop --no-input --engine duckdb
Created project 'shop' (duckdb) in shop
Next steps:
  cd shop
  pipeloom validate
  pipeloom run
$ cd shop
```

`init` wrote a working project. These are the files you will touch:

| Path                            | What it holds                                                                        |
| ------------------------------- | ------------------------------------------------------------------------------------ |
| `pipeloom.yml`                  | The project: sources, a `models:` tree with settings per layer, and the `dev` target |
| `data/orders.csv`               | Six sample orders                                                                    |
| `models/bronze/bronze.py`       | `orders`: the raw table, as it arrives                                               |
| `models/silver/silver.py`       | `orders_clean`: typed rows with a positive amount, plus two expectations             |
| `models/gold/gold.py`           | `revenue_by_customer`: orders and revenue per customer                               |
| `models/silver/_properties.yml` | A description and one unit test for `orders_clean`                                   |

It also wrote `AGENTS.md` and a few skills for coding agents; see [Working with coding agents](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/running/#working-with-coding-agents). The command is explained in [pipeloom init](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/cli/#pipeloom-init).

Open `models/silver/silver.py`. A model is a function marked with `@model`. Its parameters are its inputs: `orders` binds to the bronze model of that name, and `ctx.sql` runs a query over it.

```
@model(
    expectations=[
        Expectation(name="order_id_present", check=not_null("order_id"), on_violation="fail"),
        Expectation(name="order_id_unique", check=unique("order_id"), on_violation="fail"),
    ],
)
def orders_clean(ctx: ModelContext, orders):
    return ctx.sql("""
        select
          cast(order_id as bigint) as order_id,
          ...
        from orders
        where amount > 0
    """)
```

The project settings give each folder a schema and a tag, so the three models land in the schemas `bronze`, `silver` and `gold`.

## 2. Check the project and its graph

```
$ pipeloom validate
Project 'shop' is valid.
$ pipeloom graph
orders
orders_clean <- orders
revenue_by_customer <- orders_clean
```

`validate` runs every check that needs no data: YAML syntax, the model graph, and whether your engine supports what the models ask for. A finding has a code such as `PLM204`, and `pipeloom explain PLM204` says what it means. See [Error codes](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/errors/index.md).

## 3. Run it

```
$ pipeloom run
run 20261210T130128Z-5d143c | engine duckdb 2.0.1
plan: 3 units (3 table) | selected 3 | workers 4 | executor thread
1/3 OK     orders ................. table/overwrite        6 rows
2/3 OK     orders_clean ........... table/overwrite        5 rows
3/3 OK     revenue_by_customer .... table/overwrite        3 rows
finished in 0.69s | OK 3 | rows written 14
```

The silver table has five rows because the sixth order has an amount of zero. Read the gold table with any DuckDB client. This script does it from Python:

```
import duckdb

con = duckdb.connect("target/warehouse.duckdb", read_only=True)
for row in con.sql("select * from gold.revenue_by_customer order by customer_id").fetchall():
    print(row)
```

```
(10, 2, 37.5)
(11, 2, 60.15)
(12, 1, 8.75)
```

`target/` now holds `manifest.json` (the plan), `run_results.json` (one row per model with status, rows and timing) and a folder per run under `runs/`. [Run artifacts](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/artifacts/index.md) describes each file. `pipeloom runs ls` lists the runs and `pipeloom runs show RUN_ID` shows one.

## 4. Add an incremental model

An incremental model processes only the rows that are new since its last run. Create `models/gold/large_orders.py`:

```
from pipeloom import ModelContext, model


@model(
    materialized="incremental",
    incremental={"input": "orders_clean", "column": "order_id"},
    write={"strategy": "append"},
)
def large_orders(ctx: ModelContext, orders_clean):
    return ctx.sql("select order_id, customer_id, amount from orders_clean where amount >= 20")
```

pipeloom keeps the largest `order_id` it has seen as a watermark and filters the input with it. The watermark is saved only after the write succeeds, so a failed run never skips rows. Run the project, then add two orders and run again:

```
$ pipeloom run
3/4 OK     large_orders ........... incremental/append       2 rows
$ printf '7,13,2026-03-12,31.00\n8,10,2026-03-15,5.00\n' >> data/orders.csv
$ pipeloom run
3/4 OK     large_orders ........... incremental/append       1 rows
```

The second run wrote one row, order 7. Order 8 is below the 20 threshold, and orders 1 to 5 were already processed. Run it a third time and `large_orders` writes 0 rows. The other models rebuild fully each run, because they are plain tables. The [Incremental models](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/incremental/index.md) guide covers lookback windows, interval models and backfills. For upserts use the `merge` strategy; see [Merge, replace_partitions, scd2 and schema changes](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/write-strategies/index.md).

## 5. Let a quality check fail

The silver model declares that `order_id` is unique, with `on_violation: fail`. Add a duplicate and run:

```
$ printf '7,14,2026-03-20,12.00\n' >> data/orders.csv
$ pipeloom run
1/4 OK     orders ................. table/overwrite        9 rows
2/4 FAIL   orders_clean ........... PLQ301 ValueError
3/4 SKIP   large_orders ........... upstream orders_clean failed
4/4 SKIP   revenue_by_customer .... upstream orders_clean failed
         orders_clean  PLQ301 model 'orders_clean' failed expectation(s): order_id_unique
                       hint: fix the data, or relax on_violation or quality.max_drop_ratio
```

The run exits 1, and nothing downstream of the failed check ran, so the gold table still holds the last good data. Remove the last line of `data/orders.csv` and run the project again. Use `pipeloom retry --from RUN_ID` when the cause was outside the data, such as a lost connection: it reruns only what failed or was skipped, and does not rebuild bronze. The data here changed upstream of the failure, so a full `run` is the right fix. A check can also `warn` or `drop` rows to a quarantine table; see [Data quality](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/quality/index.md).

## 6. Test the logic and the result

The sample project has a unit test in `models/silver/_properties.yml`: given two input rows, it expects one output row.

```
$ pipeloom test
PASS   orders_clean: drops_zero_amounts
unit tests: 1 passed, 0 failed
```

Unit tests run a model on rows you write, so they need no real data. Data tests check the table after it is written. Create `models/gold/_properties.yml`:

```
models:
  - name: revenue_by_customer
    data_tests:
      - name: customer_unique
        check:
          unique:
            - customer_id
      - name: revenue_present
        check:
          not_null:
            - revenue
  - name: large_orders
    data_tests:
      - name: order_exists
        check:
          relationships:
            column: order_id
            to:
              ref: orders_clean
            field: order_id
```

`pipeloom build` runs the unit tests first, stops if one fails, then runs the models with their data tests:

```
$ pipeloom build
PASS   orders_clean: drops_zero_amounts
unit tests: 1 passed, 0 failed
plan: 4 units (1 incremental, 3 table) | selected 4 | workers 4 | executor thread
4/4 OK     large_orders ........... incremental/append       0 rows
finished in 1.17s | OK 4 | rows written 19
```

A failing data test fails its unit and skips what depends on it. See [Testing models](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/testing/index.md).

## 7. Review a change before you run it

Freeze the current plan as a reference:

```
$ pipeloom compile --stable
target/manifest.json
```

Then change a model. Add a column to `revenue_by_customer` in `models/gold/gold.py`:

```
round(sum(amount), 2) as revenue,
max(order_date) as last_order_date
```

Compare the changed project with the reference:

```
$ pipeloom plan --diff --state target
model                category  parts  reason
revenue_by_customer  breaking  code   a column was added to a DISTINCT or aggregate query
```

By default `plan` exits 1 on a breaking change, which makes it a CI gate; pass `--fail-on none` to get the report only. Now build only what changed and what depends on it:

```
$ pipeloom run --select "state:modified+" --state target
revenue_by_customer: schema changed on gold.revenue_by_customer (policy fail, replaced): +last_order_date date
1/1 OK     revenue_by_customer .... table/overwrite        4 rows
```

A table that is rebuilt from scratch takes the new schema. A table that is appended to or merged into fails with PLM202 until you pick a policy; see [the cookbook](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/cookbook/#add-a-column-to-an-existing-table).

## 8. Look at the docs site

```
$ pipeloom docs generate
target/docs/index.html
```

The command writes one HTML file with the lineage graph, every model and the result of the last run. See [Docs site](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/docs-site/index.md).

## Where to go next

- Swap the engine. The models here are SQL, so setting the target to `engine.kind: polars` with a `filesystem` catalog (`root: target/warehouse`) runs the same project on polars. See [Choosing an engine](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/choosing-an-engine/index.md).
- Run it on a schedule under [Airflow](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/airflow/index.md), [Databricks Jobs](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/databricks/index.md) or [Dagster](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/dagster/index.md), or from CI with the [GitHub Actions recipe](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/recipe-github-actions/index.md).
- Before you ship, read the [production checklist](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/production/index.md).
- Short answers to common tasks are in the [cookbook](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/cookbook/index.md).
- To understand the pieces, read [Concepts](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/concepts/index.md) and the [architecture overview](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/architecture/index.md).
