# Choosing an engine

An engine is the plugin that executes a model's frames and SQL and writes its tables. The project does not change when you change engine: the models, the YAML and the tests stay the same, and the target names which engine runs them. Pick one by where the data lives and how big it is. Each engine has its own page under Integrations; this page helps you choose between them.

## A short decision path

1. Do you run on Databricks or a Spark cluster, or does the data not fit on one machine? Use [Spark](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/spark/index.md), with the `unity` catalog on Databricks.
1. Is it one machine, and do you think in SQL? Use [DuckDB](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/duckdb/index.md).
1. One machine, and you prefer a DataFrame API with lazy evaluation? Use [polars](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/polars/index.md).
1. Existing code already uses pandas, or a library you need only takes a pandas frame? Use [pandas](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/pandas/index.md).

If you are unsure, start on DuckDB. It needs no setup, the file it writes is easy to inspect, and models written as `ctx.sql` or as [portable models](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/portable-models/index.md) move to another engine later.

## What each engine is

| Engine | Models see         | Tables are                | Install                                                   | Best for                                                 |
| ------ | ------------------ | ------------------------- | --------------------------------------------------------- | -------------------------------------------------------- |
| DuckDB | Relations, lazy    | A DuckDB database file    | `pipeloom[duckdb]`                                        | Local work, CI, small to mid-size data, SQL-first models |
| polars | `LazyFrame`, lazy  | Part files in a directory | `pipeloom[polars]`                                        | Local or single-node pipelines in Python                 |
| pandas | `DataFrame`, eager | Part files in a directory | `pipeloom[pandas]`                                        | Small data and existing pandas code                      |
| Spark  | `DataFrame`, lazy  | Delta tables              | `pipeloom[spark]` locally, `pipeloom-spark` on Databricks | Clusters, Databricks, large data                         |

The generated [engine capabilities](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/reference/engine-capabilities/index.md) page has the full matrix for the engines installed in the docs build.

## Where they differ

- **Views.** DuckDB, polars and Spark (on `spark_catalog`) support the `view` materialization. pandas rejects it with PLC507.
- **`scd2`.** Every engine supports it, along with `append`, `overwrite`, `merge` and `replace_partitions`. See [write strategies](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/write-strategies/index.md) for what each strategy needs.
- **SQL.** DuckDB, polars and Spark run `ctx.sql`. pandas runs it only with the `sql` extra, which executes the query in DuckDB. Without it a model that calls `ctx.sql` fails.
- **Cancel.** DuckDB and Spark stop a running unit on Ctrl+C or a timeout; polars and pandas cannot interrupt a unit in flight. See [Retries, timeouts and cancellation](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/retries-and-cancellation/index.md).
- **Catalogs.** polars and pandas need the `filesystem` catalog, DuckDB needs the `duckdb` catalog, and Spark takes `delta_path`, `spark_catalog` or `unity`. A target names its catalog next to its engine.
- **Concurrency.** DuckDB writes one database file from one process, so units run on threads. Do not point two targets or two runs at one file.
- **Row counts.** pandas reports rows read because its frames are eager; polars and Spark do not.

## State store

The state store holds watermarks, run history and the run lock. Pair it with the engine:

| Where you run                                             | State store                      |
| --------------------------------------------------------- | -------------------------------- |
| One machine, one process at a time                        | `json` or `sqlite`               |
| One unit per process on one machine (`boundary: task`)    | `json` (`sqlite` is PLC503)      |
| Several machines or an orchestrator (Airflow, Databricks) | The Spark plugin's `table` store |

The only shared store is the `table` store that comes with the Spark plugin, which keeps state in a Delta table. The `json` and `sqlite` stores are for one machine.

## Develop on one engine, ship on another

The usual pattern is DuckDB or polars for development and tests, Spark in production. It works when the models are written to be portable:

- Write SQL models in a dialect the other engine accepts, or declare `sql_dialect` and install the `sqlglot` extra so pipeloom translates it.
- For Python models, set `frame_api="narwhals"` and follow the [portable models](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/portable-models/index.md) checklist, mainly: name an order for every order-dependent operation, and never rely on row order.
- Cast types in the model. CSV readers infer types differently, so a date column can be a string on one engine and a date on another. A [contract](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/quality/#model-contracts) catches the difference early.
- Declare targets for each engine in one `pipeloom.yml`, and select one with `--target`.

```
targets:
  dev:
    engine:
      kind: duckdb
    catalog:
      kind: duckdb
      path: target/warehouse.duckdb
    state:
      kind: json
      path: .pipeloom/state
  prod:
    engine:
      kind: spark
    catalog:
      kind: unity
      catalog: main
    state:
      kind: table
      table: ops._pipeloom_state
```

Run the same tests on both. The repository's conformance kit holds every engine to the same behavior; if you [write an engine](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/plugins/writing-an-engine/index.md) you run it against the same suite. For a production move from dev to prod see the [production checklist](https://emanuel-luis.github.io/pipeloom/latest/1.6.0/guide/production/index.md).
