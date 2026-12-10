<p align="center">
  <img src="docs/assets/logo.svg" alt="pipeloom" width="96">
</p>

<h1 align="center">pipeloom</h1>

<p align="center">
  Write data models as Python functions. Run them on DuckDB, polars, pandas or Spark,
  locally or from Databricks, Airflow and Dagster, with one event stream.
</p>

<p align="center">
  <a href="https://pypi.org/project/pipeloom/"><img alt="PyPI" src="https://img.shields.io/pypi/v/pipeloom"></a>
  <a href="https://pypi.org/project/pipeloom/"><img alt="Python versions" src="https://img.shields.io/pypi/pyversions/pipeloom"></a>
  <a href="https://github.com/emanuel-luis/pipeloom/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/emanuel-luis/pipeloom/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://emanuel-luis.github.io/pipeloom/latest/"><img alt="Docs" src="https://img.shields.io/badge/docs-latest-blue"></a>
  <a href="LICENSE"><img alt="License" src="https://img.shields.io/pypi/l/pipeloom"></a>
</p>

<p align="center">
  <a href="https://emanuel-luis.github.io/pipeloom/latest/quickstart/">Quickstart</a> ·
  <a href="https://emanuel-luis.github.io/pipeloom/latest/why/">Why pipeloom</a> ·
  <a href="https://emanuel-luis.github.io/pipeloom/latest/">Documentation</a> ·
  <a href="examples/README.md">Examples</a> ·
  <a href="docs/roadmap.md">Roadmap</a>
</p>

Data pipelines are usually written for one engine and one orchestrator, so moving them, testing them on a laptop or
changing the platform means a rewrite. With pipeloom you write each model as a plain Python function and describe the
project in YAML. pipeloom checks everything before it runs, compiles an immutable plan, and runs that plan unchanged
on DuckDB, polars, pandas or Spark, on your machine, as a Databricks job, as an Airflow DAG or as Dagster assets.

Every run writes one event stream and files you can query, so "what ran, what failed, what was quarantined" is a
lookup, with no log search.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/diagrams/how-it-works.dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/diagrams/how-it-works.light.svg">
  <img alt="Python models and YAML are validated, compiled into a plan, run on an engine and a runner, and write tables, run artifacts and events." src="docs/diagrams/how-it-works.light.svg">
</picture>

## Why pipeloom

| The problem | What pipeloom does |
|---|---|
| The pipeline is tied to one engine, so tests on a laptop and production on a cluster are different code. | The same models run on DuckDB, polars, pandas and Spark. `ctx.sql` is translated when the model declares another dialect (needs the sqlglot extra), and [portable models](https://emanuel-luis.github.io/pipeloom/latest/guide/portable-models/) use one frame API everywhere. |
| Mistakes show up halfway through a run. | Layered validation with file and line diagnostics runs first: YAML, schema, references, graph, engine capabilities. |
| Templated SQL is hard to lint, type-check and unit test. | Models are Python. Configuration is YAML with a published JSON Schema. There is no Jinja. |
| Bad rows reach the tables. | Expectations judge each batch before the write and can quarantine rows. Contracts and data tests cover the rest. |
| The orchestrator owns the pipeline's shape. | pipeloom renders a plan to Databricks, Airflow or Dagster and runs without a server of its own. |
| Nobody can tell what a run did. | One typed event stream feeds the console, JSON logs, webhooks and OpenLineage. Artifacts have published schemas. |

## Try it in 30 seconds

One command writes a sample project on DuckDB in a new `pipeloom_demo` folder, tests it, builds it and writes a docs site. Nothing else to install or start.

```console
$ uvx --from "pipeloom[duckdb]" pipeloom demo
```

The project is a few files, shown here trimmed. A model is a function whose parameters are its inputs:

```python
from pipeloom import Expectation, ModelContext, model, row_count


@model(expectations=[Expectation(name="not_empty", check=row_count(min=1), on_violation="fail")])
def revenue_by_customer(ctx: ModelContext, orders_clean):
    return ctx.sql("""
        select customer_id, count(*) as orders, round(sum(amount), 2) as revenue
        from orders_clean
        group by customer_id
    """)
```

```yaml
# pipeloom.yml
config_version: 1
name: shop
sources:
  - name: raw
    format: csv
    location: data
    tables:
      - name: orders
        location: orders.csv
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
```

`uvx` does not put `pipeloom` on your PATH, so run later commands through it from inside the folder:

```console
$ cd pipeloom_demo
$ uvx --from "pipeloom[duckdb]" pipeloom build
PASS   orders_clean: drops_zero_amounts
unit tests: 1 passed, 0 failed
run 20261210T130026Z-d90657 | engine duckdb 2.0.1
plan: 3 units (3 table) | selected 3 | workers 4 | executor thread
1/3 OK     orders ................. table/overwrite        6 rows            0.22s
2/3 OK     orders_clean ........... table/overwrite        5 rows            0.14s
3/3 OK     revenue_by_customer .... table/overwrite        3 rows            0.11s
finished in 0.72s | OK 3 | rows written 14
```

<p align="center">
  <img src="docs/assets/demo.svg" alt="A terminal session: pipeloom validate and pipeloom run on the demo project, three models written." width="760">
</p>

<p align="center"><sub>The recording runs validate and run by hand on the same project. The demo command does the tests and the build for you.</sub></p>

To start your own project, run `pipeloom init my_project`, then `pipeloom validate` and `pipeloom run`. The
[quickstart](https://emanuel-luis.github.io/pipeloom/latest/quickstart/) goes through each step.

## One project, any engine or runner

| Engine | Package | Notes |
|---|---|---|
| DuckDB | `pipeloom-duckdb` | SQL pushdown, a database file as catalog, Delta reads |
| polars | `pipeloom-polars` | Lazy frames, filesystem catalog |
| pandas | `pipeloom-pandas` | `ctx.sql` through DuckDB with the `sql` extra |
| Spark | `pipeloom-spark` | PySpark, Delta and Spark Connect |

| Runner | Package | What you get |
|---|---|---|
| Local CLI | `pipeloom` | `run`, `build`, `test`, `retry`, `backfill` |
| Databricks | `pipeloom-databricks` | One job per pipeline, with `deploy`, `run` and `repair` |
| Airflow | `pipeloom-airflow` | A DAG with one task, or one watcher, per model (Airflow 3.2 or newer) |
| Dagster | `pipeloom-dagster` | One asset per model, data tests as asset checks |
| Anything else | `pipeloom` | The [orchestrator protocol](https://emanuel-luis.github.io/pipeloom/latest/guide/orchestrators/) |

Lineage goes out through `pipeloom-openlineage`, traces through `pipeloom-otel`, and `pipeloom-ui` is a read-only
local viewer of runs. `pipeloom-lsp` is a language server for editors.

## What is in the box

- Incremental and safe writes: watermarks, interval models with `backfill`, `merge`, `replace_partitions`, `scd2`, schema-change policies, idempotent writes. [Guide](https://emanuel-luis.github.io/pipeloom/latest/guide/incremental/)
- Data quality: expectations with quarantine, contracts, unit tests with given and expected rows, data tests. [Guide](https://emanuel-luis.github.io/pipeloom/latest/guide/quality/)
- Reliability: retries, timeouts, cancellation, `retry` from a failed run, a lock on the state store. [Guide](https://emanuel-luis.github.io/pipeloom/latest/guide/retries-and-cancellation/)
- Change safety: `plan --diff` sorts each change into a category and can gate CI, `state:modified` selectors, `diff` compares a table with a reference. [Guide](https://emanuel-luis.github.io/pipeloom/latest/guide/table-diff/)
- Observability: typed events, `run_results.json`, manifest, run history, webhook alerts. [Artifacts](https://emanuel-luis.github.io/pipeloom/latest/reference/artifacts/)
- Stable contracts: the CLI, config, plugin API and artifact schemas follow Semantic Versioning. [Stability](https://emanuel-luis.github.io/pipeloom/latest/reference/stability/)

## Where it fits

pipeloom is a transformation layer. It sits next to these tools, and it replaces none of them on its own turf.
[Compared with other tools](https://emanuel-luis.github.io/pipeloom/latest/compare/) has the longer version.

| Tool | Its strength | With pipeloom |
|---|---|---|
| dbt | SQL models inside one warehouse, the largest ecosystem | Pick pipeloom when models are Python and must run on several engines |
| SQLMesh | Virtual environments, change categorization, a built-in scheduler | Pick SQLMesh when zero-copy environments matter most |
| dlt | Loading data from APIs and databases into a destination | Use dlt to load, pipeloom to transform what it loaded |
| Dagster, Airflow | Scheduling, sensors, a UI that starts runs | They run pipeloom projects through the Dagster and Airflow plugins |
| Hamilton, Kedro | Python dataflows and ML project structure | Overlap on Python functions; pipeloom adds engines, a plan and run artifacts |

pipeloom runs batch pipelines. It does not stream, and it has no scheduler or server of its own.

## Install

```console
$ pip install "pipeloom[duckdb]"     # or pipeloom[polars], pipeloom[pandas], pipeloom[spark]
$ uv add "pipeloom[duckdb]"          # in a uv project
```

Python 3.11 or newer. Add the `sqlglot` extra to translate `ctx.sql` between dialects and to get warnings about SQL that reads tables you did not declare. All
distributions are released together with one version number; the core, the engines and the integrations are listed in
the [documentation](https://emanuel-luis.github.io/pipeloom/latest/).

## For AI agents

`pipeloom init` writes an `AGENTS.md` and skills generated from the CLI and the error catalog. Commands take
`--output json` and `--log-format json`. `pipeloom-mcp` is a read-only MCP server over run artifacts: runs, models,
plan diffs and lineage. See the [MCP guide](https://emanuel-luis.github.io/pipeloom/latest/plugins/mcp/).

## Learn more

- [Documentation](https://emanuel-luis.github.io/pipeloom/latest/): quickstart, concepts, guides, reference
- [Examples](examples/README.md): the same TPC-H pipeline (bronze, silver, gold) on polars, pandas, Spark and Databricks
- [Roadmap](docs/roadmap.md), [changelog](CHANGELOG.md), [architecture decisions](docs/adr/README.md)
- [Contributing](CONTRIBUTING.md), [Code of Conduct](CODE_OF_CONDUCT.md), [Security policy](SECURITY.md)

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE). Created by Emanuel Luis ([@emanuel-luis](https://github.com/emanuel-luis)).
