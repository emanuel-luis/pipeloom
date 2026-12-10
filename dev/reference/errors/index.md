# Error codes

## L0 parse

### PLY001

YAML syntax error. Severity: error. Status: active. Since: 0.1.

The file is not valid YAML, holds more than one document, contains a recursive alias, expands an alias above 100000 nodes, or uses an unsupported construct.

### PLY002

Duplicate key. Severity: error. Status: active. Since: 0.1.

A mapping repeats a key. Keys that arrive through a merge key are exempt: explicit keys win.

### PLY003

Invalid encoding. Severity: error. Status: active. Since: 0.1.

The file is not valid UTF-8 (a UTF-8 BOM is accepted) or has characters YAML forbids.

### PLY004

File missing or unreadable. Severity: error. Status: active. Since: 0.1.

pipeloom.yml or a properties file does not exist or cannot be read.

### PLY005

Model module cannot be loaded. Severity: error. Status: active. Since: 0.9.

A Python file under model_paths or model_packages has a syntax error, raised an exception while it was imported, lies outside every python_paths root, or resolves to another file under its module name (an installed package or another module shadows it, or its top-level name is a standard library module). Every such file is reported; the location is the innermost traceback frame in that file, or the syntax error. While any is reported, PLR209 is not, since the missing models may be the ones a properties entry describes.

## L1 schema

### PLS101

Unknown field. Severity: error. Status: active. Since: 0.1.

A key is not part of the schema. The message suggests the closest known field.

### PLS102

Invalid value. Severity: error. Status: active. Since: 0.1.

A value has the wrong type or fails a constraint.

### PLS103

Unsupported config_version. Severity: error. Status: active. Since: 0.1.

config_version is missing or not 1. It is checked first and stops schema validation.

### PLS104

Literal value in a secret-like field. Severity: error. Status: active. Since: 0.1.

A field whose name suggests a secret holds a literal. Use ${secret:...} or ${env:...}.

### PLS105

Required field missing. Severity: error. Status: active. Since: 0.1.

A mapping lacks a required field.

### PLS106

Unresolved interpolation. Severity: error. Status: active. Since: 0.1.

${env:NAME} is unset with no default, or ${var:name} names an unknown variable.

### PLS107

Malformed interpolation. Severity: error. Status: active. Since: 0.1.

A ${env:...} or ${var:...} expression is malformed.

### PLS108

Exactly one of several fields required. Severity: error. Status: active. Since: 0.1.

At most one, or exactly one, of a set of fields may be given, for example location or table on a source table.

### PLS109

Duplicate name in a sources list. Severity: error. Status: active. Since: 1.4.

In the list form of sources (ADR-0070), a group name appears twice in one sources block, or a table name twice in one group. The location is the second entry's name, and the message gives the line of the first. The same table name in two groups is valid; binding it by bare name is PLR210. In the deprecated mapping form a repeated key is PLY002.

## L2 references

### PLR201

Unknown ref. Severity: error. Status: active. Since: 0.1.

An input names a model that does not exist. The hint suggests the closest name.

### PLR202

Duplicate model name. Severity: error. Status: active. Since: 0.1.

Two models share a name. Names are unique per project.

### PLR203

Unknown source. Severity: error. Status: active. Since: 0.1.

An input names a source table that no source group in pipeloom.yml declares.

### PLR204

Unknown target or plugin kind. Severity: error. Status: active. Since: 0.1.

The selected target is not in targets, or an engine, catalog, naming or sink block names a kind that no installed plugin provides.

### PLR205

Duplicate source. Severity: error. Status: retired. Since: 0.1.

Retired in 0.9: no longer emitted.

Two sources share a name. Names are unique per project.

### PLR206

model_paths entry does not exist. Severity: warning. Status: active. Since: 0.1.

A directory listed in model_paths is missing, so no models are read from it.

### PLR207

No target selected. Severity: error. Status: active. Since: 0.1.

Several targets exist and none was chosen. Use --target, PIPELOOM_TARGET or default_target.

### PLR208

Unit test reference. Severity: error. Status: active. Since: 0.9.

A unit test in a properties entry gives rows for an alias that is not an input of the model, leaves an input alias without rows, or reuses a case name of its model.

### PLR209

Properties entry names no model, or describes one twice. Severity: error. Status: active. Since: 0.9.

An entry of a properties file names a model that does not exist, or a model that another properties entry already describes. Each model has at most one properties entry. The hint suggests the closest model name, or points at the first entry.

### PLR210

Input name matches a table in several source groups. Severity: error. Status: active. Since: 0.9.

A parameter of a Python model binds by name to a source table, and tables with that name exist in more than one source group, counting groups and tables a target disables with enabled: false. Bind it explicitly with inputs={'name': source('group', 'table')}.

### PLR211

Read alias unavailable. Severity: error. Status: active. Since: 1.4.

A read in a model's body (ctx.read or a ctx.spark name, ADR-0069) would create an input whose alias is taken by another input of the model, bound to something else, or is not a valid alias (ctx or a Python keyword). For example a parameter orders bound to a model, plus ctx.read(source('tpch', 'orders')). Declare the input under another alias with inputs={'tpch_orders': source('tpch', 'orders')} and read that alias.

## L3 graph

### PLG301

Cycle in the graph. Severity: error. Status: active. Since: 0.1.

Models depend on each other in a loop. The message lists the path.

### PLG302

Self-reference. Severity: error. Status: active. Since: 0.1.

A model lists itself among its own inputs.

### PLG303

Selector matched nothing. Severity: warning. Status: active. Since: 0.1.

A selector atom matched no model. This is a warning, not an error.

### PLG304

Unknown selector method. Severity: error. Status: active. Since: 0.1.

A selector uses a method other than name, tag, path, materialized, unit, state or result. Exit code 2.

### PLG305

Malformed selector. Severity: error. Status: active. Since: 0.1.

A selector cannot be parsed, for example an empty atom or a depth of 0. Exit code 2.

### PLG306

Unknown unit. Severity: error. Status: active. Since: 0.2.

A unit: selector names a unit that the project does not have. Ephemeral models are not units.

### PLG307

State selector without reference. Severity: error. Status: active. Since: 0.8.

A state: or result: selector atom was used without --state. Point --state at a folder that holds the reference manifest.json. Exit code 2.

### PLG308

No run results in the reference. Severity: error. Status: active. Since: 0.8.

A result: selector atom needs the reference's run_results.json, and the --state folder has none. Exit code 2.

### PLG309

Split checksums missing in the reference. Severity: warning. Status: active. Since: 1.2.

A state:modified. selector (code, config, contract, tests or upstream), or `plan --diff`, met models whose reference manifest has no split checksums, or has them from another checksum_version, as a 1.0 manifest does. For those models the selector compares the legacy checksum, so any change selects them. `plan --diff` counts any change of those models as breaking. The message counts them. Compile the reference again with this pipeloom version.

## L4 plan semantics

### PLP401

merge or scd2 without unique_key. Severity: error. Status: active. Since: 0.1.

A model writes with merge or scd2 but sets no write.unique_key.

### PLP402

incremental without column. Severity: error. Status: active. Since: 0.1.

A model is materialized as incremental but sets no incremental.column to compare with the watermark.

### PLP403

Aggregate expectation with drop. Severity: error. Status: active. Since: 0.1.

An aggregate check (unique, row_count, freshness) cannot drop rows. Use warn or fail.

### PLP404

incremental.input not in inputs. Severity: error. Status: active. Since: 0.1.

incremental.input names an alias that is not one of the model's inputs.

### PLP405

Write option not applied by this strategy. Severity: error. Status: active. Since: 0.1.

A declared write option would be ignored: unique_key, update_condition or deletes with a strategy that does not use them, tracked_columns outside scd2, write on an ephemeral model, or incremental on a model that is not incremental.

### PLP406

Ephemeral fan-out above threshold. Severity: warning. Status: active. Since: 0.1.

An ephemeral model is inlined in more units than ephemeral_fanout_warn. Make it an intermediate to compute it once.

### PLP407

replace_partitions without partition_by. Severity: error. Status: active. Since: 0.1.

The replace_partitions strategy needs partition_by to know which partitions to replace.

### PLP408

Ephemeral model with no consumer. Severity: warning. Status: active. Since: 0.1.

No persisted model reads this ephemeral model, directly or through other ephemeral models, so it never runs.

### PLP409

View inlines an ephemeral model. Severity: error. Status: active. Since: 0.2.

A view cannot read an ephemeral model, because its query is stored in the catalog and an ephemeral model has no relation to name. A view is a model function that returns ctx.sql(...).

### PLP410

append with lookback reloads rows. Severity: warning. Status: active. Since: 0.3.

An incremental model appends with a lookback above zero, so rows inside the window are written again. Use merge with a unique_key.

### PLP411

Expectations on a view or ephemeral model. Severity: error. Status: active. Since: 0.3.

A view or an ephemeral model writes no rows of its own, so it cannot carry expectations. Put them on a table that reads it.

### PLP412

Quarantine relation collides with a model. Severity: error. Status: active. Since: 0.3.

A model's quarantine table is named \_\_quarantine, and another model already has that name in the same catalog and schema.

### PLP413

Intermediate model with a write option. Severity: error. Status: active. Since: 0.3.

An intermediate model is rewritten whole at a location of its own. It cannot be incremental, use a strategy other than overwrite, or set partition_by.

### PLP414

Contract on a view or ephemeral model. Severity: error. Status: active. Since: 0.9.

A view or an ephemeral model writes no batch of its own, so its columns cannot be checked. Put the contract on a table that reads it.

### PLP415

Data tests that cannot run. Severity: error. Status: active. Since: 0.9.

data_tests is set on an ephemeral model, which writes no table to test, or a relationships check names as its parent the model itself, a descendant, an ephemeral model, an intermediate model (an intermediate table is not there when its model is not built in the run), or a model that closes a cycle among input and relationship edges. Test the relationship on a table that is not upstream of its parent.

### PLP416

scd2 options conflict. Severity: error. Status: active. Since: 0.9.

A model writing with scd2 sets an option the strategy cannot apply: an empty tracked_columns, a tracked column that is part of unique_key, deletes with mode: soft, or a unique_key, tracked_columns, partition_by, cluster_by, deletes.column or contract column named valid_from, valid_to or is_current (scd2 adds those columns itself).

### PLP417

Interval options conflict. Severity: error. Status: active. Since: 1.3.

A model sets incremental.interval (ADR-0054) with an option the interval run cannot apply: it is not materialized incremental, its write strategy is not append (each window replaces its own range), it also sets incremental.column (the watermark column) or incremental.on_cursor_value_missing (both act on a watermark), or it declares a contract (columns) without the event_time column. The message lists each problem.

### PLP418

Partition key format invalid. Severity: error. Status: active. Since: 1.5.

incremental.interval.partition_format (ADR-0071) is empty, uses a token other than %Y, %m, %d, %H or %%, repeats a token, leaves out a token its grain needs (day needs %Y, %m and %d), or uses one finer than the grain. A key must name exactly one window, and it is read back through an anchored regex built from the format. The message lists each problem.

## L5 capability

### PLC501

Strategy unsupported by engine. Severity: error. Status: active. Since: 0.1.

The write strategy is not in the selected engine's capabilities.

### PLC502

SQL model on an engine without SQL. Severity: error. Status: retired. Since: 0.1.

Retired in 0.9: no longer emitted.

A SQL model targets an engine that cannot run SQL.

### PLC503

boundary task with a non-shared state store. Severity: error. Status: active. Since: 0.1.

Units run as separate tasks, but the state store is local to one process or machine.

### PLC504

Catalog incompatible with engine. Severity: error. Status: active. Since: 0.1.

The catalog plugin does not list the selected engine in its compatible engines.

### PLC505

Non-idempotent append with retries. Severity: error. Status: active. Since: 0.1.

An append model retries on an engine without idempotent writes, which could write the same rows twice.

### PLC506

Source format unsupported. Severity: error. Status: active. Since: 0.1.

A source declares a format the selected engine cannot read.

### PLC507

View without views support. Severity: error. Status: active. Since: 0.1.

A model is materialized as a view on an engine without catalog views.

### PLC508

frame_api narwhals without portable engine. Severity: error. Status: active. Since: 0.1.

A Python model asks for Narwhals frames on an engine whose frames are not portable.

### PLC509

Materialization unsupported by engine. Severity: error. Status: active. Since: 0.2.

The materialization is not in the selected engine's capabilities.

### PLC510

Expectations on an engine without quality. Severity: error. Status: active. Since: 0.3.

The selected engine does not declare the quality capability, so it cannot evaluate expectations or data tests, or count nulls in non-nullable contract columns.

### PLC513

SQL translation needs the sqlglot extra. Severity: error. Status: active. Since: 0.9.

The model's sql_dialect differs from the dialect of the target engine, so its ctx.sql queries must be translated, and sqlglot is not installed. Install pipeloom[sqlglot], or remove sql_dialect and write the queries in the engine's dialect.

### PLC514

Engine has no interval writes. Severity: error. Status: active. Since: 1.3.

The model sets incremental.interval, and the selected engine does not declare the interval_writes capability, so it cannot replace one window of the target without touching other rows. Use an engine with interval_writes (polars, pandas, DuckDB or Spark), or remove incremental.interval.

### PLC515

ctx.spark on an engine without a Spark session. Severity: error. Status: active. Since: 1.4.

A model's function uses ctx.spark, and the target's engine does not declare the spark_session capability (ADR-0069). Run the target on the spark engine, or read the inputs with ctx.read and frames.

### PLC516

ctx.spark.sql names an input with no Spark SQL name. Severity: error. Status: active. Since: 1.4.

A ctx.spark.sql query names an input that Spark SQL cannot read by name: an ephemeral model, or a csv, json or ndjson source (ADR-0069). ctx.spark.table and ctx.read still read it.

## L6 static code

### PLK601

Callable file or function not found. Severity: error. Status: retired. Since: 0.1.

Retired in 0.9: no longer emitted.

The Python module is not under python_paths, cannot be parsed, or does not define the function.

### PLK602

Callable parameters do not match inputs. Severity: error. Status: active. Since: 0.1.

Inputs are passed by keyword, so a model function cannot take \*args or positional-only parameters, and every inputs= key must name a parameter. Any key is accepted with \*\*kwargs, and since 1.4 (ADR-0069) a key the body reads with ctx.read is accepted without a parameter: it is never passed as an argument.

### PLK603

SQL references undeclared table. Severity: warning. Status: active. Since: 0.2.

A model's SQL reads a table that is neither an input alias nor a CTE. Checked only when sqlglot is installed (extra: sqlglot).

### PLK604

Name bound at module level by something other than a def. Severity: warning. Status: retired. Since: 0.1.

Retired in 0.9: no longer emitted.

The callable's name is bound by an assignment, import or class, so its parameters cannot be checked.

### PLK605

SQL not parseable. Severity: warning. Status: active. Since: 0.2.

sqlglot could not parse the model's SQL, so its tables were not checked. Checked only when sqlglot is installed.

### PLK606

ctx.sql on an engine without SQL. Severity: warning. Status: active. Since: 0.9.

The model function calls ctx.sql, but the target engine runs no SQL (its sql_dialect is None), so the call raises at run time (PLX101). Write the model with frames, or choose an engine with SQL.

### PLK607

Read cannot be resolved at compile time. Severity: error. Status: active. Since: 1.4.

A read in a model's body cannot become an input when the project compiles (ADR-0069): the first argument of ctx.read, ctx.spark.table or ctx.spark.sql is not a string literal (a variable, an f-string, a concatenation, or source() with a non-literal argument), sqlglot cannot parse a ctx.spark.sql literal, or sqlglot is not installed on a target whose engine has a Spark session. Declare the input in the decorator (inputs=) and read it by alias, use parameter markers with args= instead of an f-string, or use ctx.sql or ctx.read with DataFrame code.

## L7 preflight

### PLF701

Engine unreachable. Severity: error. Status: reserved. Since: 0.2.

Reserved: not emitted yet.

### PLF702

Source missing. Severity: error. Status: reserved. Since: 0.2.

Reserved: not emitted yet.

### PLF703

Target schema drift detected. Severity: error. Status: reserved. Since: 0.2.

Reserved: not emitted yet.

## Plugins

### PLU001

Plugin API mismatch. Severity: error. Status: active. Since: 0.1.

A plugin was built for another plugin API version. The major version must match and the plugin's minor must not be above the core's.

### PLU002

Duplicate plugin kind. Severity: error. Status: active. Since: 0.1.

Two installed plugins provide the same kind in one group, and a config names it.

### PLU003

Plugin failed to load. Severity: error. Status: active. Since: 0.1.

A plugin module cannot be imported, does not resolve to a PluginSpec, or its group or kind differs from the entry point that registered it.

### PLU004

Demo engine not installed. Severity: error. Status: active. Since: 1.1.

pipeloom demo runs on the DuckDB engine and found no duckdb engine plugin. The message lists the engine plugins that are installed, and the hint is the install command. The demo never falls back to another engine. Exit code 1.

## Events

### PLE401

Sink disabled. Severity: warning. Status: active. Since: 0.1.

An event sink failed failure_budget times in a row and was disabled. The other sinks keep receiving events and get a sink.disabled event.

## Runtime

### PLM201

Write failed. Severity: error. Status: active. Since: 0.2.

The engine failed to write a model's result or to create its view.

### PLM202

Schema change rejected. Severity: error. Status: active. Since: 0.3.

The batch schema differs from the existing target and the model's schema_contract (or the deprecated on_schema_change policy) does not allow it, or the target does not exist and new_table is fail, or the run used --schema-contract freeze.

### PLM203

Watermark CAS conflict. Severity: error. Status: active. Since: 0.3.

The stored watermark changed while the unit ran, so the new one was not saved. The data was already written. Another run on the same target is the usual cause.

### PLM204

Input read failed. Severity: error. Status: active. Since: 0.2.

An input of a model could not be read from its source or from the catalog.

### PLM205

Incremental watermark unusable. Severity: error. Status: active. Since: 0.3.

The incremental column is missing from the input, its type differs from the stored watermark, or a lookback is set on a column that is not a timestamp or date.

### PLM206

Write key invalid. Severity: error. Status: active. Since: 0.3.

A unique_key or partition_by column is missing from the batch, or a merge batch repeats a unique_key.

### PLM207

Write refused by the idempotency guard. Severity: error. Status: active. Since: 0.4.

The engine skipped the write because this model already has a later transaction version: a newer run, an overlapping run started with --no-lock, or a host clock that ran behind. The engine refuses before it changes any data. Wait for the other run, check the clocks, or turn the guard off in the engine options.

### PLM208

Model contract violated. Severity: error. Status: active. Since: 0.9.

The model output does not match its declared columns: a column is missing or extra, a logical type differs from the declared dtype, or a column with nullable: false holds a null (NaN counts as null). The check runs after the expectations and before the schema policy, the quarantine write and the table write, so nothing is written. Permanent.

### PLM209

Interval cannot be used. Severity: error. Status: active. Since: 1.3.

An interval model cannot run a window: the event_time column is missing from the incremental input or from the model output, it is not a timestamp or date column (hour grain needs a timestamp), or the interval ledger in the state store holds something else. Nothing is read in full and the failing window writes nothing; earlier windows of the unit stay committed. A model output row whose event_time falls outside its window fails the write with PLM206 instead. Since 1.5, `run --partition-key` also fails here when the key names a window before the model's begin or one that starts after the run's start: such a key is never reported as up to date. Permanent.

### PLM210

Null cursor value. Severity: error. Status: active. Since: 1.3.

A watermark model sets incremental.on_cursor_value_missing: raise (ADR-0027 amendment 1.3), and its incremental input holds rows whose cursor column is null. The message names the model and the count. Nothing is written and the watermark does not move. Fix the data, or set exclude (drop and count the rows) or include (keep them in every batch). Permanent.

### PLQ301

Expectation failed. Severity: error. Status: active. Since: 0.3.

An expectation with on_violation: fail found violating rows, or the share of dropped rows exceeded quality.max_drop_ratio. The unit fails before writing; the counts are still recorded in run_results.

### PLQ302

Expectation references an unknown column. Severity: error. Status: active. Since: 0.3.

An expectation names a column the model output lacks, or its expr cannot be evaluated by the engine.

### PLQ303

Data test failed. Severity: error. Status: active. Since: 0.9.

A data test with on_violation: fail found violations in the written table: nulls, duplicate keys, or child keys with no parent row. Data tests run after the write and the watermark commit, so the data stays written; the unit fails, its descendants are skipped and the run exits 1. Permanent: only retry_on: any retries it.

### PLQ340

Source is stale. Severity: error. Status: active. Since: 1.2.

The newest value of a source's freshness column is older than its max_age, or the column holds no value. pipeloom sources freshness exits 1. Load the source again, or raise max_age if the source is meant to be that old.

### PLQ355

Column type has no ODCS logical type. Severity: warning. Status: active. Since: 1.6.

pipeloom contract export (ADR-0074) found a contract column whose type (binary, null or duration) has no ODCS logical type. The column is exported with its physicalType only. The contract is still valid ODCS.

### PLQ356

Check not exported to ODCS. Severity: warning. Status: active. Since: 1.6.

pipeloom contract export (ADR-0074) skipped a check ODCS cannot express: freshness, an expr check, a relationships data test, or a range check on a column that is not a declared integer or number. The message names the check. The rest of the contract is exported.

### PLX101

Model raised. Severity: error. Status: active. Since: 0.2.

A model's body raised, or returned a value its engine cannot use as a relation.

### PLX102

Timeout. Severity: error. Status: active. Since: 0.3.

A unit attempt ran longer than its timeout. A timed-out unit is not retried and its descendants are skipped.

### PLX103

Plan hash mismatch. Severity: error. Status: active. Since: 0.2.

The plan hash of the manifest or of the compiled project differs from --expect-plan-hash.

### PLX104

Cancelled. Severity: error. Status: active. Since: 0.3.

A unit was still running when the run was stopped and did not finish within the grace period, or the stop was hard. The run ends cancelled with exit code 130.

### PLX105

Run lock held. Severity: error. Status: active. Since: 0.2.

Another run holds the lock of this project and target. The message names the holder, its run and when its lease expires.

### PLX106

Unit process exited without a result. Severity: error. Status: active. Since: 0.2.

A unit started under boundary task exited without writing its attempt file. The excerpt holds the last lines of its log.

### PLX107

Manifest invalid. Severity: error. Status: active. Since: 0.2.

The manifest cannot be read, has another schema, was edited after it was written, or belongs to another project or target.

### PLX108

Run start time conflict. Severity: error. Status: active. Since: 0.4.

--run-started-at differs from the start the run recorded when it first ran. A reused run id keeps its recorded start. Exit code 2.

### PLX109

Secret reference not resolved. Severity: error. Status: active. Since: 0.5.

A ${secret:provider/path} reference in a plugin's options could not be resolved when the command executed: the provider is unknown or failed, the resolved options are invalid, or the plugin could not be built with them. The message names the provider and path, never a value.

### PLX110

Reference state unusable. Severity: error. Status: active. Since: 0.8.

The --state folder cannot serve as a reference: it is missing, its manifest.json is unreadable or belongs to another project, or its run_results.json is unreadable, has another schema or belongs to another project. Compile again with --stable to write a fresh reference.

### PLX111

Defer refused. Severity: error. Status: active. Since: 0.8.

--defer cannot be used here: the invocation is a unit invocation, the boundary is task (children rerun units without the reference), or the reference was compiled for another catalog kind. Use --boundary process, or build the parents here. Exit code 2.

### PLX112

Parent not deferred. Severity: warning. Status: active. Since: 0.8.

With --defer, an unselected parent is read from this target instead of the reference: it is an intermediate model, it is missing from the reference, or the reference has no relation for it.

### PLX113

Run cannot be retried. Severity: error. Status: active. Since: 0.8.

pipeloom retry --from names a run that cannot be retried: its folder or run_results.json is missing (it never existed, never finished or is still running), it belongs to another project, or it ran another target. Retry with the target of that run.

### PLX114

Unit test failed. Severity: error. Status: active. Since: 0.9.

pipeloom test ran the model body on the given rows and the output differs from expect. The message lists up to 10 missing and 10 unexpected rows; the unit_test.failed event holds up to 50 of each. Rows compare as a multiset over the expect columns.

### PLX115

Unit test cannot run. Severity: error. Status: active. Since: 0.9.

A unit test could not run: a CSV file is missing or unreadable, a value does not cast to its column type, a column holds only nulls and declares no type, the model body raised, or the engine lacks from_rows or to_rows (plugin API 0.5). Declare columns on the given, or upgrade the engine plugin.

### PLX117

State store cannot list runs. Severity: error. Status: active. Since: 0.9.

pipeloom runs needs StateStore.list_runs (plugin API 0.5), and the configured state store does not provide it. Use --artifacts to read the run results under the artifacts root instead, or upgrade the store plugin.

### PLX118

Run not found. Severity: error. Status: active. Since: 0.9.

pipeloom runs show, or runs ls --before, names a run id that the state store (or, with --artifacts, the artifacts root) does not hold for this project and target. Check the target, or list the runs with pipeloom runs ls.

### PLX120

View model did not return ctx.sql(...), or passed it inputs=. Severity: error. Status: active. Since: 0.9.

A Python view model runs in view mode: its input parameters are placeholders that only ctx.sql may name, and ctx.sql returns the query the catalog stores. The function returned something else, passed inputs= frames to ctx.sql, or used an input as a frame.

### PLX121

DuckDB extension not installed. Severity: error. Status: active. Since: 1.1.

The DuckDB engine needs an extension (delta for a Delta source, or one listed in the engine's extensions option) that is not installed in its extension_directory, and install_extensions is off, so nothing is downloaded. The code appears in the message of the error that the read or write reports (PLM204, PLM201 or PLX101). Preinstall the extension into that directory on a machine with network access, or turn install_extensions on.

### PLX122

Order-dependent operation on a lazy frame. Severity: error. Status: active. Since: 1.1.

A Python model with frame_api narwhals used an operation that needs a row order (cum_sum, shift, diff, first or last) on a lazy frame (DuckDB, Spark or polars lazy), which has none. Give the expression an explicit order with .over(order_by=...), or sort first; see the portable models guide.

### PLX123

Read of something that is not an input. Severity: error. Status: active. Since: 1.4.

At run time, ctx.read or a ctx.spark name named a model or source of the project that is not an input of the model, or an alias it does not have (ADR-0069). Reads are found when the project compiles only as literal calls in the model function, so a read inside a helper function or with a computed name is missed. Read with a literal name in the model function, or declare the input with inputs= and read its alias. Permanent.

### PLX130

Model cannot be diffed. Severity: error. Status: active. Since: 1.2.

pipeloom diff compares one persisted model by key, and this one cannot be compared: the model does not exist, it has no relation (ephemeral or intermediate), it has no key (no write.unique_key and no --key), the reference has no relation for it, or the reference was compiled for another catalog kind. Exit code 2.

### PLX131

Table diff failed. Severity: error. Status: active. Since: 1.2.

pipeloom diff could not read or compare the two relations: a table is missing, a key column is missing on one side, or the engine's frames are not supported by the portable comparison. The message names the cause. Exit code 1.

### PLX132

Nothing to backfill. Severity: error. Status: active. Since: 1.3.

pipeloom backfill runs interval models (ADR-0054), and the selection holds none, or --mark-done was given with selected models that have no incremental.interval (mark-done runs nothing, so it cannot run them). The message lists those models. Nothing runs and no run id is used. Select the interval models, and run the others with pipeloom run. Exit code 2.

### PLX133

Partition key names no window. Severity: error. Status: active. Since: 1.5.

pipeloom run --partition-key (ADR-0072) gave a key that a selected interval model cannot read under its partition spec: the wrong shape for its partition_format, a date that does not exist, or a week key that is not a Monday. The message lists the models. Nothing runs and no run id is used. Write the key as the model's format does (the default for a day is 2026-11-01). Exit code 2.

### PLX140

Source freshness cannot be read. Severity: error. Status: active. Since: 1.2.

pipeloom sources freshness could not read a source or its freshness column: the source is missing, the column is not in it, or the engine failed. The message names the source. Exit code 1.

## Renderers

### PLA001

Unsupported execution mode. Severity: error. Status: active. Since: 0.6.

The Airflow plugin was configured with an execution mode it does not support. DOCKER is not supported in 0.6; use local, virtualenv, kubernetes, databricks or watcher.

### PLA002

Invalid Airflow plugin configuration. Severity: error. Status: active. Since: 0.6.

A configuration of the Airflow plugin cannot be used: the manifest load method without a manifest path, a relative path, a virtualenv mode without a directory, a kubernetes mode without an image, a pod_kwargs or operator_args key that pipeloom sets itself, an unknown asset_uri placeholder, a WATCHER setting out of range or a WATCHER selection made only of unit: selectors, or a full_refresh param that is not a boolean.

### PLA003

Selection renders no units. Severity: warning. Status: active. Since: 0.6.

The DAG's select and exclude selectors match no unit of the plan, so the DAG would hold no unit task.

### PLA004

Unit task ended without a visible unit result. Severity: error. Status: active. Since: 0.6.

An Airflow task ended without an attempt file for its unit under artifacts.root. When the task succeeded, the root is not shared between the workers and the finalize task. The unit is recorded as failed, so the run fails.

### PLA005

Unsupported Airflow version. Severity: error. Status: active. Since: 0.6.

The plugin supports Airflow 3.2 up to, not including, 4.0.

### PLA006

PROJECT compile cache unusable. Severity: warning. Status: active. Since: 0.6.

The directory that holds the compile cache of the project load method cannot be read or written. The project compiles on every DAG parse until it is fixed.

### PLA007

Target boundary is not task. Severity: warning. Status: active. Since: 0.6.

Each unit runs in its own process, so the target should set boundary: task. Then PLC503 checks that the state store is shared between workers.

### PLA008

WATCHER artifacts root not resolved. Severity: error. Status: active. Since: 0.9.

In WATCHER mode the DAG reads the artifacts root from pipeloom.yml at parse time, so the watchers can read the attempt files. The file could not be read, or its artifacts.root holds a ${...} reference; set execution.watcher_artifacts_root to the absolute path. At run time, the producer's run left no run_results.json under that root: the root differs from the one the run writes to.

### PLA009

WATCHER producer ended without run results. Severity: error. Status: active. Since: 0.9.

The producer task of a WATCHER DAG ended, but neither an attempt file of the unit nor run_results.json appeared under the artifacts root within the grace period. The producer was killed or failed before it ran the unit. The watcher fails, and a retry of the watcher runs the unit itself.

### PLA010

Partitioned assets unavailable. Severity: error. Status: active. Since: 1.5.

RenderConfig.partitioned_assets (experimental, ADR-0072) needs Airflow 3.3 or later: Airflow 3.2 has partitioned timetables but tasks cannot add partitions to their asset events. The message names the installed version. Upgrade Airflow, or leave partitioned_assets off. Other misuse (no emit_assets, or the kubernetes or databricks mode) is PLA002.

### PLD001

Task limit exceeded. Severity: error. Status: active. Since: 0.5.

A Databricks job would hold more than 1,000 tasks, its finalize task included. Set task_grouping in the deploy block, or split the project into pipelines.

### PLD002

Submit task limit (never emitted, PLD001 covers it). Severity: error. Status: reserved. Since: 0.4.

Reserved: not emitted yet.

### PLD003

Task groups form a cycle. Severity: error. Status: active. Since: 0.5.

With task_grouping set, the units of one group depend on units of another group in both directions, so the grouped tasks cannot be ordered. Group by another key or turn grouping off.

### PLD004

Invalid Databricks deploy options for this plan or target. Severity: error. Status: active. Since: 0.5.

The deploy block cannot be rendered: an unknown pipeline or compute key, environment_version 1, more than 10 serverless environments in a job, a key in settings that pipeloom owns, a ${secret:...} reference, an artifacts root that is unset or relative, a state store that is not shared, a group that spans two computes, or an ephemeral run on a job cluster.

### PLD005

Compute rule matches no model. Severity: warning. Status: active. Since: 0.5.

No model of the plan matches the select selectors of a compute rule, so the rule never applies.

### PLD006

More than one job carries the pipeloom_job tag. Severity: error. Status: active. Since: 0.5.

Two or more Databricks jobs hold the same pipeloom_job tag, so deploy cannot tell which one it owns. Delete or untag the extra jobs; the message lists their ids.

### PLD007

Job or run not found. Severity: error. Status: active. Since: 0.5.

No Databricks job carries the pipeloom_job tag of this pipeline, or the run asked for does not exist. Deploy the job first, or pass --ensure to run so it deploys one; check the run id and the pipeline.

### PLD008

Deployed job is out of date. Severity: error. Status: active. Since: 0.5.

The job in the workspace was deployed from other settings than the project renders now (its pipeloom_settings_hash tag differs). Deploy again, or pass --ensure to run so it deploys first.

### PLD009

Databricks API request failed. Severity: error. Status: active. Since: 0.5.

A call to the Databricks REST API returned an error. The message carries the HTTP status, the error code and the message of the API, with registered secret values masked. Check the connection, the permissions of the caller and the workspace path.

### PLD010

No Databricks connection configured. Severity: error. Status: active. Since: 0.5.

The command needs a workspace and none is configured. Pass --profile, set DATABRICKS_CONFIG_PROFILE, set DATABRICKS_HOST with its credentials, or run on a Databricks runtime. pipeloom never picks a profile by itself.

### PLD011

Task ended without a unit result. Severity: error. Status: active. Since: 0.5.

A Databricks task failed before its unit wrote an attempt file, for example because the cluster was lost, so the unit has no result of its own. Finalize records the unit as failed with the termination message of the task. Read the task's log on the run page; repair reruns it.

### PLD012

Project file cannot be uploaded. Severity: error. Status: active. Since: 0.5.

A project file is above 10 MB, is a notebook (a Databricks notebook header or an .ipynb file), is unreadable or lies outside the project folder, so it cannot be stored as a plain workspace file.

### PLD013

Dynamic value reference not resolved in a task parameter. Severity: error. Status: active. Since: 0.5.

A parameter of a Databricks task still holds a {{...}} reference, so the platform did not substitute it. The task stops before it runs anything. Check the job's parameters and the Databricks runtime that runs the task.

### PLD014

Run is still active. Severity: error. Status: active. Since: 0.5.

A repair was asked for a Databricks job run that has not ended. Wait for it to finish or cancel it, then repair.

### PLD015

Selection covers part of a task group. Severity: warning. Status: active. Since: 0.5.

With task_grouping set, a task runs every unit of its group, so a selection that names only some of them still runs the whole group. Select the whole group, or turn grouping off, to run exactly the units chosen.

### PLD016

Databricks CLI outside the tested range. Severity: warning. Status: active. Since: 1.5.

pipeloom databricks bundle found a Databricks CLI on the path whose version is below 0.279.0 (the first with the direct deployment engine) or 2.0.0 and later (not tested yet). pipeloom writes the bundle anyway and sets no CLI floor in it. Install a CLI in the range before validating or deploying the bundle (ADR-0073).

## Deprecations

### PLV001

The mapping form of sources is deprecated. Severity: warning. Status: active. Since: 1.4.

A sources block in pipeloom.yml (top-level or under a target) maps group names to groups, and tables map table names to entries. Since 1.4 sources is a list of groups with name, and tables a list of tables with name (ADR-0070). The mapping form keeps working until 2.0, which removes it. Reported once per block, at its sources key. The hint links the migration guide. A warning never fails a command.

### PLV050

on_schema_change is deprecated. Severity: warning. Status: active. Since: 1.6.

A model sets write.on_schema_change. Since 1.6 (ADR-0059) the schema change rules are write.schema_contract, with a mode (evolve, fail or drop_value) per kind of change: new_table, new_column and type_change. on_schema_change keeps working through 1.x and maps onto the contract; when both are set, schema_contract wins. A new major may remove it. Reported once per model, at its on_schema_change key. A warning never fails a command.

## Experimental

### PLW001

Experimental feature in use. Severity: warning. Status: active. Since: 1.5.

The configuration uses a feature marked experimental (docs/reference/stability.md): it is outside the stability guarantees and can change or disappear in any release. Today this is the Airflow plugin's RenderConfig.partitioned_assets (ADR-0072). The message names the feature. The DAG still renders and runs. It is promoted to stable or removed within two minor releases after the one that added it; the CHANGELOG says which.
