# ADR-0074: ODCS v3 contract export

Architecture: [Section 10, Data quality](../internals.md#10-data-quality)

## Context

A model declares columns ([ADR-0044](0044-model-contracts.md)), expectations and data tests. Consumers outside pipeloom read data contracts in the Open Data Contract Standard (ODCS) v3. The roadmap (1.6) asks for an export that validates against the public ODCS JSON Schema, with lossy mappings reported.

## Decision

- **Command.** `pipeloom contract export MODEL [--output yaml|json] [--out FILE] [--contract-version V]` writes one contract per model to stdout or a file. Exit 0 on success, 2 for an unknown model.
- **Target version.** ODCS v3.1.0. The JSON Schema is vendored under `tests/fixtures/odcs/` with its license note, so the test needs no network.
- **Header.** `id` is `<project>.<model>`, `status` is `draft` (a generated contract has not been reviewed), `version` defaults to 1.0.0 and is not derived from checksums.
- **Schema.** One object: `physicalName` is the relation, `physicalType` is table or view. Each column is a property with `physicalType` set to the pipeloom dtype, `required` from `nullable`, and `logicalType` mapped (int and uint to integer, float and decimal to number, string, boolean, date, time, timestamp, list to array, struct to object).
- **Checks.** not_null maps to nullValues, unique to duplicateValues (a property rule for one column, a table rule with `arguments.properties` for several), accepted_values and regex to invalidValues with `validValues` and `pattern` arguments, range to the property's `logicalTypeOptions` `minimum` and `maximum` when the column is a declared integer or number (these carry no severity and no rule name; otherwise the range is lossy), row_count to rowCount. A column named by a check but not declared gets a property with only its name. `on_violation: fail` becomes severity error, warn and drop become warning.
- **Thresholds.** ODCS comparison keys are produced from `pipeloom.quality.threshold.Threshold(op, value)`, the type the anomaly checks share. The file is identical in both changes.
- **Lossy mappings.** PLQ355 (warning): a column type with no ODCS logical type (binary, null, duration); only `physicalType` is exported. PLQ356 (warning): a check ODCS cannot express (freshness, expr, relationships, or range on a column that is not a declared integer or number) is not exported. Warnings do not change the exit code.

## Consequences

- Import is out of scope (roadmap stretch). The export is one-way and not a round trip.
- The contract version is manual; a future release can derive it from the contract checksum.

## Status

Accepted

## Date

2026-12-06
