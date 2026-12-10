"""Export a model as an ODCS v3 data contract (ADR-0074). Pure: a plan node in, a mapping and the
lossy mappings out; the CLI decides how to print and warn."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Final

from pipeloom.config.models import CheckConfig, DataCheckConfig
from pipeloom.plan.model import PlanNode
from pipeloom.quality.threshold import Threshold

ODCS_VERSION: Final = "v3.1.0"

_OP_KEY: Final = {
    "<": "mustBeLessThan",
    "<=": "mustBeLessOrEqualTo",
    ">": "mustBeGreaterThan",
    ">=": "mustBeGreaterOrEqualTo",
    "==": "mustBe",
    "!=": "mustNotBe",
}
_TYPES: Final = (
    (r"u?int\d+", "integer"),
    (r"float\d+|decimal\(.*", "number"),
    (r"string", "string"),
    (r"boolean", "boolean"),
    (r"date", "date"),
    (r"time", "time"),
    (r"timestamp\[.*", "timestamp"),
    (r"list<.*", "array"),
    (r"struct<.*", "object"),
)


@dataclass(frozen=True)
class Lossy:
    """One thing the contract cannot say: PLQ355 for a column type, PLQ356 for a check."""

    code: str
    message: str


def _logical(dtype: str) -> str | None:
    for pattern, name in _TYPES:
        if re.fullmatch(pattern, dtype):
            return name
    return None


def _rule(name: str, metric: str, severity: str, th: Threshold, **arguments: Any) -> dict[str, Any]:
    rule: dict[str, Any] = {
        "name": name,
        "type": "library",
        "metric": metric,
        _OP_KEY[th.op]: th.value,
        "severity": severity,
    }
    if arguments:
        rule["arguments"] = arguments
    return rule


def export_contract(
    node: PlanNode, project: str, *, version: str = "1.0.0"
) -> tuple[dict[str, Any], list[Lossy]]:
    """The contract of one model and the mappings that lost something."""
    lossy: list[Lossy] = []
    props: dict[str, dict[str, Any]] = {}
    for col in node.columns or ():
        prop: dict[str, Any] = {
            "name": col.name,
            "physicalType": col.dtype,
            "required": not col.nullable,
        }
        logical = _logical(col.dtype)
        if logical is None:
            lossy.append(
                Lossy(
                    "PLQ355",
                    f"Column {col.name} of {node.name}: type {col.dtype} has no ODCS logical type; only physicalType is set.",
                )
            )
        else:
            prop["logicalType"] = logical
        if col.description:
            prop["description"] = col.description
        props[col.name] = prop
    table: list[dict[str, Any]] = []

    def on(column: str, rule: dict[str, Any]) -> None:
        prop = props.setdefault(column, {"name": column})
        prop.setdefault("quality", []).append(rule)

    def skip(name: str, what: str) -> None:
        lossy.append(
            Lossy(
                "PLQ356",
                f"Check {name} of {node.name}: {what} has no ODCS mapping and is not exported.",
            )
        )

    def add(name: str, severity: str, check: CheckConfig | DataCheckConfig) -> None:
        zero = Threshold("==", 0)
        for col in check.not_null or ():
            on(col, _rule(f"{name}:{col}", "nullValues", severity, zero))
        uniq = check.unique or []
        if len(uniq) == 1:
            on(uniq[0], _rule(name, "duplicateValues", severity, zero))
        elif uniq:
            table.append(_rule(name, "duplicateValues", severity, zero, properties=list(uniq)))
        if isinstance(check, DataCheckConfig):
            if check.relationships is not None:
                skip(name, "relationships")
            if check.reconcile is not None:
                skip(name, "reconcile")
            return
        if check.accepted_values:
            av = check.accepted_values
            on(av.column, _rule(name, "invalidValues", severity, zero, validValues=av.values))
        if check.regex:
            on(
                check.regex.column,
                _rule(name, "invalidValues", severity, zero, pattern=check.regex.pattern),
            )
        if check.range:
            r = check.range
            prop = props.get(r.column)
            if prop is not None and prop.get("logicalType") in ("integer", "number"):
                bounds = {
                    k: v for k, v in (("minimum", r.min), ("maximum", r.max)) if v is not None
                }
                prop.setdefault("logicalTypeOptions", {}).update(bounds)
            else:
                skip(name, "a range check on a column that is not a declared integer or number")
        if check.row_count:
            if check.row_count.change_vs_last or check.row_count.anomaly:
                skip(name, "a row_count history check")
            for op, v in ((">=", check.row_count.min), ("<=", check.row_count.max)):
                if v is not None:
                    table.append(_rule(f"{name}:{op}", "rowCount", severity, Threshold(op, v)))  # type: ignore[arg-type]
        if check.freshness:
            skip(name, "freshness")

    for exp in node.config.expectations:
        sev = "error" if exp.on_violation == "fail" else "warning"
        if exp.check is not None:
            add(exp.name, sev, exp.check)
        if exp.expr is not None:
            skip(exp.name, "an expr check")
    for test in node.data_tests or ():
        add(test.name, "error" if test.on_violation == "fail" else "warning", test.check)

    obj: dict[str, Any] = {
        "name": node.name,
        "logicalType": "object",
        "physicalType": "view" if node.materialized == "view" else "table",
    }
    if node.relation is not None:
        obj["physicalName"] = node.relation.relation_name
    if node.config.description:
        obj["description"] = node.config.description
    if props:
        obj["properties"] = list(props.values())
    if table:
        obj["quality"] = table
    contract: dict[str, Any] = {
        "apiVersion": ODCS_VERSION,
        "kind": "DataContract",
        "id": f"{project}.{node.name}",
        "name": node.name,
        "version": version,
        "status": "draft",
        "schema": [obj],
    }
    if node.tags:
        contract["tags"] = list(node.tags)
    return contract, lossy
