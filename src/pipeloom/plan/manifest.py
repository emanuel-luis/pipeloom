"""The manifest (`pipeloom.manifest/1`): the plan as a JSON file, its hash and its checksums."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Final

from pydantic import ValidationError

from pipeloom.config.models import ColumnConfig, DataTestConfig, ResolvedModelConfig
from pipeloom.diagnostics import Location, Report
from pipeloom.plan.model import Plan, PlanNode

MANIFEST_SCHEMA: Final = "pipeloom.manifest/1"
_HASHED_METADATA = ("project", "target", "boundary", "config_version")


def canonical_json(value: Any) -> bytes:
    """Sorted keys, no spaces, no NaN, UTF-8: the bytes every hash is computed over."""
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False
    ).encode("utf-8")


def node_checksum(
    config: ResolvedModelConfig,
    body: bytes,
    columns: Sequence[ColumnConfig] | None = None,
    data_tests: Sequence[DataTestConfig] | None = None,
) -> str:
    """sha256 of the canonical config plus the body bytes, with CRLF read as LF, plus the
    contract columns and the data tests when the model declares them (so a model without them
    keeps its checksum)."""
    digest = hashlib.sha256(
        canonical_json(drop_unset(config.model_dump(mode="json", by_alias=True)))
    )
    digest.update(b"\0")
    digest.update(body.replace(b"\r\n", b"\n"))
    if columns is not None:
        digest.update(b"\0")
        digest.update(canonical_json([c.model_dump(mode="json") for c in columns]))
    if data_tests is not None:
        digest.update(b"\0data_tests\0")
        digest.update(canonical_json([t.model_dump(mode="json") for t in data_tests]))
    return digest.hexdigest()


def drop_unset(dumped: dict[str, Any]) -> dict[str, Any]:
    """Additive settings: `sql_dialect`, `incremental.interval` and
    `incremental.on_cursor_value_missing` and `incremental.interval.partition_format` are absent while unset, so plans without them keep
    their hash."""
    if dumped.get("sql_dialect") is None:
        dumped.pop("sql_dialect", None)
    write = dumped.get("write")
    if isinstance(write, dict) and write.get("schema_contract") is None:
        write.pop("schema_contract", None)  # since 1.6 (ADR-0059)
    for exp in dumped.get("expectations") or ():  # since 1.6: row_count history checks
        count = (exp.get("check") or {}).get("row_count")
        if isinstance(count, dict):
            for key in ("change_vs_last", "anomaly"):
                if count.get(key) is None:
                    count.pop(key, None)
    inc = dumped.get("incremental")
    if isinstance(inc, dict):
        for key in ("interval", "on_cursor_value_missing"):
            if inc.get(key) is None:
                inc.pop(key, None)
        interval = inc.get("interval")
        if isinstance(interval, dict) and interval.get("partition_format") is None:
            interval.pop("partition_format", None)
    return dumped


_UNHASHED = ("checksums", "checksum_version", "sql", "column_lineage")
"""Node fields added in 1.2 and 1.7 that stay out of the plan hash, so 1.0 plan hashes hold."""


def _node(node: PlanNode, *, hashed: bool = False) -> dict[str, Any]:
    out = node.model_dump(mode="json", by_alias=True)
    for key in ("columns", "data_tests", "reads", *_UNHASHED):  # additive: absent when not set
        if out[key] is None or (hashed and key in _UNHASHED):
            del out[key]
    drop_unset(out["config"])
    return out


def _sections(plan: Plan, *, hashed: bool = False) -> dict[str, Any]:
    """The parts of the manifest that describe the pipeline, in manifest order."""
    return {
        "nodes": {uid: _node(n, hashed=hashed) for uid, n in sorted(plan.nodes.items())},
        "sources": {uid: s.model_dump(mode="json") for uid, s in sorted(plan.sources.items())},
        "units": {u: list(unit.nodes) for u, unit in sorted(plan.units.items())},
        "unit_parent_map": {u: list(unit.parents) for u, unit in sorted(plan.units.items())},
        "parent_map": {k: list(v) for k, v in sorted(plan.parent_map.items())},
        "child_map": {k: list(v) for k, v in sorted(plan.child_map.items())},
    }


def compute_plan_hash(plan: Plan) -> str:
    """sha256 of the canonical plan: nodes, sources, units, edges, project, target, boundary and
    config version. Selection, versions, timestamps and ids are left out."""
    meta = plan.metadata.model_dump(mode="json")
    doc = {**_sections(plan, hashed=True), "metadata": {k: meta[k] for k in _HASHED_METADATA}}
    return hashlib.sha256(canonical_json(doc)).hexdigest()


def manifest_dict(plan: Plan, *, stable: bool = False) -> dict[str, Any]:
    """The manifest as data. `deploy` is left out when the target has none. `stable` blanks
    `generated_at` and `invocation_id` and empties the selection, so one project and target
    always give the same bytes."""
    metadata = plan.metadata.model_dump(mode="json")
    selectors = plan.selection.model_dump(mode="json")
    if metadata["deploy"] is None:
        del metadata["deploy"]
    if stable:
        metadata["generated_at"] = metadata["invocation_id"] = ""
        selectors = {"select": [], "exclude": [], "selected": []}
    return {
        "schema": MANIFEST_SCHEMA,
        "metadata": metadata,
        **_sections(plan),
        "selectors": selectors,
    }


def manifest_bytes(plan: Plan, *, stable: bool = False) -> bytes:
    """Indented by 2, UTF-8, LF, with a trailing newline."""
    doc = manifest_dict(plan, stable=stable)
    text = json.dumps(doc, indent=2, allow_nan=False, ensure_ascii=False)
    return (text + "\n").encode("utf-8")


def write_manifest(plan: Plan, path: Path, *, stable: bool = False) -> bytes:
    """Write the manifest, creating parent folders. Returns the bytes written."""
    content = manifest_bytes(plan, stable=stable)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return content


def read_manifest(path: Path, report: Report) -> Plan | None:
    """Read a manifest back into a Plan. None after reporting PLX107."""

    def fail(why: str) -> None:
        report.add(
            "PLX107",
            f"manifest is not usable: {why}",
            location=Location(path.as_posix()),
            hint="compile again to write a fresh manifest",
        )

    try:
        data = json.loads(path.read_bytes().decode("utf-8"))
    except (OSError, ValueError) as exc:  # JSONDecodeError and UnicodeDecodeError are ValueErrors
        fail(f"{type(exc).__name__}: {exc}")
        return None
    if not isinstance(data, dict) or data.get("schema") != MANIFEST_SCHEMA:
        fail(f"expected schema '{MANIFEST_SCHEMA}'")
        return None
    try:
        units = {
            uid: {"unit_id": uid, "nodes": nodes, "parents": data["unit_parent_map"][uid]}
            for uid, nodes in data["units"].items()
        }
        plan = Plan.model_validate(
            {
                "metadata": data["metadata"],
                "nodes": data["nodes"],
                "sources": data["sources"],
                "units": units,
                "parent_map": data["parent_map"],
                "child_map": data["child_map"],
                "selection": data["selectors"],
            }
        )
    except (ValidationError, KeyError, TypeError, AttributeError) as exc:
        fail(f"{type(exc).__name__}: {str(exc).splitlines()[0]}")
        return None
    if compute_plan_hash(plan) != plan.metadata.plan_hash:
        fail("plan_hash does not match the content; the file was edited")
        return None
    return plan
