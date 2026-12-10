"""Decide a table's final schema when a batch differs from the existing target (`on_schema_change`).

Only strategies that keep existing rows (append, merge, replace_partitions, scd2) on an existing target,
outside a full refresh, are subject to the policy. Everything else replaces the schema and only
reports the difference.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Final, Literal

from pipeloom.diagnostics import JsonValue
from pipeloom.engine.errors import WriteKeyError
from pipeloom.engine.protocols import EngineSession
from pipeloom.engine.types import (
    SCD2_COLUMNS,
    Column,
    ColumnChange,
    ExpectationSpec,
    Relation,
    Schema,
    SchemaDiff,
    can_widen,
    diff_schemas,
)

if TYPE_CHECKING:
    from pipeloom.config.models import SchemaContractConfig

SchemaAction = Literal["applied", "ignored", "rejected", "replaced", "none"]

KEEPS_ROWS: Final = frozenset({"append", "merge", "replace_partitions", "scd2"})
POLICIES: Final = ("fail", "ignore", "append_new_columns", "sync_all_columns")


class ContractViolation(Exception):
    """The batch does not match the model contract. The runner reports it as PLM208."""


def contract_problems(declared: Schema, batch: Schema) -> list[str]:
    """What differs between a contract and a batch schema: exact names (order ignored) and
    exact logical types (ADR-0044)."""
    have = {c.name: c.dtype for c in batch}
    want = {c.name: c.dtype for c in declared}
    out = [f"missing column '{n}'" for n in want if n not in have]
    out += [f"extra column '{n}'" for n in have if n not in want]
    out += [
        f"column '{n}' is {have[n]}, declared {t}"
        for n, t in want.items()
        if n in have and have[n] != t
    ]
    return out


def check_contract(session: EngineSession, rel: Relation, declared: Schema) -> Relation:
    """Raise `ContractViolation` unless `rel` matches `declared`; a null in a non-nullable column
    is counted with one `evaluate` call. Returns the relation to write (persisted when lazy and
    counted, so the write does not recompute it)."""
    problems = contract_problems(declared, session.schema(rel))
    if problems:
        raise ContractViolation("; ".join(problems))
    strict = [c.name for c in declared if not c.nullable]
    if not strict:
        return rel
    if rel.lazy:
        rel = session.persist(rel)
    specs = [
        ExpectationSpec(f"contract_not_null_{i}", "not_null", "fail", (name,), {})
        for i, name in enumerate(strict)
    ]
    failed = session.evaluate(rel, specs).failed
    nulls = [n for s, n in zip(specs, strict, strict=True) if failed.get(s.name, 0)]
    if nulls:
        raise ContractViolation(
            "; ".join(f"column '{n}' is declared nullable: false and holds nulls" for n in nulls)
        )
    return rel


_SCD2_NAMES: Final = frozenset(c.name for c in SCD2_COLUMNS)


def strip_scd2(schema: Schema) -> Schema:
    """The business columns of an scd2 table: the policy never sees the system columns."""
    return tuple(c for c in schema if c.name not in _SCD2_NAMES)


def describe(diff: SchemaDiff) -> str:
    """The changes in one line: `added x (string), removed y, v: int64 -> string`."""
    parts: list[str] = []
    for c in diff.changes:
        if c.kind == "added":
            parts.append(f"added {c.column} ({c.new})")
        elif c.kind == "removed":
            parts.append(f"removed {c.column}")
        else:
            parts.append(f"{c.column}: {c.old} -> {c.new}")
    return ", ".join(parts)


def _kinds(diff: SchemaDiff, kind: str) -> list[ColumnChange]:
    return [c for c in diff.changes if c.kind == kind]


@dataclass(frozen=True, slots=True)
class Contract:
    """What each kind of change does (ADR-0059). `removed` is not an entity of the config:
    it follows `new_column: fail`, or the legacy policy that maps onto this."""

    new_table: str = "evolve"
    new_column: str = "evolve"
    type_change: str = "evolve"
    removed: Literal["keep", "drop", "fail"] = "keep"
    frozen: bool = False
    """`--schema-contract freeze`: also applies to writes that replace the table."""


LEGACY: Final = {
    "fail": Contract("evolve", "fail", "fail", "fail"),
    "ignore": Contract("evolve", "drop_value", "drop_value", "keep"),
    "append_new_columns": Contract("evolve", "evolve", "fail", "keep"),
    "sync_all_columns": Contract("evolve", "evolve", "evolve", "drop"),
}
"""`on_schema_change` expressed as a contract (deprecated since 1.6)."""


def contract_for(
    policy: str, config: SchemaContractConfig | None, freeze: bool = False
) -> Contract:
    """The contract a write follows: `schema_contract` when set, else the legacy policy.
    `freeze` (the CLI flag) turns new columns, removed columns and type changes into failures."""
    if policy not in POLICIES:
        raise ValueError(f"unknown on_schema_change policy '{policy}'")
    if config is None:
        base = LEGACY[policy]
    else:
        new_column = config.new_column or "evolve"
        base = Contract(
            config.new_table or "evolve",
            new_column,
            config.type_change or "evolve",
            "fail" if new_column == "fail" else "keep",
        )
    if freeze:
        return replace(base, new_column="fail", type_change="fail", removed="fail", frozen=True)
    return base


class SchemaRejected(Exception):
    """The contract does not allow the change. The runner reports it as PLM202."""

    def __init__(
        self,
        policy: str,
        diff: SchemaDiff,
        reason: str,
        contract: Contract | None = None,
        entity: str | None = None,
    ) -> None:
        super().__init__(f"{reason}: {describe(diff)}")
        self.policy = policy
        self.diff = diff
        self.contract = contract or LEGACY.get(policy, Contract())
        self.entity = entity


def _entity(contract: Contract, c: ColumnChange) -> tuple[str, str]:
    if c.kind == "added":
        return "new_column", contract.new_column
    if c.kind == "removed":
        return "removed_column", contract.removed
    return "type_change", contract.type_change


def change_action(contract: Contract, change: ColumnChange, overall: SchemaAction) -> SchemaAction:
    """What happened to one change. A contract can mix: it adds columns and leaves removed
    ones in place."""
    if overall not in ("applied", "ignored"):
        return overall
    _, mode = _entity(contract, change)
    return "applied" if mode in ("evolve", "drop") else "ignored"


def changes_json(
    contract: Contract, diff: SchemaDiff, overall: SchemaAction, entity: str | None = None
) -> list[dict[str, JsonValue]]:
    """The diff for `run_results`: each change with its entity, mode and own action."""
    out: list[dict[str, JsonValue]] = []
    for c in diff.changes:
        kind, mode = _entity(contract, c)
        out.append(
            {
                "kind": c.kind,
                "column": c.column,
                "old": c.old,
                "new": c.new,
                "entity": entity or kind,
                "mode": "fail" if entity and overall == "rejected" else mode,
                "action": change_action(contract, c, overall),
            }
        )
    return out


def resolve_columns(
    policy: str,
    target: Schema | None,
    batch: Schema,
    *,
    strategy: str,
    full_refresh: bool,
    keys: Sequence[str] = (),
    contract: Contract | None = None,
) -> tuple[Schema, SchemaDiff, SchemaAction]:
    """The final table schema, the diff from the target to the batch, and what was done.

    `contract` defaults to the one `policy` maps onto. Raises `SchemaRejected` when the
    contract forbids the change, and `WriteKeyError` when a row keeping write lacks one of
    `keys` (unique_key and partition_by columns) in the batch: no mode may fill a key with
    nulls or drop it.
    """
    c = contract or contract_for(policy, None)
    if target is None:
        if c.new_table == "fail":
            raise SchemaRejected(
                policy,
                diff_schemas((), batch),
                "the target does not exist",
                c,
                entity="new_table",
            )
        return batch, SchemaDiff(()), "none"
    diff = diff_schemas(target, batch)
    if c.frozen and not full_refresh and not diff.empty:
        raise SchemaRejected(policy, diff, "the batch schema differs from the target", c)
    if full_refresh or strategy not in KEEPS_ROWS:
        return batch, diff, "none" if diff.empty else "replaced"
    missing = [k for k in keys if k not in {col.name for col in batch}]
    if missing:
        raise WriteKeyError(f"the batch lacks key column(s) {', '.join(missing)}")
    if diff.empty:
        return target, diff, "none"  # a narrower batch type is cast up to the target's
    if any(_entity(c, ch)[1] == "fail" for ch in diff.changes):
        typed_only = c.new_column != "fail" and any(
            ch.kind == "type_changed" for ch in diff.changes
        )
        reason = (
            "a column changed type" if typed_only else "the batch schema differs from the target"
        )
        raise SchemaRejected(policy, diff, reason, c)
    changed = {ch.column for ch in diff.changes if ch.kind == "type_changed"}
    target_by = {col.name: col for col in target}
    batch_by = {col.name: col for col in batch}
    names = (
        [col.name for col in batch]
        if c.removed == "drop"
        else [*target_by, *(n for n in batch_by if n not in target_by)]
    )
    out: list[Column] = []
    for name in names:
        old, new = target_by.get(name), batch_by.get(name)
        if old is None and new is not None:
            if c.new_column == "evolve":
                out.append(Column(name, new.dtype))
        elif old is None or new is None or name not in changed or c.type_change == "drop_value":
            if old is not None:
                out.append(old)  # removed (kept), unchanged, or the change dropped
        elif can_widen(new.dtype, old.dtype):
            out.append(old)
        elif can_widen(old.dtype, new.dtype):
            out.append(Column(old.name, new.dtype, old.nullable))
        else:
            raise SchemaRejected(
                policy, diff, f"column '{name}' cannot widen from {old.dtype} to {new.dtype}", c
            )
    done = any(change_action(c, ch, "applied") == "applied" for ch in diff.changes)
    return tuple(out), diff, "applied" if done else "ignored"
