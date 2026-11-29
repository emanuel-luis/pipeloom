"""The two forms of `sources` (ADR-0070): normalization, duplicate names and the deprecation.

A list of groups with `name` is the documented form. A mapping of group name to group is read
with PLV001 until 2.0. Both normalize to name-keyed `SourceGroupConfig` values plus the JSON
pointer of each group and table, so binding and resolve see one model.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Final

from pipeloom.config.models import (
    ProjectConfig,
    SourceGroup,
    SourceGroupConfig,
    SourceGroupOverride,
)
from pipeloom.config.yaml import LoadedDocument
from pipeloom.diagnostics import Report

MIGRATION_ANCHOR: Final = (
    "https://emanuel-luis.github.io/pipeloom/latest/guide/migrate-1.x/#sources-as-a-list"
)

Pointers = dict[tuple[str, str | None], str]
"""JSON pointer by (group, table); table None is the group itself."""


def normalize(
    block: Sequence[SourceGroup] | Mapping[str, SourceGroupConfig],
) -> tuple[dict[str, SourceGroupConfig], Pointers]:
    """Either form as name-keyed groups in file order, plus the pointer of each group and table.
    Pointers follow the form written: `/sources/0/tables/1` or `/sources/tpch/tables/orders`."""
    groups: dict[str, SourceGroupConfig] = {}
    pointers: Pointers = {}
    if isinstance(block, Mapping):
        for name, group in block.items():
            groups[name] = group
            pointers[(name, None)] = f"/sources/{name}"
            for key in group.tables:
                pointers[(name, key)] = f"/sources/{name}/tables/{key}"
        return groups, pointers
    for i, g in enumerate(block):
        if g.name in groups:  # PLS109 already reported; the first entry wins
            continue
        keys = g.model_dump(by_alias=True, exclude_unset=True, exclude={"name", "tables"})
        tables: dict[str, Any] = {}
        for j, t in enumerate(g.tables):
            if t.name not in tables:
                tables[t.name] = t.model_dump(by_alias=True, exclude_unset=True, exclude={"name"})
                pointers[(g.name, t.name)] = f"/sources/{i}/tables/{j}"
        groups[g.name] = SourceGroupConfig.model_validate({**keys, "tables": tables})
        pointers[(g.name, None)] = f"/sources/{i}"
    return groups, pointers


def normalize_overrides(
    block: Sequence[SourceGroupOverride] | Mapping[str, dict[str, Any]] | None,
) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
    """Target overrides in the shape of the mapping form, so today's deep merge applies: groups
    by name, and `tables` by table name. Also the pointer of each group, relative to the
    target's `sources` key."""
    if block is None:
        return {}, {}
    if isinstance(block, Mapping):
        return dict(block), {name: f"/{name}" for name in block}
    out: dict[str, dict[str, Any]] = {}
    pointers: dict[str, str] = {}
    for i, g in enumerate(block):
        if g.name in out:  # PLS109 already reported; the first entry wins
            continue
        data = {k: v for k, v in g.model_dump(by_alias=True).items() if k not in ("name", "tables")}
        if "tables" in g.model_fields_set:
            tables: dict[str, Any] = {}
            for t in g.tables:
                tables.setdefault(t.name, {k: v for k, v in t.model_dump().items() if k != "name"})
            data["tables"] = tables
        out[g.name] = data
        pointers[g.name] = f"/{i}"
    return out, pointers


def _duplicates(
    entries: Sequence[SourceGroup | SourceGroupOverride],
    base: str,
    doc: LoadedDocument,
    report: Report,
) -> None:
    """PLS109: a group name twice in one block, or a table name twice in one group."""

    def check(names: list[str], where: str, what: str) -> None:
        """`what` holds {name}, the repeated name."""
        first: dict[str, int] = {}
        for i, name in enumerate(names):
            if name not in first:
                first[name] = i
                continue
            line = doc.locate(f"{where}/{first[name]}/name").line
            report.add(
                "PLS109",
                f"duplicate {what.format(name=name)}; the first is on line {line}",
                location=doc.locate(f"{where}/{i}/name"),
            )

    check([g.name for g in entries], base, "source group '{name}'")
    for i, g in enumerate(entries):
        where = f"{base}/{i}/tables"
        check([t.name for t in g.tables], where, "table '{name}' in source group '" + g.name + "'")


def _deprecated(pointer: str, doc: LoadedDocument, report: Report) -> None:
    report.add(
        "PLV001",
        "the mapping form of sources is deprecated; 2.0 removes it",
        location=doc.locate(pointer, key=True),
        hint=f"write sources as a list of groups with name: see {MIGRATION_ANCHOR}",
    )


def check_sources(config: ProjectConfig, doc: LoadedDocument, report: Report) -> None:
    """PLS109 for each list-form block and PLV001 once per mapping-form block."""
    blocks: list[tuple[str, Any]] = []
    if "sources" in config.model_fields_set:
        blocks.append(("/sources", config.sources))
    for name, target in config.targets.items():
        if target.sources is not None:
            blocks.append((f"/targets/{name}/sources", target.sources))
    for pointer, block in blocks:
        if isinstance(block, Mapping):
            _deprecated(pointer, doc, report)
        else:
            _duplicates(block, pointer, doc, report)
