"""Compile a validated project into a Plan."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import replace
from typing import Any, Literal

from pipeloom._version import __version__
from pipeloom.config.models import ResolvedModelConfig
from pipeloom.config.resolve import ResolvedModel
from pipeloom.diagnostics import Report
from pipeloom.engine.protocols import NamingStrategy
from pipeloom.engine.types import EngineCapabilities, TargetRef
from pipeloom.graph.dag import ProjectGraph
from pipeloom.graph.selectors import CHECKSUM_VERSION, Selection, SelectorError, apply
from pipeloom.plan.checksums import (
    canonical,
    config_view,
    module_tree,
    part_digests,
    sql_records,
    upstream_digest,
)
from pipeloom.plan.lineage import LineageCache, model_lineage, whole
from pipeloom.plan.manifest import compute_plan_hash, drop_unset, node_checksum
from pipeloom.plan.model import (
    EnvVar,
    Plan,
    PlanMetadata,
    PlanNode,
    PlanSelection,
    PlanSource,
    PlanSql,
    PluginInfo,
    PythonBody,
)
from pipeloom.plan.units import build_units
from pipeloom.platform import Clock, Identity
from pipeloom.plugins import PluginRegistry
from pipeloom.validate.semantics import effective_strategy


def _relation(
    naming: NamingStrategy, name: str, config: ResolvedModelConfig, identity: Identity
) -> TargetRef:
    """The naming strategy's relation; a model catalog replaces the strategy's catalog."""
    ref = naming.relation(name, config.schema_, identity)
    return ref if config.catalog is None else replace(ref, catalog=config.catalog)


def _body(pg: ProjectGraph, m: ResolvedModel) -> tuple[PythonBody, bytes]:
    """The model's body and the bytes its checksum covers."""
    loaded = pg.project.bound.loaded
    ref, file = m.entry.python, m.site.file
    raw = ref.encode("utf-8") + b"\0" + (loaded.project_dir / file).read_bytes()
    return PythonBody(callable=ref, file=file), raw


def _config(m: ResolvedModel) -> ResolvedModelConfig:
    """The model config with the strategy a run applies, decided here so later versions only read it."""
    # `description` is not part of the manifest, so a plan read back from one must not hold it.
    return m.config.model_copy(
        update={
            "write": m.config.write.model_copy(update={"strategy": effective_strategy(m.config)}),
            "description": None,
        }
    )


def _lineage(
    m: ResolvedModel,
    sql: PlanSql | None,
    models: Mapping[str, ResolvedModel],
    engine_dialect: str | None,
    cache: LineageCache,
) -> dict[str, Any] | None:
    """A model's column lineage; a failure of any kind becomes an incomplete record."""
    if sql is None:
        return None
    inputs = {alias: b.unique_id for alias, b in m.inputs.items()}
    schema = {}
    for alias, uid in inputs.items():
        parent = models.get(uid)
        if parent is not None and parent.entry.columns:
            schema[alias] = [c.name for c in parent.entry.columns]
    try:
        return model_lineage(
            [(q.sql, q.dialect) for q in sql.queries],
            sql.returned,
            inputs,
            schema,
            m.config.sql_dialect or engine_dialect,
            cache,
        )
    except Exception as exc:  # noqa: BLE001 - lineage is advisory: compile must exit 0
        return whole(f"lineage failed: {type(exc).__name__}")


def model_checksums(pg: ProjectGraph) -> dict[str, str]:
    """The node checksum of every model, as `compile_plan` records it."""
    return {
        uid: node_checksum(_config(m), _body(pg, m)[1], m.entry.columns, m.entry.data_tests)
        for uid, m in pg.project.models.items()
    }


def split_checksums(pg: ProjectGraph) -> dict[str, dict[str, str]]:
    """The split checksums of every model (ADR-0052), parents first so `upstream` can use theirs."""
    project = pg.project
    loaded = project.bound.loaded
    records = project.interpolations
    trees: dict[str, Any] = {}  # one parse per module file
    out: dict[str, dict[str, str]] = {}
    for uid in pg.graph.topo_order():
        m = project.models.get(uid)
        if m is None:
            continue
        if m.site.file not in trees:
            trees[m.site.file] = module_tree((loaded.project_dir / m.site.file).read_bytes())
        code = hashlib.sha256(canonical(m.entry.python, trees[m.site.file])).hexdigest()
        dumped = _config(m).model_dump(mode="json", by_alias=True)
        view = config_view(drop_unset(dumped), m, project.docs, records, loaded.vars)
        parts = part_digests(code, view, m.entry.columns, m.entry.data_tests)
        inputs = {alias: b.unique_id for alias, b in m.inputs.items()}
        parts["upstream"] = upstream_digest(inputs, out)
        out[uid] = parts
    return out


def compile_plan(
    pg: ProjectGraph,
    *,
    selection: Selection,
    boundary: Literal["process", "task"] | None,
    registry: PluginRegistry,
    identity: Identity,
    clock: Clock,
    invocation_id: str,
    report: Report,
    lineage: LineageCache | None = None,
) -> Plan | None:
    """Build the plan of a project that passed L0 to L6.

    Units and maps always cover the whole graph; `selection` only fills `selection.selected`.
    Returns None when the selector is invalid (its diagnostic goes to `report`). With `lineage`,
    each model with a literal query gets `column_lineage` (ADR-0060); it never fails the compile.
    """
    project, graph = pg.project, pg.graph
    bound = project.bound
    loaded = bound.loaded
    try:
        checksums = model_checksums(pg) if selection.state is not None else None
        parts = split_checksums(pg)
        selected = apply(selection, graph, project, report, checksums, parts)
    except SelectorError as err:
        report.extend([err.diagnostic])
        return None

    units = build_units(project, graph)
    unit_ids: dict[str, list[str]] = {uid: [] for uid in project.models}
    for unit in units.values():
        for uid in unit.nodes:
            unit_ids[uid].append(unit.unit_id)

    refs: dict[str, list[str]] = {}
    for m in project.models.values():
        refs.setdefault(m.site.file, []).append(m.entry.python)
    sql = {f: sql_records((loaded.project_dir / f).read_bytes(), r) for f, r in refs.items()}
    naming: NamingStrategy = bound.plugins["naming"].create()
    engine = bound.plugins.get("engines")
    caps = None if engine is None else engine.spec.capabilities
    engine_dialect = caps.sql_dialect if isinstance(caps, EngineCapabilities) else None
    nodes: dict[str, PlanNode] = {}
    for uid, m in project.models.items():
        body, raw = _body(pg, m)
        persisted = m.config.materialized != "ephemeral"
        config = _config(m)
        nodes[uid] = PlanNode(
            unique_id=uid,
            name=m.name,
            file=m.file,
            line=m.site.line,
            materialized=m.config.materialized,
            body=body,
            inputs={alias: b.unique_id for alias, b in m.inputs.items()},
            relation=_relation(naming, m.name, m.config, identity) if persisted else None,
            unit_ids=tuple(sorted(unit_ids[uid])),
            config=config,
            tags=tuple(m.config.tags),
            checksum=node_checksum(config, raw, m.entry.columns, m.entry.data_tests),
            columns=None if m.entry.columns is None else tuple(m.entry.columns),
            data_tests=None if m.entry.data_tests is None else tuple(m.entry.data_tests),
            checksums=parts[uid],
            checksum_version=CHECKSUM_VERSION,
            sql=sql[m.site.file][m.entry.python],
            reads=tuple(sorted(m.reads)) or None,
            column_lineage=None
            if lineage is None
            else _lineage(
                m, sql[m.site.file][m.entry.python], project.models, engine_dialect, lineage
            ),
        )
    sources = {
        uid: PlanSource(
            unique_id=uid,
            name=s.name,
            file=s.file,
            format=s.config.format,
            location=s.config.location,
            table=s.config.table,
            options=s.config.options,
            tags=tuple(s.config.tags),
        )
        for uid, s in project.sources.items()
    }

    plugins: dict[str, PluginInfo] = {}
    for group, plugin in sorted(bound.plugins.items()):
        entry = next((e for e in registry.entries(group) if e.kind == plugin.kind), None)
        plugins[group] = PluginInfo(
            kind=plugin.kind,
            distribution=entry.distribution if entry else "",
            version=entry.version if entry else "",
        )
    renderer = bound.plugins.get("renderers")
    env_vars = sorted({(r.name, r.default_used) for r in project.interpolations if r.kind == "env"})
    metadata: dict[str, Any] = {
        "pipeloom_version": __version__,
        "plugins": plugins,
        "config_version": loaded.config.config_version,
        "plan_hash": "",
        "project": project.name,
        "target": bound.target,
        "boundary": boundary or bound.runtime.boundary,
        "python_paths": tuple(loaded.config.python_paths),
        "vars": dict(loaded.vars),
        "env_vars": tuple(EnvVar(name=n, default_used=d) for n, d in env_vars),
        "generated_at": clock.now().strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "invocation_id": invocation_id,
        "deploy": None
        if renderer is None
        else {"kind": renderer.kind, **renderer.options.model_dump(mode="json")},
    }
    plan = Plan(
        metadata=PlanMetadata(**metadata),
        nodes=dict(sorted(nodes.items())),
        sources=dict(sorted(sources.items())),
        units=units,
        parent_map=dict(sorted(graph.parents.items())),
        child_map=dict(sorted(graph.children.items())),
        selection=PlanSelection(
            select=selection.select, exclude=selection.exclude, selected=tuple(sorted(selected))
        ),
    )
    digest = compute_plan_hash(plan)
    return plan.model_copy(
        update={"metadata": plan.metadata.model_copy(update={"plan_hash": digest})}
    )
