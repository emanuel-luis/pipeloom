"""Build the Dagster definitions of a compiled plan (ADR-0066).

No `from __future__ import annotations` here: Dagster compares the `context` annotation to its
class, so a string annotation is refused.
"""

import hashlib
import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final

import dagster as dg
from dagster import AssetExecutionContext

from pipeloom.artifacts.unit_graph import build_unit_graph
from pipeloom.config.models import IntervalConfig
from pipeloom.diagnostics import Report
from pipeloom.plan.identity import asset_path
from pipeloom.plan.manifest import manifest_bytes, read_manifest
from pipeloom.plan.model import Plan, PlanNode, PlanSelection
from pipeloom.runtime import intervals
from pipeloom_dagster.unit import UnitCommand, UnitOutcome, run_unit

DATA_TEST_CODE: Final = "PLQ303"
_CRON: Final = {
    "hour": "0 * * * *",
    "day": "0 0 * * *",
    "week": "0 0 * * 1",  # Monday, as the pipeloom week
    "month": "0 0 1 * *",
    "year": "0 0 1 1 *",
}


def asset_key(plan: Plan, node: PlanNode) -> dg.AssetKey:
    """project, target, then catalog (when set), schema and name of the relation: the parts of
    the canonical dataset identity (ADR-0055)."""
    rel, meta = node.relation, plan.metadata
    if rel is None:
        return dg.AssetKey(list(asset_path(meta.project, meta.target, node.name)))
    path = asset_path(meta.project, meta.target, rel.name, rel.schema, rel.catalog)
    return dg.AssetKey(list(path))


def partitions(interval: IntervalConfig) -> dg.TimeWindowPartitionsDefinition:
    """One partition per window; the key is the pipeloom partition key (ADR-0071)."""
    spec = interval.partition_spec()
    start = intervals.truncate(interval.begin, spec.grain).replace(tzinfo=None)
    return dg.TimeWindowPartitionsDefinition(
        start=start, cron_schedule=_CRON[spec.grain], fmt=spec.format, timezone="UTC"
    )


def _op_name(unit_id: str, taken: set[str]) -> str:
    name = re.sub(r"[^A-Za-z0-9_]", "_", unit_id)
    if name in taken:
        name = f"{name}_{hashlib.sha256(unit_id.encode()).hexdigest()[:8]}"
    taken.add(name)
    return name


def _checks(node: PlanNode, key: dg.AssetKey) -> tuple[list[dg.AssetCheckSpec], dict[str, bool]]:
    specs: list[dg.AssetCheckSpec] = []
    blocking: dict[str, bool] = {}
    for test in node.data_tests or ():
        block = test.on_violation == "fail" and test.blocking is not False
        blocking[test.name] = block
        specs.append(
            dg.AssetCheckSpec(
                name=test.name,
                asset=key,
                blocking=block,
                description=f"pipeloom data test, on_violation: {test.on_violation}",
            )
        )
    return specs, blocking


def _results(
    outcome: UnitOutcome, key: dg.AssetKey, blocking: Mapping[str, bool]
) -> list[dg.AssetCheckResult]:
    found = {
        e["name"]: e
        for e in (outcome.row or {}).get("expectations", ())
        if e.get("scope") == "table"
    }
    out: list[dg.AssetCheckResult] = []
    for name, block in blocking.items():
        sev = dg.AssetCheckSeverity.ERROR if block else dg.AssetCheckSeverity.WARN
        e = found.get(name)
        if e is None:  # no result, no claim: Dagster records the check as not evaluated
            continue
        failed = int(e.get("failed") or 0)
        out.append(
            dg.AssetCheckResult(
                check_name=name,
                asset_key=key,
                passed=failed == 0,
                severity=sev,
                metadata={"evaluated": True, "failed": failed, "kind": str(e.get("kind"))},
            )
        )
    # A failed blocking check ends the step as soon as it is yielded (floor releases stop at the
    # first), so it goes last and every other result is recorded first.
    out.sort(key=lambda r: not r.passed and r.severity == dg.AssetCheckSeverity.ERROR)
    return out


def _asset(
    plan: Plan,
    unit_id: str,
    node: PlanNode,
    key: dg.AssetKey,
    deps: list[dg.AssetKey],
    cmd: UnitCommand,
    name: str,
    retry: dg.RetryPolicy | None,
    retry_on: str,
    env: Mapping[str, str] | None,
) -> dg.AssetsDefinition:
    interval = node.config.incremental.interval if node.config.incremental else None
    pdef = None if interval is None else partitions(interval)
    checks, blocking = _checks(node, key)
    spec = dg.AssetSpec(
        key=key,
        deps=deps,
        partitions_def=pdef,
        metadata={"pipeloom/unit_id": unit_id, "pipeloom/model": node.name},
    )

    @dg.multi_asset(
        name=name, specs=[spec], check_specs=checks, can_subset=False, retry_policy=retry
    )
    def run(context: AssetExecutionContext) -> Any:
        pkey = context.partition_key if pdef is not None and context.has_partition_key else None
        outcome = run_unit(cmd, f"dagster-{context.run.run_id}", pkey, env)
        error = (outcome.row or {}).get("error") or {}
        only_tests = outcome.exit_code == 1 and error.get("code") == DATA_TEST_CODE
        if outcome.exit_code != 0 and not only_tests:
            raise dg.Failure(
                description=f"unit {unit_id} exited {outcome.exit_code}: "
                f"{error.get('code', '')} {error.get('message', '')}".strip(),
                metadata={"output": outcome.output},
                allow_retries=not (
                    error.get("category") == "permanent" and retry_on == "transient"
                ),
            )
        row = outcome.row
        if row is None or row.get("status") == "skipped":
            why = "no attempt file" if row is None else f"skipped: {row.get('skip_reason')}"
            held = (row or {}).get("held_back")
            raise dg.Failure(
                description=f"unit {unit_id} produced nothing ({why})",
                metadata={"output": outcome.output, "held_back": held or []},
            )
        yield dg.MaterializeResult(
            asset_key=key,
            metadata={
                k: row[k]
                for k in ("rows_written", "attempt", "partition_keys", "outcome")
                if row.get(k) is not None
            },
        )
        yield from _results(outcome, key, blocking)

    return run


def _artifacts_root(project_dir: Path, target: str, vars_: Mapping[str, Any], env: Any) -> Path:
    from pipeloom.api import Project, ProjectOptions
    from pipeloom.runtime.run import artifacts_root

    bound = Project(
        ProjectOptions(project_dir=project_dir, target=target, vars=dict(vars_), env=env)
    ).bind()
    return artifacts_root(bound.value, project_dir) if bound.value else project_dir / "target"


def _plan(
    project_dir: Path, target: str, vars_: Mapping[str, Any], env: Any, manifest: Path | None
) -> tuple[Plan, Path]:
    if manifest is not None:
        report = Report()
        plan = read_manifest(manifest, report)
        if plan is None:
            raise ValueError("; ".join(f"{d.code}: {d.message}" for d in report.sorted()))
        return plan, manifest
    from pipeloom.api import Project, ProjectOptions

    out = Project(
        ProjectOptions(project_dir=project_dir, target=target, vars=dict(vars_), env=env)
    ).compile()
    if out.value is None:
        raise ValueError("; ".join(f"{d.code}: {d.message}" for d in out.diagnostics))
    root = _artifacts_root(project_dir, target, vars_, env)
    path = root / "dagster" / f"{out.value.metadata.plan_hash[:16]}.manifest.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(manifest_bytes(out.value, stable=True))
    return out.value, path


def definitions(
    project_dir: str | os.PathLike[str],
    target: str = "dev",
    *,
    manifest: str | os.PathLike[str] | None = None,
    vars: Mapping[str, Any] | None = None,
) -> dg.Definitions:
    """One multi_asset per execution unit of the project, for `target`.

    `manifest` is a file from `pipeloom compile --stable --out`; without it the project is
    compiled here (no model code is imported) and the manifest is written under
    `<artifacts root>/dagster/`. Each materialization runs `pipeloom run --select unit:<id>`
    in a child process.
    """
    proj = Path(project_dir).resolve()
    env = dict(os.environ)
    vars_ = dict(vars or {})
    plan, mpath = _plan(proj, target, vars_, env, None if manifest is None else Path(manifest))
    if plan.metadata.target != target:
        raise ValueError(f"manifest was compiled for target '{plan.metadata.target}'")
    root = _artifacts_root(proj, target, vars_, env)
    # every model is rendered: a manifest read back carries no selection
    whole = PlanSelection(select=(), exclude=(), selected=tuple(plan.nodes))
    graph = build_unit_graph(plan.model_copy(update={"selection": whole}))
    keys = {u.unit_id: asset_key(plan, plan.nodes[u.unique_id]) for u in graph.units}
    taken: set[str] = set()
    assets: list[dg.AssetsDefinition] = []
    for u in graph.units:
        node = plan.nodes[u.unique_id]
        argv = tuple(
            a.replace("{project_dir}", proj.as_posix()).replace("{manifest}", mpath.as_posix())
            for a in u.argv
        )
        cmd = UnitCommand(u.unit_id, argv, root, bool(node.data_tests))
        assets.append(
            _asset(
                plan,
                u.unit_id,
                node,
                keys[u.unit_id],
                [keys[p] for p in u.parents],
                cmd,
                _op_name(u.unit_id, taken),
                dg.RetryPolicy(max_retries=u.retries, delay=u.retry_delay_s) if u.retries else None,
                u.retry_on,
                env,
            )
        )
    # ponytail: vars are baked into the manifest, so units are not given --vars
    return dg.Definitions(assets=assets)
