"""The lineage command: where a column comes from (ADR-0060)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import click

from pipeloom.api import Project, ProjectOptions
from pipeloom.cli._events import Invocation
from pipeloom.cli._options import log_format_option, plugin_option, project_options, target_option
from pipeloom.cli.compile import USAGE
from pipeloom.plan.lineage import _sqlglot_version
from pipeloom.plan.model import Plan


def _find(plan: Plan, ref: str) -> tuple[str, str]:
    """The node of `model.column` (the model by name or unique id)."""
    model, _, column = ref.rpartition(".")
    uids = [u for u, n in plan.nodes.items() if model in (u, n.name)]
    if not model or not column:
        raise click.UsageError(f"--column wants MODEL.COLUMN, got '{ref}'")
    if len(uids) != 1:
        raise click.UsageError(f"no single model matches '{model}'")
    return uids[0], column


def _walk(plan: Plan, uid: str, column: str, depth: int, seen: set[tuple[str, str]]) -> list[str]:
    """The lines of one column's upstream tree. A column marked incomplete says why."""
    lineage = plan.nodes[uid].column_lineage
    entry = None if lineage is None else lineage.get(column)
    if entry is None:
        return []
    pad = "  " * depth
    lines = []
    if not entry["complete"]:
        lines.append(f"{pad}(incomplete: {entry.get('reason', 'unknown')})")
    for s in entry["inputs"]:
        if s["kind"] != "DIRECT":
            continue
        target = s.get("node")
        lines.append(f"{pad}{s['input']}.{s['column']}")
        if target in plan.nodes and (target, s["column"]) not in seen:
            lines += _walk(plan, target, s["column"], depth + 1, seen | {(target, s["column"])})
    return lines


@click.command()
@project_options
@target_option
@plugin_option
@log_format_option
@click.option(
    "--column",
    required=True,
    metavar="MODEL.COLUMN",
    help="The output column to trace upstream through the models' literal SQL.",
)
@click.option(
    "--indirect",
    is_flag=True,
    help="Also list the columns that filter, join, group or window the model's rows.",
)
def lineage(
    project_dir: Path,
    vars_: dict[str, Any],
    target: str | None,
    plugins: tuple[str, ...],
    log_format: str,
    column: str,
    indirect: bool,
) -> None:
    """Print the input columns that feed MODEL.COLUMN, followed upstream through every model
    whose SQL is a literal ctx.sql query. Needs the sqlglot extra."""
    if _sqlglot_version() == "":
        raise click.UsageError("lineage needs sqlglot: install the extra, pipeloom[sqlglot]")
    inv = Invocation("lineage", log_format)
    opts = ProjectOptions(
        project_dir=project_dir, target=target, vars=vars_, plugins=plugins, env=os.environ
    )
    project = Project(opts, invocation_id=inv.invocation_id)
    outcome = project.compile(lineage=True)
    diags = outcome.diagnostics
    bound = project.bind().value
    if outcome.value is None:
        inv.finish(diags, 2 if any(d.code in USAGE for d in diags) else 1, bound=bound)
        return
    plan = outcome.value
    uid, col = _find(plan, column)
    node = plan.nodes[uid]
    if node.column_lineage is None:
        raise click.UsageError(f"model '{node.name}' has no literal ctx.sql query to read")
    if col not in node.column_lineage:
        known = ", ".join(sorted(node.column_lineage)) or "none"
        raise click.UsageError(f"'{node.name}' has no column '{col}' in its SQL (columns: {known})")
    click.echo(f"{node.name}.{col}")
    for line in _walk(plan, uid, col, 1, {(uid, col)}):
        click.echo(line)
    if indirect:
        for i in node.column_lineage[col]["inputs"]:
            if i["kind"] == "INDIRECT":
                click.echo(f"  [{i['subtype']}] {i['input']}.{i['column']}")
    inv.finish(diags, 0, bound=bound)
