"""The contract command group: export a model as an ODCS v3 data contract (ADR-0074)."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import click
import yaml

from pipeloom.api import Project, ProjectOptions
from pipeloom.cli._events import Invocation
from pipeloom.cli._options import log_format_option, plugin_option, project_options, target_option
from pipeloom.diagnostics import Report
from pipeloom.quality.odcs import export_contract


@click.group()
def contract() -> None:
    """Data contracts."""


@contract.command("export")
@click.argument("model")
@project_options
@target_option
@plugin_option
@click.option(
    "--output",
    type=click.Choice(["yaml", "json"]),
    default="yaml",
    show_default=True,
    help="Format of the ODCS v3 contract.",
)
@click.option(
    "--out",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Write the contract to this file instead of stdout.",
)
@click.option(
    "--contract-version",
    default="1.0.0",
    show_default=True,
    help="The version field of the contract.",
)
@log_format_option
def export(
    model: str,
    project_dir: Path,
    vars_: dict[str, Any],
    target: str | None,
    plugins: tuple[str, ...],
    output: str,
    out: Path | None,
    contract_version: str,
    log_format: str,
) -> None:
    """Export MODEL's columns and checks as an ODCS v3.1 data contract.

    Mappings ODCS cannot express are skipped with a warning (PLQ355, PLQ356). Exit codes: 0 done,
    1 failure, 2 usage error.
    """
    opts = ProjectOptions(
        project_dir=project_dir, target=target, vars=vars_, plugins=plugins, env=os.environ
    )
    inv = Invocation("contract.export", log_format)
    project = Project(opts, invocation_id=inv.invocation_id)
    bound = project.bind().value
    outcome = project.compile()
    plan = outcome.value
    if plan is None:
        inv.finish(outcome.diagnostics, 1, bound=bound)
        return
    node = next((n for n in plan.nodes.values() if n.name == model), None)
    if node is None:
        raise click.UsageError(f"No model named {model}.")
    doc, lossy = export_contract(node, plan.metadata.project, version=contract_version)
    report = Report()
    report.extend(outcome.diagnostics)
    for item in lossy:
        report.add(item.code, item.message)
    if output == "json":
        text = json.dumps(doc, indent=2, ensure_ascii=False) + "\n"
    else:
        text = yaml.safe_dump(doc, sort_keys=False, allow_unicode=True)
    if out is None:
        click.echo(text, nl=False)
    else:
        path = out if out.is_absolute() else project_dir / out
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(text.encode("utf-8"))
        click.echo(path.as_posix())
    inv.finish(report.sorted(), 0, bound=bound)
