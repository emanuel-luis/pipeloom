"""The sources command group: `sources freshness` (ADR-0057)."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import click

from pipeloom.api import Project, ProjectOptions
from pipeloom.cli._events import Invocation
from pipeloom.cli._options import log_format_option, plugin_option, project_options, target_option


@click.group()
def sources() -> None:
    """Commands on the project's sources."""


@sources.command()
@project_options
@target_option
@plugin_option
@click.option(
    "--output",
    type=click.Choice(["text", "json"]),
    default="text",
    show_default=True,
    help="Tab-separated lines (source, status, age in seconds, max age), or JSON.",
)
@log_format_option
def freshness(
    project_dir: Path,
    vars_: dict[str, Any],
    target: str | None,
    plugins: tuple[str, ...],
    output: str,
    log_format: str,
) -> None:
    """Check how old the newest row of each source with a `freshness` block is.

    Exit codes: 0 every source is fresh, 1 a source is stale or cannot be read, 2 usage error.
    """
    opts = ProjectOptions(
        project_dir=project_dir, target=target, vars=vars_, plugins=plugins, env=os.environ
    )
    inv = Invocation("sources", log_format)
    project = Project(opts, invocation_id=inv.invocation_id)
    outcome = project.source_freshness()
    if output == "json":
        doc = [
            {
                "source": r.source,
                "status": r.status,
                "age_seconds": r.age_seconds,
                "max_age": r.max_age,
            }
            for r in outcome.rows
        ]
        click.echo(json.dumps(doc, indent=2))
    else:
        for r in outcome.rows:
            age = "" if r.age_seconds is None else f"{r.age_seconds:g}"
            click.echo(f"{r.source}\t{r.status}\t{age}\t{r.max_age}")
    inv.finish(outcome.diagnostics, outcome.exit_code, bound=project.bind().value)
