"""The `pipeloom openlineage` command group, added through the `pipeloom.commands` entry point."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any, Final, cast

import click
from openlineage.client.serde import Serde

from pipeloom.api import Project, ProjectOptions
from pipeloom.artifacts.layout import RunPaths
from pipeloom.cli._events import Invocation
from pipeloom.cli._options import log_format_option, plugin_option, project_options, target_option
from pipeloom.diagnostics import Report
from pipeloom.events.model import Event
from pipeloom.runtime.run import artifacts_root
from pipeloom_openlineage.sink import replay
from pipeloom_openlineage.spec import OpenLineageOptions

_RUN_ID: Final = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


def _events(paths: RunPaths) -> list[Event]:
    found: list[Event] = []
    for path in sorted((paths.run_dir / "events").glob("*.jsonl")):
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                found.append(Event.model_validate(json.loads(line)))
    return sorted(found, key=lambda e: (e.ts, e.seq))


@click.group()
def openlineage() -> None:
    """OpenLineage commands."""


@openlineage.command("export")
@click.option("--run", "run_id", required=True, metavar="RUN_ID", help="The run to export.")
@click.option(
    "--output",
    "out",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Write the events to this file instead of stdout.",
)
@click.option(
    "--namespace",
    default=None,
    help="Job namespace; {project} and {target} are filled in. Default: the openlineage sink's "
    "namespace in pipeloom.yml, else pipeloom.{target}.",
)
@click.option(
    "--dataset-namespace",
    default=None,
    help="Namespace of catalog relations. Default: the openlineage sink's dataset_namespace.",
)
@log_format_option
@plugin_option
@target_option
@project_options
def export(
    run_id: str,
    out: Path | None,
    namespace: str | None,
    dataset_namespace: str | None,
    log_format: str,
    plugins: tuple[str, ...],
    target: str | None,
    project_dir: Path,
    vars_: dict[str, Any],
) -> None:
    """Write a finished run as OpenLineage run events, one JSON object per line.

    Replays the run's saved events and manifest through the OpenLineage sink, so the output
    matches what the sink sent live. Exit 1 when the run has no manifest (PLX118).
    """
    inv = Invocation("openlineage export", log_format)
    project = Project(
        ProjectOptions(
            project_dir=project_dir, target=target, vars=vars_, plugins=plugins, env=os.environ
        ),
        invocation_id=inv.invocation_id,
    )
    outcome = project.bind()
    bound = outcome.value
    if bound is None:
        inv.finish(outcome.diagnostics, 1)
        return
    for sink in bound.sinks:
        if sink.kind == "openlineage":
            opts = cast(OpenLineageOptions, sink.options)
            namespace = namespace or opts.namespace
            dataset_namespace = dataset_namespace or opts.dataset_namespace
            break
    namespace = namespace or OpenLineageOptions().namespace
    paths = RunPaths(artifacts_root(bound, project_dir), run_id)
    if not _RUN_ID.fullmatch(run_id) or not paths.manifest.is_file():
        report = Report()
        report.add(
            "PLX118",
            f"run {run_id} not found",
            hint="list the runs with pipeloom runs ls --artifacts",
        )
        inv.finish([*outcome.diagnostics, *report.sorted()], 1, bound=bound)
        return
    manifest = json.loads(paths.manifest.read_text(encoding="utf-8"))
    ol_events = replay(
        manifest,
        project_dir.resolve(),
        _events(paths),
        namespace=namespace,
        dataset_namespace=dataset_namespace,
    )
    lines = [Serde.to_json(e) for e in ol_events]
    if out is None:
        for line in lines:
            click.echo(line)
    else:
        out.write_text("".join(f"{line}\n" for line in lines), encoding="utf-8")
    inv.finish(outcome.diagnostics, 0, bound=bound)
