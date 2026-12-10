"""`pipeloom ui`: serve the viewer, or `pipeloom ui export` to write it as static files."""

from __future__ import annotations

import json
import webbrowser
from pathlib import Path

import click

from pipeloom_ui.server import UiServer, asset
from pipeloom_ui.store import EVENT_PAGE, Store


@click.group(invoke_without_command=True)
@click.option(
    "--artifacts",
    type=click.Path(file_okay=False, exists=True, path_type=Path),
    default="target",
    show_default=True,
    help="The artifacts root: the folder that holds runs/.",
)
@click.option("--port", type=click.IntRange(0, 65535), default=0, help="Default: a free port.")
@click.option("--open", "open_", is_flag=True, help="Open the URL in the default browser.")
@click.pass_context
def ui(ctx: click.Context, artifacts: Path, port: int, open_: bool) -> None:
    """A read-only viewer for runs: run picker, DAG colored by status, event tail.

    Listens on 127.0.0.1 only. The URL carries a random token; open it as printed.
    """
    ctx.obj = Store(artifacts)
    if ctx.invoked_subcommand is not None:
        return
    server = UiServer(ctx.obj, port)
    click.echo(server.url)
    if open_:
        webbrowser.open(server.url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


@ui.command("export")
@click.argument("out", type=click.Path(file_okay=False, path_type=Path))
@click.option(
    "--include-values",
    is_flag=True,
    help="Keep watermark values, error text and event data (counts and schema only by default).",
)
@click.pass_obj
def export(store: Store, out: Path, include_values: bool) -> None:
    """Write the viewer and its data to OUT; open OUT/index.html (works from file://)."""
    if out.exists() and any(out.iterdir()):
        raise click.UsageError(f"{out} is not empty")
    runs = store.runs()
    data: dict[str, object] = {"api/runs": runs}
    for run in runs:
        run_id = run["run_id"]
        data[f"api/run/{run_id}/graph"] = store.graph(run_id, include_values)
        data[f"api/run/{run_id}/events"] = store.events(run_id, values=include_values)
    out.mkdir(parents=True, exist_ok=True)
    index = asset("index.html").replace(b"<!--DATA-->", b'<script src="data.js"></script>')
    (out / "index.html").write_bytes(index)
    (out / "app.js").write_bytes(asset("app.js"))
    (out / "data.js").write_text(
        "window.PIPELOOM_DATA = " + json.dumps(data) + ";\n", encoding="utf-8"
    )
    click.echo(f"{out / 'index.html'}: {len(runs)} runs, events capped at {EVENT_PAGE} per run")
