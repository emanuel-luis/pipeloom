"""A pygls client drives the server on a copy of the shop fixture."""

from __future__ import annotations

import asyncio
import shutil
import sys
from pathlib import Path

from lsprotocol import types
from pygls.lsp.client import LanguageClient

from pipeloom_lsp.uri import uri_from_path

SHOP = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "shop"


def _uri(path: Path) -> str:
    return uri_from_path(path.as_posix())


def _open(client: LanguageClient, path: Path) -> str:
    uri = _uri(path)
    client.text_document_did_open(
        types.DidOpenTextDocumentParams(
            types.TextDocumentItem(uri, "python", 1, path.read_text(encoding="utf-8"))
        )
    )
    return uri


async def _session(project: Path) -> dict[str, object]:
    out: dict[str, object] = {}
    published: dict[str, list[types.Diagnostic]] = {}
    client = LanguageClient("test", "0")

    @client.feature(types.TEXT_DOCUMENT_PUBLISH_DIAGNOSTICS)  # type: ignore[untyped-decorator]
    def on_diagnostics(_: LanguageClient, params: types.PublishDiagnosticsParams) -> None:
        published[params.uri] = list(params.diagnostics)

    await client.start_io(sys.executable, "-m", "pipeloom_lsp")
    await client.initialize_async(
        types.InitializeParams(
            capabilities=types.ClientCapabilities(),
            root_uri=_uri(project),
            initialization_options={"target": "ci"},
        )
    )
    client.initialized(types.InitializedParams())

    fct = project / "models/marts/fct_orders.py"
    rpt = project / "models/marts/rpt_revenue.py"
    top = project / "models/marts/top_customers.py"
    fct_uri, rpt_uri, top_uri = _open(client, fct), _open(client, rpt), _open(client, top)

    # definition: rpt_revenue's parameter fct_orders -> the model in fct_orders.py (decorator on line 6)
    out["definition"] = await client.text_document_definition_async(
        types.DefinitionParams(types.TextDocumentIdentifier(rpt_uri), types.Position(6, 28))
    )
    # definition through the inputs mapping: alias "payments" -> stg_payments
    out["alias"] = await client.text_document_definition_async(
        types.DefinitionParams(types.TextDocumentIdentifier(fct_uri), types.Position(10, 42))
    )
    out["hover"] = await client.text_document_hover_async(
        types.HoverParams(types.TextDocumentIdentifier(rpt_uri), types.Position(6, 28))
    )
    # completion inside a def parameter list
    out["completion"] = await client.text_document_completion_async(
        types.CompletionParams(types.TextDocumentIdentifier(top_uri), types.Position(8, 18))
    )

    # diagnostics on save: break a reference, save, then fix it and save again
    good = rpt.read_text(encoding="utf-8")
    rpt.write_text(good.replace("fct_orders: Any", "missing_model: Any"), encoding="utf-8")
    client.text_document_did_save(
        types.DidSaveTextDocumentParams(types.TextDocumentIdentifier(rpt_uri))
    )
    for _ in range(100):
        if any(published.values()):
            break
        await asyncio.sleep(0.2)
    out["errors"] = [d for found in published.values() for d in found]
    rpt.write_text(good, encoding="utf-8")
    client.text_document_did_save(
        types.DidSaveTextDocumentParams(types.TextDocumentIdentifier(rpt_uri))
    )
    for _ in range(100):
        if not any(published.values()):
            break
        await asyncio.sleep(0.2)
    out["cleared"] = not any(published.values())

    await client.shutdown_async(None)
    client.exit(None)
    await client.stop()  # type: ignore[no-untyped-call]
    return out


def test_four_features_on_shop(tmp_path: Path) -> None:
    project = tmp_path / "shop"
    shutil.copytree(SHOP, project)
    out = asyncio.run(asyncio.wait_for(_session(project), 120))

    definition = out["definition"]
    assert isinstance(definition, types.Location)
    assert definition.uri.endswith("/shop/models/marts/fct_orders.py")
    assert definition.range.start.line == 5  # the @model decorator, 0-based

    alias = out["alias"]
    assert isinstance(alias, types.Location)
    assert alias.uri.endswith("/models/staging/stg_payments.py")

    hover = out["hover"]
    assert isinstance(hover, types.Hover)
    assert isinstance(hover.contents, types.MarkupContent)
    assert "fct_orders" in hover.contents.value

    completion = out["completion"]
    assert isinstance(completion, types.CompletionList)
    labels = {i.label for i in completion.items}
    assert {"fct_orders", "stg_orders", "rpt_revenue"} <= labels

    errors = out["errors"]
    assert isinstance(errors, list) and errors
    assert all(d.source == "pipeloom" and str(d.code).startswith("PL") for d in errors)
    assert out["cleared"] is True
