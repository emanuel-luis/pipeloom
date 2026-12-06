"""The pipeloom language server (ADR-0065)."""

from __future__ import annotations

from pathlib import Path

from lsprotocol import types
from pygls.lsp.server import LanguageServer

from pipeloom.diagnostics import Diagnostic, Severity
from pipeloom_lsp import __version__
from pipeloom_lsp.analysis import (
    PROJECT_FILE,
    Index,
    build_index,
    describe,
    find_project_dir,
    resolve,
    target_at,
    wants_model_names,
)
from pipeloom_lsp.uri import path_from_uri, uri_from_path

_SEVERITY = {
    Severity.ERROR: types.DiagnosticSeverity.Error,
    Severity.WARNING: types.DiagnosticSeverity.Warning,
    Severity.INFO: types.DiagnosticSeverity.Information,
}


class PipeloomServer(LanguageServer):
    def __init__(self) -> None:
        super().__init__("pipeloom-lsp", __version__)
        self.indexes: dict[Path, Index] = {}
        self.published: dict[Path, set[str]] = {}
        self.target: str | None = None
        """The target from initializationOptions; else PIPELOOM_TARGET and default_target apply."""

    def index_for(self, uri: str, *, refresh: bool = False) -> Index | None:
        project_dir = find_project_dir(path_from_uri(uri))
        if project_dir is None:
            return None
        if refresh or project_dir not in self.indexes:
            self.indexes[project_dir] = build_index(project_dir, self.target)
        return self.indexes[project_dir]

    def publish(self, index: Index) -> None:
        by_uri: dict[str, list[types.Diagnostic]] = {}
        for d in index.diagnostics:
            file = (d.location.file if d.location else None) or PROJECT_FILE
            uri = uri_from_path((index.project_dir / file).as_posix())
            by_uri.setdefault(uri, []).append(_to_lsp(d))
        for uri in self.published.get(index.project_dir, set()) - by_uri.keys():
            by_uri[uri] = []  # cleared: no finding left on this file
        self.published[index.project_dir] = {u for u, found in by_uri.items() if found}
        for uri, found in by_uri.items():
            self.text_document_publish_diagnostics(
                types.PublishDiagnosticsParams(uri=uri, diagnostics=found)
            )


def _to_lsp(d: Diagnostic) -> types.Diagnostic:
    line = max((d.location.line or 1) - 1, 0) if d.location else 0
    col = max((d.location.col or 1) - 1, 0) if d.location else 0
    message = d.message + (f"\nhint: {d.hint}" if d.hint else "")
    return types.Diagnostic(
        range=types.Range(types.Position(line, col), types.Position(line, col + 1)),
        message=message,
        severity=_SEVERITY[d.severity],
        code=d.code,
        source="pipeloom",
    )


server = PipeloomServer()


@server.feature(types.INITIALIZE)
def initialize(ls: PipeloomServer, params: types.InitializeParams) -> None:
    options = params.initialization_options
    if isinstance(options, dict) and isinstance(options.get("target"), str):
        ls.target = options["target"]


@server.feature(types.TEXT_DOCUMENT_DID_SAVE)
def did_save(ls: PipeloomServer, params: types.DidSaveTextDocumentParams) -> None:
    index = ls.index_for(params.text_document.uri, refresh=True)
    if index is not None:
        ls.publish(index)


@server.feature(types.TEXT_DOCUMENT_DEFINITION)
def definition(ls: PipeloomServer, params: types.DefinitionParams) -> types.Location | None:
    model = _model_at(ls, params.text_document.uri, params.position)
    if model is None:
        return None
    index = ls.index_for(params.text_document.uri)
    assert index is not None
    pos = types.Position(model.line - 1, model.col - 1)
    uri = uri_from_path((index.project_dir / model.file).as_posix())
    return types.Location(uri, types.Range(pos, pos))


@server.feature(types.TEXT_DOCUMENT_HOVER)
def hover(ls: PipeloomServer, params: types.HoverParams) -> types.Hover | None:
    model = _model_at(ls, params.text_document.uri, params.position)
    if model is None:
        return None
    return types.Hover(types.MarkupContent(types.MarkupKind.Markdown, describe(model)))


@server.feature(types.TEXT_DOCUMENT_COMPLETION)
def completion(ls: PipeloomServer, params: types.CompletionParams) -> types.CompletionList:
    index = ls.index_for(params.text_document.uri)
    doc = ls.workspace.get_text_document(params.text_document.uri)
    lines = doc.source.splitlines()
    line = lines[params.position.line] if params.position.line < len(lines) else ""
    if index is None or not wants_model_names(line[: params.position.character]):
        return types.CompletionList(is_incomplete=False, items=[])
    items = [
        types.CompletionItem(label=name, kind=types.CompletionItemKind.Reference, detail=m.file)
        for name, m in sorted(index.models.items())
    ]
    return types.CompletionList(is_incomplete=False, items=items)


def _model_at(ls: PipeloomServer, uri: str, pos: types.Position):  # type: ignore[no-untyped-def]
    index = ls.index_for(uri)
    if index is None:
        return None
    doc = ls.workspace.get_text_document(uri)
    target = target_at(doc.source, pos.line, pos.character)
    if target is None:
        return None
    path = Path(path_from_uri(uri))
    try:
        rel = path.relative_to(index.project_dir).as_posix()
    except ValueError:
        return None
    return resolve(index, target, rel)


def main() -> None:
    server.start_io()
