# ADR-0065: Language server

- Status: Accepted
- Date: 2026-12-06

## Context

Roadmap 1.10 wants the editor to know the project: diagnostics, go to a model, hover and completion.
`pipeloom validate` already produces located diagnostics, and discovery already knows every model, its
file, line and decorator arguments.

## Decision

1. A new distribution `pipeloom-lsp` (workspace member, extra `lsp`, command `pipeloom-lsp`) built on
   pygls 2. The core never imports it or pygls (import-linter contract). No new diagnostic codes: the
   server publishes the catalog codes as they are.
2. Diagnostics are published on save only. The server runs `Project.validate()` for the project that holds
   the saved file and publishes per file; files that had findings and have none now get an empty list.
   Validation on every keystroke would import user modules repeatedly.
3. Definition, hover and completion use discovery results (`DiscoveredModel`) and the Python AST of the
   open buffer, so they work while the project has errors. The index is rebuilt on save and built lazily on
   the first request.
4. A parameter resolves through the decorator's `inputs` mapping first (a `ref` names the model, a source
   gives no definition), then by its own name. The name inside `ref("...")` resolves directly.
5. Completion offers model names inside `ref("...` and in a one-line `def` parameter list. Multi-line
   signatures are not completed.
6. URIs: the server converts with its own helpers, not the host OS, so Windows drive-letter URIs
   (`file:///c%3A/x`, `file:///C:/x`, UNC) behave the same on every platform. URIs it sends use the
   lowercase drive and encoded colon that VS Code uses.
7. The project is the nearest ancestor folder with `pipeloom.yml`.
8. The target is read from initializationOptions (`target`), else the usual environment variable and `default_target`. Without a target no model is indexed (PLR207 is published).
9. Known ceiling: columns from the AST are UTF-8 byte offsets, LSP wants UTF-16; they agree for ASCII.

## VS Code extension: deferred

The roadmap allows a separate repository or deferral. The extension is deferred: it brings an npm toolchain,
a Marketplace publisher and tokens outside the current release path, and any generic LSP client or the
JSON Schema settings that `pipeloom init` writes cover the need meanwhile. Revisit when users ask for
one-click install.

## Testing

A pygls client starts the server as a subprocess on stdio and drives all four features on a copy of
`tests/fixtures/shop`. URI helpers have unit tests with drive-letter cases.

Provenance: clean room, designed from the public Language Server Protocol specification and the pygls documentation. No code from other projects was used.
