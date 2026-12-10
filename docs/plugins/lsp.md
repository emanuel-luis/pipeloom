# Language server

`pipeloom-lsp` is a language server for pipeloom projects ([ADR-0065](../adr/0065-language-server.md)). It
speaks LSP on stdio, so any editor with an LSP client can use it.

```console
$ pip install "pipeloom[lsp]"
$ pipeloom-lsp
```

| Feature | What it does |
|---|---|
| Diagnostics | On save, validates the project (layers L0 to L6) and publishes every finding on its file, with the catalog code. Findings that disappear are cleared. |
| Go to definition | From a model function parameter, or the name inside `ref("...")`, to the model's decorator. A parameter follows the `inputs` mapping of its decorator first. |
| Hover | The model's description, materialization, tags and file. |
| Completion | Model names inside `ref("...` and in the parameter list of a `def`. |

The project is the nearest folder above the file that holds `pipeloom.yml`, so a workspace may hold
several. Validation imports dynamic model modules in the server process, as `pipeloom validate` does.
The target comes from the client's initializationOptions (`{"target": "dev"}`); without it, PIPELOOM_TARGET and `default_target` apply as in the CLI. File URIs with Windows drive letters (`file:///c%3A/...`) work on every platform.

A VS Code extension is deferred; see the ADR. Until then, point a generic LSP client at the
`pipeloom-lsp` command, and keep the JSON Schema settings that `pipeloom init` writes.
