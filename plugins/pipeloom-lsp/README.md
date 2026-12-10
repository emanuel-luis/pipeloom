# pipeloom-lsp

A language server for [pipeloom](https://github.com/emanuel-luis/pipeloom) projects.

```console
$ pip install "pipeloom[lsp]"
$ pipeloom-lsp          # speaks LSP on stdio
```

- Diagnostics: on save, the project is validated and every finding is published on its file.
- Go to definition: from a model function parameter, or the name in `ref("...")`, to the model.
- Hover: the model's description, materialization, tags and location.
- Completion: model names inside `ref("...")` and in a `def` parameter list.
- File URIs with Windows drive letters (`file:///c%3A/...`) are handled on every platform.

Documentation: https://emanuel-luis.github.io/pipeloom/latest/plugins/lsp/

License: Apache-2.0.
