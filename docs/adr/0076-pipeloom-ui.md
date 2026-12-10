# ADR-0076: pipeloom-ui, a read-only local viewer

Architecture: [Section 8, CLI](../internals.md#8-execution-and-scheduler). Roadmap 1.8 (ships as 1.8.x). The MCP server and the read layer are separate items of 1.8; this ADR does not depend on them.

## Context

- The roadmap moves `pipeloom ui` from 1.1 to 1.8.x. It must be GET only, listen on 127.0.0.1, show a run picker, the DAG colored by the last run and an event tail, export a static copy, guard paths and never import user code.
- A viewer that runs on a developer machine is reachable by any web page the developer opens. DNS rebinding and cross-origin requests are the threats, as are path traversal on Windows through the run id and artifact text that carries markup.
- The read layer in `pipeloom.artifacts` is a separate 1.8 item and is not merged yet. The UI must not wait for it.

## Options

- **Server.**
  - A web framework (FastAPI, Flask, aiohttp). Rejected: a new dependency tree for six GET routes, and a framework that would be a larger attack surface than the code it serves.
  - `http.server.ThreadingHTTPServer` from the standard library. Chosen. It handles one request per thread, which is enough for one local user, and the handler defines every method explicitly.
- **Where the code lives.** A separate distribution `pipeloom-ui` (extra `pipeloom[ui]`), registered through the `pipeloom.commands` entry point, so the core stays free of it. An import-linter contract keeps the core from importing `pipeloom_ui`.
- **How data is read.** Straight from the artifact files (manifest, run_results, events) with `json`. Nothing is imported from the project, so no model code runs. When the read layer lands, the store can move onto it without changing the routes.
- **Front end.** One static page and one script, no build step, no external assets. The script builds DOM nodes with `textContent` only, so artifact text is data.

## Decision

1. **Methods.** Only `do_GET` serves. HEAD, POST, PUT, DELETE, PATCH, OPTIONS, TRACE and CONNECT return 405 with `Allow: GET`. A test asserts that every `do_*` other than `do_GET` is the deny handler.
2. **Binding and identity checks.** The socket binds 127.0.0.1 on a free port (or `--port`). The `Host` header must be `127.0.0.1:<port>` or `localhost:<port>`, and an `Origin` header, when sent, must be `http://` plus one of those. Anything else is 403. No CORS header is ever sent, so a browser blocks cross-origin reads.
3. **Session token.** `secrets.token_urlsafe(24)` is the first path segment of every route and is printed in the URL. A wrong or missing token is 404, compared in constant time. The server does not log request lines, because they hold the token.
4. **Path guard.** The run id in a URL must match `[A-Za-z0-9][A-Za-z0-9_.-]{0,127}`, contain no `..`, end in no dot and not start with a reserved Windows device name (CON, PRN, AUX, NUL, COM0-9, LPT0-9, with or without an extension). It must then equal, exactly, a folder name returned by listing `runs/`, so a case-insensitive file system never answers for another spelling. The resolved folder must be a direct child of `runs/`. Decoded path segments with a slash, backslash or NUL are 404. No route takes a file path: assets are two fixed names. Every failure is 404 and never reveals which check failed. A corpus test (drive letters, backslashes, UNC, reserved names, case, trailing dots, alternate data streams, encoded dots) and a Hypothesis fuzz test assert 404.
5. **Response headers.** `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer` and a CSP with `default-src 'none'`, scripts from self only, no framing.
6. **Routes** (under the token): `/`, `/app.js`, `api/runs`, `api/run/<id>/graph`, `api/run/<id>/events?offset=N` (500 events per page, polled every two seconds), `api/diff?a=&b=` (nodes added, removed or changed between two manifests, with the checksum parts that moved). The graph carries each node's result row, which holds partition keys, schema changes, expectations and warnings, and its upstream and downstream ids, so partitions, anomalies and lineage are visible on the node.
7. **Artifacts root.** `--artifacts` (default `target`) names the folder that holds `runs/`. The command does not load the project, so it cannot import models. Projects with a custom `artifacts.root` pass it.
8. **Export.** `pipeloom ui export OUT` writes `index.html`, `app.js` and `data.js` (all runs, graphs and the first 500 events per run as one script assignment), so the copy opens from `file://`. OUT must be empty or missing (exit 2). Diff is not available in the export.
9. **Compatibility.** Additive: a new distribution, an optional extra and a command added through `pipeloom.commands`. No artifact or config field changes. No diagnostic code is added.

## Consequences

- One request thread per connection and whole-file reads are fine for local use; large event logs are paged. A viewer for a shared host would need a different design.
- The store reads the files the CLI writes. A schema change in an artifact needs a change here, until the read layer replaces it.
- The event tail keeps one line cursor per events file, passed to and from the browser as an opaque string, and orders new events by (ts, seq), because every invocation writes its own file.
- `ui export` shows counts and schema only: watermark values, error text and event data are dropped unless `--include-values` is passed (roadmap, data leaks).

Provenance: designed from this project's artifact layout and the public Python `http.server` documentation and OWASP guidance on DNS rebinding; no code was copied.
