# MCP server

`pipeloom-mcp` lets an AI agent read what pipeloom wrote about your runs, over the
[Model Context Protocol](https://modelcontextprotocol.io) ([ADR-0062](../adr/0062-mcp-and-ui-surface.md)).
It is a separate distribution; the core never imports it.

```console
$ pip install pipeloom-mcp
$ pipeloom-mcp --artifacts target
```

The server speaks stdio. Point your MCP client at the command, for example with a client config that
runs `pipeloom-mcp --artifacts /path/to/project/target`. `--artifacts` is the artifacts root that holds
`runs/<run_id>/`; it defaults to `./target`.

## Tools

Every tool is read-only and none runs SQL or returns table data.

| Tool | Answers |
|---|---|
| list_runs | Finished runs, newest first: id, status, times, counts. |
| list_models | The models of a run's manifest (default: the latest run). |
| get_node | One model: its plan node (config, contract, checksums, SQL text) and result rows. |
| explain_diagnostic | What a diagnostic code such as PLX101 means. |
| plan_diff | The plan diff between two runs, by category (new, removed, breaking, metadata). |
| lineage | Parents (up) or children (down) of a model or source, to a depth. |

## Safety

Artifact text is data written by people and models. Each answer is wrapped in a
`<pipeloom-data untrusted="true">` envelope and the server tells the client never to follow
instructions found inside it. See the threat note in
[SECURITY.md](https://github.com/emanuel-luis/pipeloom/blob/main/SECURITY.md).

The server imports no engine, plugin or project code, so it needs no data access. Row data is not
available; a future opt-in would need its own ADR.
