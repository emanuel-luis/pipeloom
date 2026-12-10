### Added

- New distribution `pipeloom-mcp`: a read-only MCP server (stdio) with the tools list_runs, list_models, get_node, explain_diagnostic, plan_diff and lineage. It reads run artifacts only, runs no SQL, returns no table data and wraps artifact text as data ([ADR-0062](docs/adr/0062-mcp-and-ui-surface.md), [guide](docs/plugins/mcp.md)).

### Security

- SECURITY.md has a threat note for the MCP server (prompt injection through artifact text).
