### Added

- OpenLineage sink: `sql` job facet from a model's literal `ctx.sql` queries, and the `columnLineage` dataset facet when a manifest node has the optional `column_lineage` ([ADR-0046](docs/adr/0046-openlineage.md) amendment).
- `pipeloom openlineage export --run RUN_ID` writes a finished run as OpenLineage events, one JSON object per line. Added by the pipeloom-openlineage plugin.
