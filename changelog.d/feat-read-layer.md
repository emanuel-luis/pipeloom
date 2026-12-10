### Added

- A read layer in `pipeloom.artifacts`, re-exported from `pipeloom.api` (`ArtifactReader`, `catalog`, `EventPage`): manifest, run_results, events by byte offset, finished runs and a node catalog. `docs generate` and `runs --artifacts` read through it ([ADR-0075](https://emanuel-luis.github.io/pipeloom/latest/adr/0075-read-layer/)).
- `pipeloom.unit_graph/1` units carry optional `file`, `line` and `group_by` (`folder`, `tag`).
