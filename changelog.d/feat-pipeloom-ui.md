### Added

- New distribution `pipeloom-ui` (extra `pipeloom[ui]`) and the command `pipeloom ui`: a read-only local viewer with a run picker, the DAG colored by the status of a run, node detail, an event tail and a manifest diff between two runs. It serves GET only on 127.0.0.1, checks Host and Origin, puts a random token in the URL, sends no CORS headers and guards run ids against traversal. `pipeloom ui export OUT` writes a static copy ([ADR-0076](docs/adr/0076-pipeloom-ui.md)).
