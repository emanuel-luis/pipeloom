### Changed

- Documentation reorganized by reader need (get started, concepts, guides, integrations, reference, project). New pages: Why pipeloom, an end-to-end tutorial on DuckDB, choosing an engine, a production checklist and a cookbook. `docs/architecture.md` is now a short overview; contributor detail moved to `docs/internals.md`.
- README rewritten around the problem pipeloom solves, with a runnable example, engine and runner tables and a comparison with neighbouring tools.
- Diagrams simplified (at most about eight nodes each) with a style guide in `docs/diagrams/README.md`; new `how-it-works` and `states` diagrams and a terminal image generated from a real run (`make demo-svg`).
- The docs site publishes `/llms.txt` and `/llms-full.txt` (mkdocs-llmstxt). The docs dependency group pins `mkdocs<2` and `mkdocs-material<10`.
