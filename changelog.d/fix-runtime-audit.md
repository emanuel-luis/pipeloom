### Fixed

- A timeout or cancel of the unit that computes a shared ephemeral model is no longer cached for the other units that inline it, so they recompute it instead of being recorded as timed out or cancelled.
- `--skip-unchanged` no longer walks `.venv`, `.git` and `site-packages` when it digests the project's Python files (38 s down to 0.04 s on this repository), and digests each local source once per run.
- The run manifest and the `compile` manifest are written atomically, and the run manifest only after the run lock is held, so a duplicate `--run-id` cannot truncate it under running unit children.
- Finalizing copies the root `manifest.json` and `run_results.json` through unique temp names with the Windows retry, so two runs sharing an artifacts root no longer collide; the `artifact.written` hash is taken from the run's own files.
- The lineage cache keeps only the entries used by the last compile instead of growing forever.
- `+selector` and `selector+` walk the graph once for all matched nodes instead of once per node.
