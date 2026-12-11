### Fixed

- The memory engine in `pipeloom.testing` no longer fails at random on Windows when a process-boundary run starts several unit processes at once. Its JSON table store retries a replace or a read that hits a sharing violation from a sibling process, and each process rewrites only the seed tables that changed.
