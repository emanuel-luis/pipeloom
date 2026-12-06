# pipeloom-dagster

[Dagster](https://dagster.io) integration for [pipeloom](https://github.com/emanuel-luis/pipeloom): a compiled plan becomes one `multi_asset` per execution unit.

```console
$ pip install "pipeloom[dagster]"
```

```python
# definitions.py
from pipeloom_dagster import definitions

defs = definitions("path/to/project", target="dev")
```

```console
$ dagster dev -f definitions.py
```

- Reads the plan; no model code is imported while Dagster loads it.
- Materializing an asset runs exactly that unit (`pipeloom run --select unit:<id>`).
- Data tests become asset checks. Interval models get time partitions, and one partition runs exactly that window (`--partition-key`).
- Supports `dagster>=1.10,<2`.

Documentation: https://emanuel-luis.github.io/pipeloom/latest/plugins/dagster/

License: Apache-2.0.
