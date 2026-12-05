"""How a table name in `ctx.spark` resolves (ADR-0069 point 6). The compiler and the runtime
use this one function, so both see the same names.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class NameMatch:
    kind: Literal["alias", "model", "source", "ambiguous"]
    value: str
    """The alias, the model name, or the source name `group.table`; for `ambiguous`, the name."""
    options: tuple[str, ...] = ()
    """The source tables an ambiguous one-part name matches."""


def match_spark_name(
    name: str,
    aliases: Iterable[str],
    models: Iterable[str],
    sources: Iterable[str],
    own: str,
) -> NameMatch | None:
    """A one-part name equal to an alias of the model, else a model (never the model itself),
    else a source table; a two-part name `g.t` that is a declared source table. Case-insensitive,
    as Spark compares identifiers. None passes the name through untouched."""
    parts = name.split(".")
    low = name.lower()
    if len(parts) == 2:
        found = [s for s in sources if s.lower() == low]
        return NameMatch("source", found[0]) if found else None
    if len(parts) != 1:
        return None
    for alias in aliases:
        if alias.lower() == low:
            return NameMatch("alias", alias)
    for model in models:
        if model.lower() == low and model != own:
            return NameMatch("model", model)
    tables = sorted(s for s in sources if s.rsplit(".", 1)[-1].lower() == low)
    if len(tables) == 1:
        return NameMatch("source", tables[0])
    if tables:
        return NameMatch("ambiguous", name, tuple(tables))
    return None
