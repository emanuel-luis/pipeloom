"""`ctx.read` and `ctx.spark` at run time (ADR-0069 point 4): which input an argument names."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

from pipeloom.config.reads import match_spark_name


class UndeclaredReadError(Exception):
    """`ctx.read` or `ctx.spark` named a model or source that is not an input (PLX123)."""


def read_alias(arg: Any, inputs: Mapping[str, str], project: str) -> str:
    """The alias `ctx.read(arg)` reads: the alias itself for a string, or the alias bound to
    the source id of a `source(group, table)`."""
    if isinstance(arg, str):
        if arg in inputs:
            return arg
        raise UndeclaredReadError(f"ctx.read('{arg}') names no input of the model")
    group, table = getattr(arg, "group", None), getattr(arg, "table", None)
    if not isinstance(group, str) or not isinstance(table, str):
        raise TypeError(f"ctx.read takes a name or source(...), not {type(arg).__name__}")
    sid = f"source.{project}.{group}.{table}"
    for alias, uid in inputs.items():
        if uid == sid:
            return alias
    raise UndeclaredReadError(
        f"ctx.read(source('{group}', '{table}')) is not an input of the model"
    )


def spark_alias(
    name: str,
    inputs: Mapping[str, str],
    models: Iterable[str],
    sources: Iterable[str],
    own: str,
) -> str | None:
    """The alias a `ctx.spark` table name resolves to, as the compiler resolved it, or None to
    pass it through. A model or source of the project that is not an input raises, so a missed
    read never falls back to another table with the same name."""
    found = match_spark_name(name, inputs, models, sources, own)
    if found is None:
        return None
    if found.kind == "alias":
        return found.value
    if found.kind == "ambiguous":
        raise UndeclaredReadError(f"'{name}' matches several source tables")
    prefix = "model" if found.kind == "model" else "source"
    uid_suffix = f".{found.value}"
    for alias, uid in inputs.items():
        if uid.startswith(prefix + ".") and uid.endswith(uid_suffix):
            return alias
    raise UndeclaredReadError(
        f"ctx.spark names {prefix} '{found.value}', not an input of the model"
    )


def reader(
    frames: Callable[[str], Any], inputs: Mapping[str, str], project: str
) -> Callable[[Any], Any]:
    """The `ModelContext._read` callback: the prepared frame of the alias an argument names."""

    def read(arg: Any) -> Any:
        return frames(read_alias(arg, inputs, project))

    return read
