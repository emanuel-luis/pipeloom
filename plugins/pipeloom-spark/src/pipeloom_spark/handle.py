"""`ctx.spark` (ADR-0069): a thin wrapper around the Spark session whose `table` and `sql` read
the model's inputs by model or source name, with their physical names."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from pipeloom.engine import sqlnames
from pipeloom.engine.types import ReadSpec, Relation
from pipeloom_spark import sqltext


def sql_name(catalog: Any, spec: ReadSpec) -> str | None:
    """The name Spark SQL reads an input by: the catalog identifier of a table (three-part on
    Unity Catalog), ``delta.`path``` or ``parquet.`path``` for a path, and the Delta path of an
    intermediate model. None for anything else (an ephemeral model, csv, json, ndjson). Views
    use the same mapping."""
    if spec.format == "table" and spec.table is not None:
        ident: str = catalog.ident(spec.table)
        return ident
    if spec.format in ("delta", "parquet") and spec.location is not None:
        return f"{spec.format}.{sqltext.quote_ident(spec.location)}"
    if spec.format == "intermediate" and spec.location is not None:
        return f"delta.{sqltext.quote_ident(spec.location)}"
    return None


class SparkHandle:
    """What a model gets as `ctx.spark`. `table` and `sql` resolve names as the compiler did;
    every other attribute is the session's own."""

    def __init__(
        self,
        spark: Any,
        catalog: Any,
        resolve: Callable[[str], ReadSpec | None],
        read: Callable[[str], Relation],
    ) -> None:
        self._spark = spark
        self._catalog = catalog
        self._resolve = resolve
        self._read = read

    def table(self, name: str) -> Any:
        """The input `name` resolves to, unfiltered; any other name is `SparkSession.table`."""
        if self._resolve(name) is None:
            return self._spark.table(name)
        return self._read(name).native

    def sql(self, query: str, *args: Any, **kwargs: Any) -> Any:
        """`SparkSession.sql` with each table name that resolves to an input replaced by its
        physical name. A query with nothing to replace is passed byte for byte."""

        def physical(name: str) -> str | None:
            spec = self._resolve(name)
            if spec is None:
                return None
            found = sql_name(self._catalog, spec)
            if found is None:
                raise ValueError(
                    f"input '{name}' ({spec.format}) has no Spark SQL name; read it with "
                    "ctx.spark.table or ctx.read"
                )
            return found

        return self._spark.sql(sqlnames.rewrite(query, physical), *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._spark, name)
