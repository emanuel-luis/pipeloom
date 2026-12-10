"""A Delta table that polars wrote through delta-rs reads in Spark with the same schema (ADR-0063)."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("deltalake")
pl = pytest.importorskip("polars")

from pipeloom.builtins.filesystem import FilesystemCatalog
from pipeloom.engine.types import Namespace, TargetRef, WriteConfig
from pipeloom_polars.engine import PolarsEngine

pytestmark = pytest.mark.spark


def test_a_polars_table_reads_in_spark_with_the_same_schema(
    classic_spark: Any, tmp_path: Path
) -> None:
    catalog = FilesystemCatalog(tmp_path / "wh", format="delta")
    target = TargetRef(None, "main", "t")
    frame = pl.DataFrame(
        {
            "id": [1, 2],
            "label": ["a", None],
            "f": [1.5, 2.5],
            "ok": [True, False],
            "d": [date(2026, 1, 2), date(2026, 1, 3)],
            "ts": [datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)] * 2,
            "n": [Decimal("12.34"), Decimal("0.10")],
        },
        schema_overrides={
            "ts": pl.Datetime("us", "UTC"),
            "n": pl.Decimal(18, 2),
        },
    )
    with PolarsEngine().session(None, catalog=catalog) as s:  # type: ignore[arg-type]
        catalog.ensure_namespace(Namespace(None, "main"))
        s.materializer("append").materialize(
            s.relation(frame), target, WriteConfig("append"), "r:1"
        )
        s.materializer("append").materialize(
            s.relation(frame), target, WriteConfig("append"), "r:2"
        )
    path = (tmp_path / "wh" / "main" / "t").as_posix()
    df = classic_spark.read.format("delta").load(path)
    assert [(f.name, f.dataType.simpleString()) for f in df.schema.fields] == [
        ("id", "bigint"),
        ("label", "string"),
        ("f", "double"),
        ("ok", "boolean"),
        ("d", "date"),
        ("ts", "timestamp"),
        ("n", "decimal(18,2)"),
    ]
    assert df.count() == 4


def test_a_pandas_nanosecond_timestamp_reads_in_spark(classic_spark: Any, tmp_path: Path) -> None:
    pd = pytest.importorskip("pandas")
    from pipeloom_pandas.engine import PandasEngine

    catalog = FilesystemCatalog(tmp_path / "wh", format="delta")
    frame = pd.DataFrame({"ts": pd.to_datetime(["2026-01-02 03:04:05"]).astype("datetime64[ns]")})
    with PandasEngine().session(None, catalog=catalog) as s:  # type: ignore[arg-type]
        catalog.ensure_namespace(Namespace(None, "main"))
        s.materializer("append").materialize(
            s.relation(frame), TargetRef(None, "main", "t"), WriteConfig("append"), "r:1"
        )
    df = classic_spark.read.format("delta").load((tmp_path / "wh" / "main" / "t").as_posix())
    assert [(f.name, f.dataType.simpleString()) for f in df.schema.fields] == [
        ("ts", "timestamp_ntz")
    ]
    assert df.count() == 1
