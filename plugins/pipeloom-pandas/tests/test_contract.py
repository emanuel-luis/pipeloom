"""The pandas engine passes the engine contract."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipeloom.builtins.filesystem import FilesystemCatalog
from pipeloom.engine.protocols import EngineSession
from pipeloom.engine.types import Namespace, Relation, Schema, TargetRef, WriteConfig
from pipeloom.testing import reference
from pipeloom.testing.contract.engine import EngineContract, EngineHarness
from pipeloom_pandas import io
from pipeloom_pandas.engine import PandasEngine

Rows = Sequence[Mapping[str, Any]]


def _frame(rows: Rows, schema: Schema) -> pd.DataFrame:
    arrow = pa.schema([(c.name, io.arrow_type(c.dtype)) for c in schema])
    table = pa.Table.from_pylist([dict(r) for r in rows], schema=arrow)
    return table.to_pandas(types_mapper=pd.ArrowDtype)


def harness(tmp_path: Path) -> EngineHarness:
    def write_source(fmt: str, path: Path, rows: Rows, schema: Schema) -> None:
        df = _frame(rows, schema)
        if fmt == "json":
            df.to_json(path, orient="records")
        else:
            io.write(df, fmt, path)

    def to_rows(native: Any) -> list[dict[str, Any]]:
        table = pa.Table.from_pandas(native, preserve_index=False)
        return list(table.to_pylist())

    def failing(session: EngineSession) -> Relation:
        return session.relation(pd.DataFrame({"a": [object()]}))  # parquet cannot store it

    return EngineHarness(
        schema_on_read=True,
        engine=PandasEngine(),
        catalog=FilesystemCatalog(tmp_path / "wh"),
        make_native=_frame,
        update_condition="source.v > target.v",
        expr_cases=(
            ("id > 1", lambda r: None if r["id"] is None else r["id"] > 1),
            ("f < 5.0", lambda r: None if reference.is_null(r["f"]) else r["f"] < 5.0),
        ),
        to_rows=to_rows,
        write_source=write_source,
        failing_relation=failing,
        settings_snapshot=lambda: {
            "string_storage": pd.get_option("mode.string_storage"),
            "max_rows": pd.get_option("display.max_rows"),
        },
    )


class TestPandasEngine(EngineContract):
    @pytest.fixture
    def engine_factory(self) -> Callable[[Path], EngineHarness]:
        return harness


def test_delta_parts_hold_microsecond_timestamps(tmp_path: Path) -> None:
    pytest.importorskip("deltalake")
    catalog = FilesystemCatalog(tmp_path / "wh", format="delta")
    frame = pd.DataFrame({"ts": pd.to_datetime(["2026-01-02 03:04:05"]).astype("datetime64[ns]")})
    with PandasEngine().session(None, catalog=catalog) as s:  # type: ignore[arg-type]
        catalog.ensure_namespace(Namespace(None, "main"))
        s.materializer("append").materialize(
            s.relation(frame), TargetRef(None, "main", "t"), WriteConfig("append"), "r:1"
        )
    part = next((tmp_path / "wh" / "main" / "t").glob("*.parquet"))
    assert str(pq.read_schema(part).field("ts").type) == "timestamp[us]"


class TestPandasDelta(EngineContract):
    """The same cells on Delta tables (ADR-0063)."""

    @pytest.fixture(autouse=True)
    def _deltalake(self) -> None:
        pytest.importorskip("deltalake")

    @pytest.fixture
    def engine_factory(self) -> Callable[[Path], EngineHarness]:
        return lambda tmp_path: dataclasses.replace(
            harness(tmp_path), catalog=FilesystemCatalog(tmp_path / "wh", format="delta")
        )
