"""The polars engine passes the engine contract."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from pipeloom.builtins.filesystem import FilesystemCatalog
from pipeloom.engine.protocols import EngineSession
from pipeloom.engine.types import Namespace, Relation, Schema, TargetRef, WriteConfig
from pipeloom.testing import reference
from pipeloom.testing.contract.engine import EngineContract, EngineHarness
from pipeloom_polars import io
from pipeloom_polars.engine import PolarsEngine

Rows = Sequence[Mapping[str, Any]]


def _frame(rows: Rows, schema: Schema, *, shuffle: bool = False) -> pl.DataFrame:
    dtypes = {c.name: io.polars_dtype(c.dtype) for c in schema}
    df = pl.DataFrame([dict(r) for r in rows], schema=dtypes)
    return df.sample(fraction=1.0, shuffle=True, seed=7) if shuffle and df.height > 1 else df


def _boom(df: pl.DataFrame) -> pl.DataFrame:
    raise RuntimeError("cannot produce rows")


def harness(tmp_path: Path, *, shuffle: bool = False) -> EngineHarness:
    def write_source(fmt: str, path: Path, rows: Rows, schema: Schema) -> None:
        df = _frame(rows, schema, shuffle=shuffle)
        if fmt == "parquet":
            df.write_parquet(path)
        elif fmt == "csv":
            df.write_csv(path)
        elif fmt == "ndjson":
            df.write_ndjson(path)
        else:
            path.write_text(df.write_json(), encoding="utf-8")

    def to_rows(native: Any) -> list[dict[str, Any]]:
        df = native.collect() if isinstance(native, pl.LazyFrame) else native
        return list(df.to_dicts())

    def failing(session: EngineSession) -> Relation:
        return session.relation(pl.LazyFrame({"a": [1]}).map_batches(_boom))

    return EngineHarness(
        schema_on_read=True,
        engine=PolarsEngine(),
        catalog=FilesystemCatalog(tmp_path / "wh"),
        make_native=lambda rows, schema: _frame(rows, schema, shuffle=shuffle).lazy(),
        to_rows=to_rows,
        write_source=write_source,
        failing_relation=failing,
        settings_snapshot=lambda: pl.Config.state(),
        update_condition="source.v > target.v",
        expr_cases=(
            ("id > 1", lambda r: None if r["id"] is None else r["id"] > 1),
            ("f < 5.0", lambda r: None if reference.is_null(r["f"]) else r["f"] < 5.0),
        ),
    )


class TestPolarsEngine(EngineContract):
    @pytest.fixture
    def engine_factory(self) -> Callable[[Path], EngineHarness]:
        return harness


class TestPolarsEngineStreamingShuffled(EngineContract):
    """Row order is unspecified (docs/guide/write-strategies.md). Polars 2 made the streaming
    engine the default and 1.x has it opt-in: force it and shuffle every input, so a hidden
    dependency on row order fails here on any supported polars."""

    @pytest.fixture(autouse=True)
    def _streaming(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("POLARS_ENGINE_AFFINITY", "streaming")

    @pytest.fixture
    def engine_factory(self) -> Callable[[Path], EngineHarness]:
        return lambda tmp_path: harness(tmp_path, shuffle=True)


def _delta_harness(tmp_path: Path) -> EngineHarness:
    return dataclasses.replace(
        harness(tmp_path), catalog=FilesystemCatalog(tmp_path / "wh", format="delta")
    )


def test_delta_parts_hold_microsecond_timestamps(tmp_path: Path) -> None:
    pytest.importorskip("deltalake")
    catalog = FilesystemCatalog(tmp_path / "wh", format="delta")
    frame = pl.DataFrame({"ts": [datetime(2026, 1, 2, 3, 4, 5)]}, schema={"ts": pl.Datetime("ns")})
    with PolarsEngine().session(None, catalog=catalog) as s:  # type: ignore[arg-type]
        catalog.ensure_namespace(Namespace(None, "main"))
        s.materializer("append").materialize(
            s.relation(frame), TargetRef(None, "main", "t"), WriteConfig("append"), "r:1"
        )
    part = next((tmp_path / "wh" / "main" / "t").glob("*.parquet"))
    assert pl.read_parquet_schema(part)["ts"] == pl.Datetime("us")


class TestPolarsDelta(EngineContract):
    """The same cells on Delta tables (ADR-0063)."""

    @pytest.fixture(autouse=True)
    def _deltalake(self) -> None:
        pytest.importorskip("deltalake")

    @pytest.fixture
    def engine_factory(self) -> Callable[[Path], EngineHarness]:
        return _delta_harness
