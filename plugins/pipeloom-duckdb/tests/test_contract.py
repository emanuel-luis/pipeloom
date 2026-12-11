"""The DuckDB engine passes the engine contract."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from pathlib import Path

import pytest

from pipeloom.engine.types import Namespace, TargetRef, WriteConfig
from pipeloom.testing.contract.engine import EngineContract, EngineHarness
from pipeloom_duckdb.catalog import DuckDBCatalog
from pipeloom_duckdb.engine import DuckDBEngine


class TestDuckDBEngine(EngineContract):
    @pytest.fixture
    def engine_factory(
        self, duckdb_harness: Callable[[Path], EngineHarness]
    ) -> Callable[[Path], EngineHarness]:
        return duckdb_harness


def test_delta_parts_hold_microsecond_timestamps(tmp_path: Path) -> None:
    pytest.importorskip("deltalake")
    catalog = DuckDBCatalog(
        (tmp_path / "wh" / "warehouse.duckdb").as_posix(), (tmp_path / "wh" / "delta").as_posix()
    )
    with DuckDBEngine().session(None, catalog=catalog) as s:  # type: ignore[arg-type]
        catalog.ensure_namespace(Namespace(None, "main"))
        rel = s.relation(s.query("SELECT TIMESTAMP_NS '2026-01-02 03:04:05' AS ts"))  # type: ignore[attr-defined]
        s.materializer("append").materialize(
            rel, TargetRef(None, "main", "t"), WriteConfig("append"), "r:1"
        )
        part = next((tmp_path / "wh" / "delta").rglob("*.parquet")).as_posix()
        got = s.rows(f"SELECT converted_type FROM parquet_schema('{part}') WHERE name = 'ts'")  # type: ignore[attr-defined]
    assert got[0][0] == "TIMESTAMP_MICROS"


def test_delta_write_ignores_a_scratch_table_left_in_the_catalog(tmp_path: Path) -> None:
    """A killed process leaves its scratch table in the database file; the counter restarts at
    zero in the next process, so the name must not collide."""
    pytest.importorskip("deltalake")
    catalog = DuckDBCatalog(
        (tmp_path / "wh" / "warehouse.duckdb").as_posix(), (tmp_path / "wh" / "delta").as_posix()
    )
    with DuckDBEngine().session(None, catalog=catalog) as s:  # type: ignore[arg-type]
        catalog.ensure_namespace(Namespace(None, "main"))
        for i in range(10):
            s.execute(f"CREATE TABLE __pipeloom_scratch{i} (x INTEGER)")  # type: ignore[attr-defined]
        rel = s.relation(s.query("SELECT 1 AS id"))  # type: ignore[attr-defined]
        result = s.materializer("append").materialize(
            rel, TargetRef(None, "main", "t"), WriteConfig("append"), "r:1"
        )
    assert result.rows_written == 1


class TestDuckDBDelta(EngineContract):
    """The same cells on Delta targets (ADR-0063)."""

    @pytest.fixture(autouse=True)
    def _deltalake(self) -> None:
        pytest.importorskip("deltalake")

    @pytest.fixture
    def engine_factory(
        self, duckdb_harness: Callable[[Path], EngineHarness]
    ) -> Callable[[Path], EngineHarness]:
        def make(tmp_path: Path) -> EngineHarness:
            h = duckdb_harness(tmp_path)
            catalog = DuckDBCatalog(
                (tmp_path / "wh" / "warehouse.duckdb").as_posix(),
                (tmp_path / "wh" / "delta").as_posix(),
            )
            return dataclasses.replace(h, catalog=catalog)

        return make
