"""The DuckDB engine passes the engine contract."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from pathlib import Path

import pytest

from pipeloom.testing.contract.engine import EngineContract, EngineHarness
from pipeloom_duckdb.catalog import DuckDBCatalog


class TestDuckDBEngine(EngineContract):
    @pytest.fixture
    def engine_factory(
        self, duckdb_harness: Callable[[Path], EngineHarness]
    ) -> Callable[[Path], EngineHarness]:
        return duckdb_harness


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
