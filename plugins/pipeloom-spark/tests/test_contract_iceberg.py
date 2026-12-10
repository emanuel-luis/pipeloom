"""The Spark engine passes the engine contract on Iceberg tables (ADR-0064): a Hadoop catalog
always, and a REST catalog when PIPELOOM_TEST_ICEBERG_REST names one (CI starts it in a container)."""

from __future__ import annotations

import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from pipeloom.engine.protocols import Catalog
from pipeloom.testing.contract.engine import EngineContract, EngineHarness
from pipeloom_spark.catalog import IcebergCatalog

ICEBERG_REST_URI = os.environ.get("PIPELOOM_TEST_ICEBERG_REST")

pytestmark = [pytest.mark.iceberg, pytest.mark.timeout(600)]

Factory = Callable[[Any, Catalog, Path], EngineHarness]


class TestIcebergHadoop(EngineContract):
    @pytest.fixture
    def engine_factory(
        self, iceberg_spark: Any, harness_factory: Factory
    ) -> Callable[[Path], EngineHarness]:
        return lambda tmp_path: harness_factory(iceberg_spark, IcebergCatalog("hadoop"), tmp_path)


@pytest.mark.skipif(not ICEBERG_REST_URI, reason="set PIPELOOM_TEST_ICEBERG_REST to a REST catalog")
class TestIcebergRest(EngineContract):
    @pytest.fixture
    def engine_factory(
        self, iceberg_spark: Any, harness_factory: Factory
    ) -> Callable[[Path], EngineHarness]:
        return lambda tmp_path: harness_factory(iceberg_spark, IcebergCatalog("rest"), tmp_path)
