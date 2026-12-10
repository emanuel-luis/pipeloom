"""The Spark engine passes the engine contract on Iceberg tables (ADR-0064): a Hadoop catalog
always, and a REST catalog when PIPELOOM_TEST_ICEBERG_REST names one (CI starts it in a container)."""

from __future__ import annotations

import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from pipeloom.engine.protocols import Catalog
from pipeloom.engine.types import Column, WriteConfig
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

    def test_replace_partitions_rewrites_only_the_replaced_partition(
        self, h: EngineHarness, tmp_path: Path, iceberg_spark: Any
    ) -> None:
        schema = (Column("part", "string"), Column("v", "int64"))
        seed = ({"part": "a", "v": 1}, {"part": "b", "v": 2}, {"part": "c", "v": 3})
        by_part = ("part",)
        with self.session(h, tmp_path) as s:
            self.put(
                s,
                h,
                "t_rp_files",
                seed,
                schema,
                WriteConfig("overwrite", partition_by=by_part),
                "seed",
            )
            cfg = WriteConfig("replace_partitions", partition_by=by_part)
            self.put(s, h, "t_rp_files", ({"part": "a", "v": 9},), schema, cfg, "r:a")
        row = iceberg_spark.sql(
            "SELECT summary FROM hadoop.main.t_rp_files.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).first()
        assert row["summary"]["deleted-data-files"] == "1"
        assert row["summary"]["added-data-files"] == "1"

    def test_replace_partitions_after_the_partition_spec_evolved(
        self, h: EngineHarness, tmp_path: Path, iceberg_spark: Any
    ) -> None:
        """An unpartitioned table that gains a partition field still holds files of the old spec."""
        schema = (Column("part", "string"), Column("v", "int64"))
        seed = ({"part": "a", "v": 1}, {"part": "a", "v": 2}, {"part": "b", "v": 3})
        with self.session(h, tmp_path) as s:
            self.put(s, h, "t_rp_evolved", seed, schema, WriteConfig("overwrite"), "seed")
            iceberg_spark.sql("ALTER TABLE hadoop.main.t_rp_evolved ADD PARTITION FIELD part")
            cfg = WriteConfig("replace_partitions", partition_by=("part",))
            result = self.put(s, h, "t_rp_evolved", ({"part": "a", "v": 9},), schema, cfg, "r:a")
            rows = self.table_rows(s, h, "t_rp_evolved")
        assert sorted((r["part"], r["v"]) for r in rows) == [("a", 9), ("b", 3)]
        assert result.rows_deleted == 2

    @pytest.mark.parametrize("dropped", [True, False])
    def test_a_crashed_retype_is_finished_before_the_next_write(
        self, h: EngineHarness, tmp_path: Path, iceberg_spark: Any, dropped: bool
    ) -> None:
        """Crash states of the copy-through retype: after DROP (rename it) and before DROP."""
        old = (Column("k", "int64"), Column("v", "string"))
        new = (Column("k", "int64"), Column("v", "int64"))
        name = f"t_retype_{dropped}"
        table = f"hadoop.main.{name}"
        with self.session(h, tmp_path) as s:
            self.put(s, h, name, ({"k": 1, "v": "10"},), old, WriteConfig("overwrite"), "seed")
            iceberg_spark.sql(f"ALTER TABLE {table} ADD COLUMN `__pipeloom_retype_v` bigint")
            if dropped:
                iceberg_spark.sql(f"UPDATE {table} SET `__pipeloom_retype_v` = CAST(v AS bigint)")
                iceberg_spark.sql(f"ALTER TABLE {table} DROP COLUMN v")
            self.put(s, h, name, ({"k": 2, "v": 20},), new, WriteConfig("append"), "r:next")
            rows = self.table_rows(s, h, name)
        assert sorted((r["k"], r["v"]) for r in rows) == [(1, 10), (2, 20)]
        assert iceberg_spark.table(table).columns == ["k", "v"]


@pytest.mark.skipif(not ICEBERG_REST_URI, reason="set PIPELOOM_TEST_ICEBERG_REST to a REST catalog")
class TestIcebergRest(EngineContract):
    @pytest.fixture
    def engine_factory(
        self, iceberg_spark: Any, harness_factory: Factory
    ) -> Callable[[Path], EngineHarness]:
        return lambda tmp_path: harness_factory(iceberg_spark, IcebergCatalog("rest"), tmp_path)
