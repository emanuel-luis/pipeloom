"""The Dagster definitions of a project, and materializing them in process (ADR-0066)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import polars as pl
import pytest

from pipeloom_dagster import definitions

EXAMPLES = Path(__file__).resolve().parents[3] / "examples"
T0 = datetime(2026, 1, 1, tzinfo=UTC)
PROJECT = """\
config_version: 1
name: shop
python_paths: [models]
sources:
  - name: raw
    tables:
      - {name: events, format: parquet, location: raw}
targets:
  dev:
    engine: {kind: polars}
    catalog: {kind: filesystem, root: wh}
    state: {kind: json, path: .pipeloom/state}
    naming: {kind: none}
"""
MODELS = """\
from pipeloom import model, ref, source


@model(
    inputs={"raw": source("raw", "events")},
    materialized="incremental",
    incremental={
        "input": "raw",
        "interval": {"event_time": "ts", "grain": "day", "begin": "2026-01-01"},
    },
)
def daily(ctx, raw):
    return raw


@model(inputs={"raw": source("raw", "events")}, materialized="table", retries=2, retry_delay=3)
def plain(ctx, raw):
    return raw


@model(retries=1, retry_delay=0)
def broken(ctx):
    raise ValueError("bad data")


@model(retries=1, retry_delay=0, retry_on="any")
def broken_any(ctx):
    raise ValueError("bad data")


@model(
    inputs={"p": ref("plain")},
    materialized="table",
    data_tests=[
        {"name": "id_unique", "check": {"unique": ["id"]}},
        {"name": "id_unique_open", "check": {"unique": ["id"]}, "blocking": False},
        {"name": "id_not_null", "check": {"not_null": ["id"]}},
    ],
)
def checked(ctx, p):
    return p
"""


@pytest.fixture
def project(tmp_path: Path) -> Path:
    (tmp_path / "models").mkdir()
    (tmp_path / "pipeloom.yml").write_text(PROJECT, encoding="utf-8")
    (tmp_path / "models" / "m.py").write_text(MODELS, encoding="utf-8")
    ts = [T0 + timedelta(days=d, hours=h) for d in range(3) for h in (1, 3)]
    (tmp_path / "raw").mkdir()
    frame = pl.DataFrame({"ts": ts, "id": [1, 1, 2, 3, 4, 5]})
    frame.write_parquet(tmp_path / "raw" / "events.parquet")
    return tmp_path


def key(name: str) -> dg.AssetKey:
    return dg.AssetKey(["shop", "dev", "main", name])


def assets_of(defs: dg.Definitions) -> list[dg.AssetsDefinition]:
    return [a for a in defs.assets or () if isinstance(a, dg.AssetsDefinition)]


def ran(project: Path, run_id: str) -> set[str]:
    units = project / "target" / "runs" / f"dagster-{run_id}" / "units"
    return {p.name for p in units.iterdir()} if units.is_dir() else set()


def test_one_asset_per_unit_with_lineage(project: Path) -> None:
    defs = definitions(project, "dev")
    specs = {s.key: s for a in assets_of(defs) for s in a.specs}
    assert set(specs) == {
        key("daily"),
        key("plain"),
        key("checked"),
        key("broken"),
        key("broken_any"),
    }
    assert {d.asset_key for d in specs[key("checked")].deps} == {key("plain")}
    assert specs[key("daily")].partitions_def is not None
    assert specs[key("plain")].partitions_def is None


def test_partition_keys_follow_the_spec(project: Path) -> None:
    defs = definitions(project, "dev")
    spec = next(s for a in assets_of(defs) for s in a.specs if s.key == key("daily"))
    pdef = spec.partitions_def
    assert isinstance(pdef, dg.TimeWindowPartitionsDefinition)
    assert pdef.get_partition_keys()[:3] == ["2026-01-01", "2026-01-02", "2026-01-03"]


def test_manifest_argument_is_used(project: Path) -> None:
    first = definitions(project, "dev")
    manifest = next((project / "target" / "dagster").glob("*.manifest.json"))
    again = definitions(project, "dev", manifest=manifest)
    assert json.loads(manifest.read_text(encoding="utf-8"))["metadata"]["target"] == "dev"
    assert len(assets_of(again)) == len(assets_of(first))


def test_materializing_one_asset_runs_exactly_that_unit(project: Path) -> None:
    defs = definitions(project, "dev")
    result = dg.materialize(assets_of(defs), selection=[key("plain")])
    assert result.success
    assert ran(project, result.run_id) == {"plain"}
    assert (project / "wh").exists()


def test_a_failing_data_test_is_a_failed_check(project: Path) -> None:
    defs = definitions(project, "dev")
    assets = assets_of(defs)
    dg.materialize(assets, selection=[key("plain")])
    result = dg.materialize(assets, selection=[key("checked")], raise_on_error=False)
    checks = {c.check_name: c for c in result.get_asset_check_evaluations()}
    assert set(checks) == {"id_unique", "id_unique_open", "id_not_null"}
    assert not checks["id_unique"].passed
    assert checks["id_unique"].severity == dg.AssetCheckSeverity.ERROR
    assert not checks["id_unique_open"].passed
    assert checks["id_unique_open"].severity == dg.AssetCheckSeverity.WARN
    assert checks["id_not_null"].passed
    assert ran(project, result.run_id) == {"checked"}


def test_one_partition_runs_exactly_that_window(project: Path) -> None:
    defs = definitions(project, "dev")
    result = dg.materialize(assets_of(defs), selection=[key("daily")], partition_key="2026-01-02")
    assert result.success
    assert ran(project, result.run_id) == {"daily"}
    attempt = next(
        (project / "target" / "runs" / f"dagster-{result.run_id}" / "units" / "daily").glob(
            "*.json"
        )
    )
    assert json.loads(attempt.read_text(encoding="utf-8"))["partition_keys"] == ["2026-01-02"]


def test_the_tpch_polars_example_loads_with_one_asset_per_model() -> None:
    if not (EXAMPLES / "tpch_polars").is_dir():
        pytest.skip("examples/ is not in this source tree")
    defs = definitions(EXAMPLES / "tpch_polars", "dev")
    n = sum(len(list(a.specs)) for a in assets_of(defs))
    assert n == len(assets_of(defs)) == 9  # the nine models of the example


def test_asset_keys_come_from_the_identity_helper() -> None:
    from pipeloom.plan.identity import asset_path

    assert asset_path("p", "t", "n") == ("p", "t", "n")
    assert asset_path("p", "t", "n", "s") == ("p", "t", "s", "n")
    assert asset_path("p", "t", "n", "s", "c") == ("p", "t", "c", "s", "n")


def test_model_retries_become_a_retry_policy(project: Path) -> None:
    defs = definitions(project, "dev")
    policy = {a.op.name: a.op.retry_policy for a in assets_of(defs)}
    plain = policy["plain"]
    assert plain is not None and plain.max_retries == 2 and plain.delay == 3
    assert policy["daily"] is None


def test_a_partition_held_back_by_its_upstream_is_a_failure(project: Path) -> None:
    # reviewer repro: a downstream window alone, before its upstream ran, is skipped by the gate
    (project / "models" / "down.py").write_text(
        "from pipeloom import model, ref\n\n\n@model(\n    inputs={'d': ref('daily')},\n"
        "    materialized='incremental',\n    incremental={'input': 'd', 'interval': "
        "{'event_time': 'ts', 'grain': 'day', 'begin': '2026-01-01'}},\n    data_tests=[{'name': "
        "'t', 'check': {'not_null': ['id']}}],\n)\ndef down(ctx, d):\n    return d\n",
        encoding="utf-8",
    )
    defs = definitions(project, "dev")
    result = dg.materialize(
        assets_of(defs),
        selection=[key("down")],
        partition_key="2026-01-02",
        raise_on_error=False,
    )
    assert not result.success
    failure = next(e for e in result.all_events if e.is_step_failure)
    assert "skipped: upstream_incomplete" in str(failure.event_specific_data.error)  # type: ignore[union-attr]
    assert not result.get_asset_materialization_events()
    assert not result.get_asset_check_evaluations()


def test_a_partition_already_in_the_ledger_does_no_work(project: Path) -> None:
    defs = definitions(project, "dev")
    for _ in range(2):
        result = dg.materialize(
            assets_of(defs), selection=[key("daily")], partition_key="2026-01-02"
        )
        assert result.success
        assert len(result.get_asset_materialization_events()) == 1
    attempt = next(
        (project / "target" / "runs" / f"dagster-{result.run_id}" / "units" / "daily").glob(
            "*.json"
        )
    )
    assert json.loads(attempt.read_text(encoding="utf-8"))["outcome"] == "up_to_date"


@pytest.mark.parametrize(("name", "retried"), [("broken", False), ("broken_any", True)])
def test_retry_on_decides_whether_a_permanent_failure_is_retried(
    project: Path, name: str, retried: bool
) -> None:
    defs = definitions(project, "dev")
    result = dg.materialize(assets_of(defs), selection=[key(name)], raise_on_error=False)
    assert not result.success
    kinds = {e.event_type_value for e in result.all_events}
    assert ("STEP_UP_FOR_RETRY" in kinds) is retried
