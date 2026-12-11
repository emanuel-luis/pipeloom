"""z-score, change versus the last run, the comparable-run walk and reconcile (ADR-0057)."""

from __future__ import annotations

import math
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import duckdb
import polars as pl
import pytest

from pipeloom.engine import portable
from pipeloom.engine.types import ExpectationSpec
from pipeloom.quality.history import (
    comparable_many,
    comparable_values,
    history_failure,
    relative_change,
    zscore,
)
from pipeloom.quality.reconcile import compare, groups_from_rows
from pipeloom.quality.threshold import Threshold
from pipeloom.runtime.runner import ModelRunner
from pipeloom.state.types import RunRecord, UnitRecord, page_runs

ANOMALY = {"anomaly": {"window": 14, "sigma": 3.0, "warmup": 7}}


def test_threshold_passes() -> None:
    assert Threshold("<=", 2).passes(2) and not Threshold("<", 2).passes(2)
    assert Threshold("!=", 1).passes(2) and Threshold("==", 1).passes(1)


def test_fewer_than_two_points_give_no_score() -> None:
    assert zscore([], 5) is None and zscore([5.0], 5) is None
    assert zscore([5.0, 5.0], 5) == 0.0 and zscore([5.0, 5.0], 6) == math.inf


def test_only_the_injected_outlier_warns() -> None:
    series = [100.0, 102.0, 98.0, 101.0, 99.0, 100.0, 103.0, 97.0, 100.0, 450.0, 101.0]
    warned = [
        i for i, x in enumerate(series) if history_failure(ANOMALY, list(reversed(series[:i])), x)
    ]
    assert warned == [9]


def test_warmup_holds_the_verdict_back() -> None:
    assert not history_failure(ANOMALY, [100.0, 101.0, 99.0], 1000.0)


def test_change_vs_last() -> None:
    params = {"change_vs_last": {"op": "<=", "value": 0.5}}
    assert not history_failure(params, [100.0], 140.0)
    assert history_failure(params, [100.0], 40.0)
    assert not history_failure(params, [], 1e9)
    assert relative_change(0, 0) == 0 and relative_change(0, 1) == math.inf


class Store:
    def __init__(self) -> None:
        self.runs: list[RunRecord] = []
        self.units: dict[str, UnitRecord] = {}
        self.t0 = datetime(2026, 1, 1, tzinfo=UTC)

    def add(
        self, n: int, value: float, *, parent: str | None = None, config: str = "h", **extra: object
    ) -> None:
        rid = f"r{n:02d}"
        self.runs.append(
            RunRecord(rid, "p", "t", "x", "succeeded", self.t0 + timedelta(hours=n), None, parent)
        )
        entry = {
            "name": "rows",
            "kind": "row_count",
            "value": value,
            "config_hash": config,
            **extra,
        }
        self.units[rid] = UnitRecord(rid, "u", 1, "succeeded", "i", data={"expectations": [entry]})

    def list_runs(self, project: str, target: str, limit: int, before: str | None = None):  # type: ignore[no-untyped-def]
        return page_runs(self.runs, project, target, limit, before)

    def list_units(self, run_id: str):  # type: ignore[no-untyped-def]
        return (self.units[run_id],)


def test_comparable_values_skip_retries_backfills_and_stop_at_a_config_change() -> None:
    s = Store()
    s.add(1, 1, config="old")
    s.add(2, 2)
    s.add(3, 3, baseline=False)
    s.add(4, 4, parent="r01")
    s.add(5, 5)
    s.add(6, 6)
    got = comparable_values(s, "p", "t", "u", "rows", "h", current_run="r06", limit=14)
    assert got == [5.0, 2.0]
    one = comparable_values(s, "p", "t", "u", "rows", "h", current_run="r99", limit=1)
    assert one == [6.0]
    units = s.units["r05"]
    s.units["r05"] = replace(units, status="failed")
    assert comparable_values(s, "p", "t", "u", "rows", "h", current_run="r99", limit=3) == [
        6.0,
        2.0,
    ]


def test_comparable_many_reads_the_units_of_each_run_once() -> None:
    s = Store()
    for i in range(1, 6):
        s.add(i, i)
    calls: list[str] = []
    original = s.list_units
    s.list_units = lambda run_id: (calls.append(run_id), original(run_id))[1]  # type: ignore[method-assign]
    got = comparable_many(s, "p", "t", "u", "h", {"rows": 3, "other": 2}, current_run="r05")
    assert got == {"rows": [4.0, 3.0, 2.0], "other": []}
    assert sorted(calls) == ["r01", "r02", "r03", "r04"]


def test_the_runner_reads_each_run_once_for_two_history_specs() -> None:
    s = Store()
    for i in range(1, 5):
        s.add(i, i)
    calls: list[str] = []
    original = s.list_units
    s.list_units = lambda run_id: (calls.append(run_id), original(run_id))[1]  # type: ignore[method-assign]
    me = SimpleNamespace(
        _state=s,
        _plan=SimpleNamespace(metadata=SimpleNamespace(project="p", target="t")),
        _rt=SimpleNamespace(run_id="r99"),
        _config_hash=lambda node: "h",
    )
    specs = [
        ExpectationSpec(
            "rows", "row_count", "warn", (), {"change_vs_last": {"op": "<=", "value": 1}}
        ),
        ExpectationSpec("other", "row_count", "warn", (), ANOMALY),
        ExpectationSpec("plain", "row_count", "warn", (), {}),
    ]
    got = ModelRunner._history(me, None, "u", specs)  # type: ignore[arg-type]
    assert got == {"rows": [4.0], "other": []}
    assert sorted(calls) == ["r01", "r02", "r03", "r04"]


def test_compare_groups() -> None:
    mine = groups_from_rows([("a", 1.0), ("b", 2.5), ("d", 4.0)])
    theirs = groups_from_rows([("a", 1.0), ("b", 2.0), ("c", 3.0)])
    res = compare(mine, theirs)
    assert (res.missing_in_parent, res.missing_in_model, res.drifted) == (1, 1, 1)
    assert compare(mine, theirs, abs_tol=0.5).drifted == 0
    assert compare(mine, theirs, rel_tol=0.3).drifted == 0
    assert compare(mine, theirs, rel_tol=0.3).failed == 2


def _sorted(rows: list[tuple[object, ...]]) -> list[tuple[object, ...]]:
    return sorted(rows, key=str)


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_group_aggregate_on_polars_and_duckdb(engine: str) -> None:
    data = {"k": ["a", "a", "b", "c"], "v": [1.0, 2.0, 5.0, 7.0]}
    native = (
        pl.DataFrame(data)
        if engine == "polars"
        else duckdb.from_arrow(pl.DataFrame(data).to_arrow())
    )
    rows = portable.group_aggregate(native, ["k"], "sum", "v", [("k", "!=", "c")])
    assert _sorted(rows) == [("a", 3.0), ("b", 5.0)]
    counted = portable.group_aggregate(native, ["k"], "count", None, [])
    assert _sorted(counted) == [("a", 2), ("b", 1), ("c", 1)]
