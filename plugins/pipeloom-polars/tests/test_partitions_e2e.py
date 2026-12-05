"""Partition keys, the completeness gate and the up_to_date skip end to end (ADR-0071)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from pipeloom.api import Project, ProjectOptions
from pipeloom.graph.selectors import Selection
from pipeloom.runtime.run import RunOptions, RunOutcome
from pipeloom.testing.clock import FakeClock

T0 = datetime(2026, 1, 1, tzinfo=UTC)
NOW = T0 + timedelta(days=2, hours=6)  # the third day is partial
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
DAILY = """\
from pipeloom import model, source


@model(
    inputs={"raw": source("raw", "events")},
    materialized="incremental",
    incremental={
        "input": "raw",
        "interval": {"event_time": "ts", "grain": "day", "begin": "2026-01-01",
                     "partition_format": "%Y%m%d"},
    },
)
def daily(ctx, raw):
    return raw
"""


def rollup(begin: str = "2026-01-01") -> str:
    return f"""\
from pipeloom import model, ref


@model(
    inputs={{"d": ref("daily")}},
    materialized="incremental",
    incremental={{"input": "d", "interval": {{"event_time": "ts", "grain": "day", "begin": "{begin}"}}}},
)
def rollup(ctx, d):
    return d
"""


TOP = """\
from pipeloom import model, ref


@model(inputs={"r": ref("rollup")})
def top(ctx, r):
    return r
"""


def setup(root: Path, begin: str = "2026-01-01") -> None:
    files = {
        "pipeloom.yml": PROJECT,
        "models/daily.py": DAILY,
        "models/rollup.py": rollup(begin),
        "models/top.py": TOP,
    }
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_bytes(text.encode("utf-8"))
    ts = [T0 + timedelta(days=d, hours=h) for d in range(3) for h in (1, 3)]
    (root / "raw").mkdir()
    frame = pl.DataFrame({"ts": ts}, schema={"ts": pl.Datetime("us", "UTC")})
    frame.write_parquet(root / "raw" / "part.parquet")


def run(root: Path, run_id: str, *select: str) -> tuple[RunOutcome, dict[str, dict[str, Any]]]:
    clock = FakeClock(NOW, step=timedelta(0))
    project = Project(ProjectOptions(project_dir=root, target="dev", env={}), clock=clock)
    selection = Selection(select) if select else Selection(())
    outcome = project.run(RunOptions(run_id=run_id, workers=1, selection=selection))
    path = root / "target" / "runs" / run_id / "run_results.json"
    rows = json.loads(path.read_bytes())["results"]
    return outcome, {r["unique_id"].rsplit(".", 1)[-1]: r for r in rows}


def test_rows_carry_the_partition_keys_in_the_configured_format(tmp_path: Path) -> None:
    setup(tmp_path)
    outcome, rows = run(tmp_path, "r1", "daily")
    assert outcome.exit_code == 0
    assert rows["daily"]["partition_keys"] == ["20260101", "20260102", "20260103"]
    assert [i["partition_key"] for i in rows["daily"]["intervals"]] == rows["daily"][
        "partition_keys"
    ]


def test_an_up_to_date_unit_is_skipped_without_failing(tmp_path: Path) -> None:
    setup(tmp_path)
    assert run(tmp_path, "r1")[0].exit_code == 0
    outcome, rows = run(tmp_path, "r2")
    assert outcome.exit_code == 0
    for name in ("daily", "rollup"):
        assert rows[name]["status"] == "skipped" and rows[name]["skip_reason"] == "up_to_date"
        assert rows[name]["partition_keys"] == []
    assert rows["top"]["status"] == "succeeded"  # children run as after a success


def test_a_missing_upstream_interval_settles_upstream_incomplete(tmp_path: Path) -> None:
    setup(tmp_path)
    outcome, rows = run(tmp_path, "r1", "rollup+")  # daily never ran
    assert outcome.exit_code == 0
    assert rows["rollup"]["status"] == "skipped"
    assert rows["rollup"]["skip_reason"] == "upstream_incomplete"
    assert rows["rollup"]["partition_keys"] == ["2026-01-01", "2026-01-02", "2026-01-03"]
    assert "upstream 'daily' has not processed" in rows["rollup"]["warnings"][0]
    assert "intervals" not in rows["rollup"] or rows["rollup"]["intervals"] == []
    assert rows["top"]["skip_reason"] == "upstream_incomplete"
    assert "failed_upstream" not in rows["top"]
    outcome, rows = run(tmp_path, "r2")  # the upstream runs first: the gate opens
    assert outcome.exit_code == 0
    assert rows["rollup"]["status"] == "succeeded" and rows["top"]["status"] == "succeeded"


def test_a_window_before_the_upstream_begin_is_unreachable(tmp_path: Path) -> None:
    setup(tmp_path, begin="2025-12-30")
    assert run(tmp_path, "r1", "daily")[0].exit_code == 0
    outcome, rows = run(tmp_path, "r2", "rollup")
    assert outcome.exit_code == 0
    assert rows["rollup"]["skip_reason"] == "upstream_incomplete"
    assert "can never be complete" in rows["rollup"]["warnings"][0]
