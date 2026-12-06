"""Partition keys, the completeness gate and the up_to_date skip end to end (ADR-0071)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from pipeloom.api import Project, ProjectOptions
from pipeloom.graph.selectors import Selection
from pipeloom.runtime.intervals import Backfill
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


def run(
    root: Path, run_id: str, *select: str, now: datetime = NOW, backfill: Backfill | None = None
) -> tuple[RunOutcome, dict[str, dict[str, Any]]]:
    clock = FakeClock(now, step=timedelta(0))
    project = Project(ProjectOptions(project_dir=root, target="dev", env={}), clock=clock)
    selection = Selection(select) if select else Selection(())
    options = RunOptions(run_id=run_id, workers=1, selection=selection, backfill=backfill)
    outcome = project.run(options)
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


def test_an_up_to_date_unit_still_succeeds_and_says_so(tmp_path: Path) -> None:
    setup(tmp_path)
    assert run(tmp_path, "r1")[0].exit_code == 0
    outcome, rows = run(tmp_path, "r2")
    assert outcome.exit_code == 0
    for name in ("daily", "rollup"):  # status and counts are as in 1.4
        assert rows[name]["status"] == "succeeded" and rows[name]["skip_reason"] is None
        assert rows[name]["outcome"] == "up_to_date" and rows[name]["partition_keys"] == []
        assert rows[name]["rows_written"] == 0
    assert "outcome" not in rows["top"]


def test_a_missing_upstream_interval_settles_upstream_incomplete(tmp_path: Path) -> None:
    setup(tmp_path)
    outcome, rows = run(tmp_path, "r1", "rollup+")  # daily never ran
    assert outcome.exit_code == 0
    assert rows["rollup"]["status"] == "skipped"
    assert rows["rollup"]["skip_reason"] == "upstream_incomplete"
    assert rows["rollup"]["partition_keys"] == []
    assert rows["rollup"]["held_back"] == ["2026-01-01", "2026-01-02", "2026-01-03"]
    assert "upstream 'daily' has not processed" in rows["rollup"]["warnings"][0]
    assert rows["top"]["skip_reason"] == "upstream_incomplete"
    assert "failed_upstream" not in rows["top"]
    outcome, rows = run(tmp_path, "r2")  # the upstream runs first: the gate opens
    assert outcome.exit_code == 0
    assert rows["rollup"]["status"] == "succeeded" and rows["top"]["status"] == "succeeded"
    assert "held_back" not in rows["rollup"]


def test_a_window_before_the_upstream_begin_is_unreachable(tmp_path: Path) -> None:
    setup(tmp_path, begin="2025-12-30")
    assert run(tmp_path, "r1", "daily")[0].exit_code == 0
    outcome, rows = run(tmp_path, "r2", "rollup")
    assert outcome.exit_code == 0
    assert rows["rollup"]["status"] == "succeeded"  # the windows the upstream has run
    assert rows["rollup"]["held_back"] == ["2025-12-30", "2025-12-31"]
    assert "can never be complete" in rows["rollup"]["warnings"][0]


def test_an_upstream_that_ran_earlier_does_not_block_a_later_downstream(tmp_path: Path) -> None:
    setup(tmp_path)
    _, rows = run(tmp_path, "r1", "daily")  # 06:00 of the third day
    assert rows["daily"]["status"] == "succeeded"
    later = NOW + timedelta(hours=1)
    outcome, rows = run(tmp_path, "r2", "rollup", now=later)
    assert outcome.exit_code == 0
    assert rows["rollup"]["status"] == "succeeded" and "held_back" not in rows["rollup"]
    assert rows["rollup"]["partition_keys"] == ["2026-01-01", "2026-01-02", "2026-01-03"]
    # the partial day is complete only as far as the upstream got, so the next run redoes it
    outcome, rows = run(tmp_path, "r3", now=later + timedelta(hours=1))
    assert rows["daily"]["partition_keys"] == ["20260103"]
    assert rows["rollup"]["partition_keys"] == ["2026-01-03"]


def test_ready_windows_run_and_the_rest_are_held_back(tmp_path: Path) -> None:
    setup(tmp_path)
    assert run(tmp_path, "r1", "daily", now=T0 + timedelta(days=2))[0].exit_code == 0
    outcome, rows = run(tmp_path, "r2", "rollup", now=NOW)  # day 3 is not in the upstream yet
    assert outcome.exit_code == 0
    assert rows["rollup"]["status"] == "succeeded"
    assert rows["rollup"]["partition_keys"] == ["2026-01-01", "2026-01-02"]
    assert rows["rollup"]["held_back"] == ["2026-01-03"]
    assert "upstream_incomplete" in rows["rollup"]["warnings"][0]
    outcome, rows = run(tmp_path, "r3", now=NOW + timedelta(hours=1))
    assert rows["rollup"]["partition_keys"] == ["2026-01-03"]
    assert "held_back" not in rows["rollup"]


def test_a_failed_downstream_succeeds_in_a_later_run(tmp_path: Path) -> None:
    setup(tmp_path)
    assert run(tmp_path, "r1", "rollup")[1]["rollup"]["skip_reason"] == "upstream_incomplete"
    assert run(tmp_path, "r2", "daily", now=NOW + timedelta(hours=2))[0].exit_code == 0
    outcome, rows = run(tmp_path, "r3", "rollup", now=NOW + timedelta(hours=3))
    assert outcome.exit_code == 0 and rows["rollup"]["status"] == "succeeded"
    assert rows["rollup"]["partition_keys"] == ["2026-01-01", "2026-01-02", "2026-01-03"]


def test_a_backfill_ending_after_now_uses_the_partial_window(tmp_path: Path) -> None:
    setup(tmp_path)
    assert run(tmp_path, "r1", "daily")[0].exit_code == 0
    bf = Backfill(T0, T0 + timedelta(days=10))
    later = NOW + timedelta(hours=1)
    outcome, rows = run(tmp_path, "b1", "rollup", now=later, backfill=bf)
    assert outcome.exit_code == 0 and rows["rollup"]["status"] == "succeeded"
    assert rows["rollup"]["partition_keys"] == ["2026-01-01", "2026-01-02", "2026-01-03"]
