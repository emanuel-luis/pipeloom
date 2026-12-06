"""Window parameters of interval jobs (ADR-0073): rendering, the task wrapper and `run`."""

from __future__ import annotations

import json
import sys
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import click
import pytest
from click.testing import CliRunner

from pipeloom.diagnostics import Report
from pipeloom.plan.model import Plan
from pipeloom.runtime.intervals import Backfill
from pipeloom_databricks import task
from pipeloom_databricks.cli import databricks
from pipeloom_databricks.jobs_model import to_json as _to_json
from pipeloom_databricks.render import Locations, RenderedJob, render_submit
from pipeloom_databricks.task import cli, core_argv
from pipeloom_databricks.testing.fake import FakeDatabricks
from pipeloom_databricks.window import parse_window

Sim = Any
Render = Callable[..., tuple[RenderedJob | None, Report]]
Deploy = Callable[..., Plan]
SIM_INTERVAL_MODELS = """sources:
  - {name: raw, format: parquet, location: raw_in}
models:
  - {name: a, sql: select 1 as x}
  - name: w
    materialized: incremental
    sql: select * from raw
    inputs: {raw: {source: raw}}
    incremental: {input: raw, interval: {event_time: x, grain: day, begin: '2026-01-01'}}
  - {name: e, sql: select 3 as x}
"""
START, END = "{{job.parameters.window_start}}", "{{job.parameters.window_end}}"


def to_json(obj: object) -> dict[str, Any]:
    return _to_json(obj)


def args_of(doc: dict[str, Any], key: str) -> list[str]:
    (found,) = (t for t in doc["tasks"] if t["task_key"] == key)
    params: list[str] = found["python_wheel_task"]["parameters"]
    return params


def test_an_interval_pipeline_gets_the_window_parameters_on_its_unit_tasks(
    sim: Callable[..., Sim],
) -> None:
    doc: dict[str, Any] = dict(sim(models=SIM_INTERVAL_MODELS, engine="polars").settings)
    names = [p["name"] for p in doc["parameters"]]
    assert names == ["pipeloom_run_id", "full_refresh", "window_start", "window_end"]
    for key in ("a", "w"):
        args = args_of(doc, key)
        assert f"--window-start={START}" in args and f"--window-end={END}" in args
    assert not [a for a in args_of(doc, "pipeloom__finalize") if "window" in a]


def test_a_pipeline_without_interval_models_renders_as_before(
    shop: Plan, deploy: Deploy, render: Render
) -> None:
    job, _ = render(deploy(shop))
    assert job is not None
    doc = to_json(job.settings)
    assert [p["name"] for p in doc["parameters"]] == ["pipeloom_run_id", "full_refresh"]
    assert not [
        a for t in doc["tasks"] for a in t["python_wheel_task"]["parameters"] if "window" in a
    ]


def test_a_one_time_run_writes_the_window_literally(sim: Callable[..., Sim]) -> None:
    s = sim(models=SIM_INTERVAL_MODELS, engine="polars")
    locs = Locations(
        project_root=s.root.as_posix(),
        manifest_path=s.manifest.as_posix(),
        artifacts_root=s.artifacts.as_posix(),
        state_shared=True,
    )
    report = Report()
    window = ("2026-11-01T00:00:00+00:00", "2026-11-08T00:00:00+00:00")
    spec = render_submit(
        s.plan, "main", locs, report, run_id="r", full_refresh=False, start_ms=1, window=window
    )
    assert spec is not None, [d.message for d in report.sorted()]
    args = to_json(spec)["tasks"][0]["python_wheel_task"]["parameters"]
    assert f"--window-start={window[0]}" in args and f"--window-end={window[1]}" in args


def test_parse_window() -> None:
    assert parse_window("", "") is None
    first, last = parse_window("2026-11-01", "2026-11-08T00:00:00+00:00")
    assert (last - first).days == 7 and first.utcoffset() is not None
    for bad in (("2026-11-01", ""), ("", "2026-11-01"), ("x", "y"), ("2026-11-08", "2026-11-01")):
        with pytest.raises(ValueError):
            parse_window(*bad)


def test_core_argv_passes_the_backfill_as_json_to_run_only() -> None:
    span = parse_window("2026-11-01", "2026-11-08")
    assert span is not None
    kw: dict[str, Any] = {
        "project_dir": "p",
        "target": "t",
        "manifest": "m",
        "plan_hash": "h",
        "run_id": "r",
        "run_started_at": "x",
        "backfill": Backfill(*span),
    }
    (flag,) = (a for a in core_argv("run", **kw) if a.startswith("--backfill="))
    doc = json.loads(flag.removeprefix("--backfill="))
    assert doc["start"] == "2026-11-01T00:00:00+00:00" and doc["rerun"] == "missing"
    assert not [a for a in core_argv("finalize", **kw) if a.startswith("--backfill")]


@pytest.fixture
def seen(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    calls: list[list[str]] = []
    monkeypatch.setattr(task, "_call_core", lambda argv: calls.append(list(argv)) or 0)
    return calls


def unit(sim_: Sim, name: str, *extra: str) -> click.testing.Result:
    plan: Plan = sim_.plan
    (uid,) = (u for u in plan.units if u.endswith(name))
    args = [
        "unit",
        f"--project-dir={sim_.root.as_posix()}",
        f"--manifest={sim_.manifest.as_posix()}",
        "--target=prod",
        "--pipeline=main",
        f"--unit={uid}",
        f"--plan-hash={plan.metadata.plan_hash}",
        "--run-id=r1",
        "--full-refresh=false",
        "--job-id=",
        "--job-run-id=",
        "--task-key=t",
        "--task-run-id=",
        "--start-ms=1700000000000",
        *extra,
    ]
    return CliRunner().invoke(cli, args)


def test_the_task_runs_an_interval_unit_as_a_backfill_and_others_as_a_run(
    sim: Callable[..., Sim], seen: list[list[str]]
) -> None:
    s = sim(models=SIM_INTERVAL_MODELS, engine="polars")
    window = ("--window-start=2026-11-01", "--window-end=2026-11-08")
    assert unit(s, "w", *window).exit_code == 0
    assert any(a.startswith("--backfill=") for a in seen[-1])
    assert unit(s, "a", *window).exit_code == 0
    assert not any(a.startswith("--backfill") for a in seen[-1])
    assert unit(s, "w", "--window-start=", "--window-end=").exit_code == 0
    assert not any(a.startswith("--backfill") for a in seen[-1])


@pytest.mark.parametrize(
    "extra",
    [
        ("--window-start=2026-11-01",),
        ("--window-start=2026-11-08", "--window-end=2026-11-01"),
        ("--window-start=soon", "--window-end=later"),
        ("--window-start=2026-11-01", "--window-end=2026-11-08", "--full-refresh=true"),
    ],
)
def test_a_bad_window_is_a_usage_error_before_anything_runs(
    sim: Callable[..., Sim], seen: list[list[str]], extra: tuple[str, ...]
) -> None:
    s = sim(models=SIM_INTERVAL_MODELS, engine="polars")
    result = unit(s, "w", *extra)
    assert result.exit_code == 2 and seen == []


def test_an_unresolved_window_reference_is_pld013(
    sim: Callable[..., Sim], seen: list[list[str]]
) -> None:
    s = sim(models=SIM_INTERVAL_MODELS, engine="polars")
    result = unit(s, "w", f"--window-start={START}", "--window-end=")
    assert result.exit_code == 1 and "PLD013" in result.stderr and seen == []


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> FakeDatabricks:
    client = FakeDatabricks()
    monkeypatch.setitem(sys.modules, "fakemod", SimpleNamespace(make=lambda: client))
    return client


def run(s: Sim, *args: str) -> click.testing.Result:
    argv = ["--client-factory", "fakemod:make", "run", "--project-dir", str(s.root)]
    argv += ["--target", "prod", "--pipeline", "main", "--no-wait", *args]
    return CliRunner().invoke(databricks, argv)


def test_run_window_flags_become_job_parameters(
    sim: Callable[..., Sim], fake: FakeDatabricks
) -> None:
    s = sim(models=SIM_INTERVAL_MODELS, engine="polars")
    r = run(s, "--ensure", "--window-start", "2026-11-01", "--window-end", "2026-11-08")
    assert r.exit_code == 0, r.stderr
    ((_, params, _, _),) = fake.starts
    assert params["window_start"] == "2026-11-01T00:00:00+00:00"
    assert params["window_end"] == "2026-11-08T00:00:00+00:00"


def test_run_window_flags_reach_a_one_time_run(
    sim: Callable[..., Sim], fake: FakeDatabricks
) -> None:
    s = sim(models=SIM_INTERVAL_MODELS, engine="polars")
    r = run(s, "--ephemeral", "--window-start", "2026-11-01", "--window-end", "2026-11-08")
    assert r.exit_code == 0, r.stderr
    ((spec, _),) = fake.submissions
    assert "--window-start=2026-11-01T00:00:00+00:00" in json.dumps(spec)


@pytest.mark.parametrize(
    "extra",
    [
        ("--window-start", "2026-11-01"),
        ("--window-end", "2026-11-01"),
        ("--window-start", "2026-11-08", "--window-end", "2026-11-01"),
        ("--window-start", "x", "--window-end", "y"),
        ("--window-start", "2026-11-01", "--window-end", "2026-11-08", "--full-refresh"),
    ],
)
def test_run_window_usage_errors_exit_2(
    sim: Callable[..., Sim], fake: FakeDatabricks, extra: tuple[str, ...]
) -> None:
    r = run(sim(models=SIM_INTERVAL_MODELS, engine="polars"), "--ensure", *extra)
    assert r.exit_code == 2 and fake.calls == []


def test_run_window_without_an_interval_model_exits_2(
    sim: Callable[..., Sim], fake: FakeDatabricks
) -> None:
    r = run(sim(), "--ensure", "--window-start", "2026-11-01", "--window-end", "2026-11-08")
    assert r.exit_code == 2 and "no interval model" in r.stderr and fake.starts == []
