"""Partitioned assets (ADR-0072): the DAG run's partition key reaches the unit command, and an
interval unit's assets get one event per partition. Fake task contexts; the child process is
replaced where the command line is what counts. The Airflow version check is patched, so these run
on every Airflow of the matrix; the real check has its own test."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from pipeloom.artifacts.layout import RunPaths
from pipeloom.events.model import Event
from pipeloom_airflow import naming
from pipeloom_airflow._compat import airflow_version
from pipeloom_airflow.config import ExecutionConfig, ExecutionMode, ProjectConfig, RenderConfig
from pipeloom_airflow.dag import PipeloomDag
from pipeloom_airflow.errors import PipeloomAirflowError
from pipeloom_airflow.operators.local import _ChildOperator
from pipeloom_airflow.testing.context import FakeTaskInstance, make_context

AFTER = datetime(2026, 11, 5, 12, 0, tzinfo=UTC)
KEY = "2026-11-01"
Project = tuple[Path, Path, str]


def dag(
    af_project: Project,
    monkeypatch: pytest.MonkeyPatch,
    *,
    partitioned: bool = True,
    **execution: Any,
) -> PipeloomDag:
    # the globals of the class's own module: another test may have reloaded `pipeloom_airflow.dag`
    monkeypatch.setitem(PipeloomDag.__init__.__globals__, "airflow_version", lambda: "3.3.0")
    project, manifest, _ = af_project
    return PipeloomDag(
        dag_id="d",
        schedule=None,
        start_date=datetime(2026, 1, 1),
        project_config=ProjectConfig(project.as_posix(), manifest_path=manifest.as_posix()),
        target="dev",
        render_config=RenderConfig(emit_assets=True, partitioned_assets=partitioned),
        execution_config=ExecutionConfig(**execution),
    )


def task(d: PipeloomDag, kind: str, model: str = "base") -> Any:
    tasks: list[Any] = list(d.tasks)
    return next(t for t in tasks if type(t).__name__ == kind and model in t.task_id)


def context(op: Any, key: str | None, **states: str | None) -> dict[str, Any]:
    ti = FakeTaskInstance(dag_id="d", run_id="manual__1", task_id=op.task_id, states=states)
    return make_context(ti, run_after=AFTER, params={}, partition_key=key)


def succeeded(unit_id: str, **data: Any) -> Event:
    return Event(
        id="e1",
        run_id="r",
        invocation_id="i",
        seq=1,
        ts=AFTER,
        type="unit.succeeded",
        level="info",
        unit_id=unit_id,
        data=data,
    )


def fake_child(monkeypatch: pytest.MonkeyPatch, event: Event | None) -> list[list[str]]:
    argvs: list[list[str]] = []

    def run(self: Any, argv: list[str]) -> tuple[int, None]:
        argvs.append(argv)
        self._lineage_events = [event] if event is not None else []
        return 0, None

    monkeypatch.setattr(_ChildOperator, "_run", run)
    return argvs


def test_the_real_version_check_gates_the_feature(af_project: Project) -> None:
    project, manifest, _ = af_project
    args: dict[str, Any] = {
        "dag_id": "d",
        "schedule": None,
        "start_date": datetime(2026, 1, 1),
        "project_config": ProjectConfig(project.as_posix(), manifest_path=manifest.as_posix()),
        "target": "dev",
        "render_config": RenderConfig(emit_assets=True, partitioned_assets=True),
    }
    major_minor = tuple(int(p) for p in re.match(r"(\d+)\.(\d+)", airflow_version()).groups())  # type: ignore[union-attr]
    if major_minor >= (3, 3):
        assert PipeloomDag(**args).task_ids
    else:
        with pytest.raises(PipeloomAirflowError, match="PLA010"):
            PipeloomDag(**args)


def test_a_partition_key_runs_exactly_that_window_of_the_unit(
    af_project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    d = dag(af_project, monkeypatch)
    op = task(d, "PipeloomRunOperator")
    argvs = fake_child(monkeypatch, succeeded(op.unit_id, partition_keys=[KEY]))
    ctx = context(op, KEY)
    op.execute(ctx)
    (argv,) = argvs
    assert argv[argv.index("--partition-key") + 1] == KEY
    assert argv[argv.index("--select") + 1] == f"unit:{op.unit_id}"
    assert ctx["outlet_events"].partitions == {o.name: [KEY] for o in op.outlets}


def test_an_up_to_date_unit_still_emits_the_key_it_was_asked_for(
    af_project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    d = dag(af_project, monkeypatch)
    op = task(d, "PipeloomRunOperator")
    fake_child(monkeypatch, succeeded(op.unit_id, partition_keys=[], outcome="up_to_date"))
    ctx = context(op, KEY)
    op.execute(ctx)
    assert ctx["outlet_events"].partitions == {o.name: [KEY] for o in op.outlets}


def test_a_key_the_unit_neither_ran_nor_found_done_is_not_emitted(
    af_project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The unit held the window back or ran another one: no event for the run's key."""
    d = dag(af_project, monkeypatch)
    op = task(d, "PipeloomRunOperator")
    for data in ({"partition_keys": []}, {"partition_keys": ["2026-11-02"]}):
        fake_child(monkeypatch, succeeded(op.unit_id, **data))
        ctx = context(op, KEY)
        op.execute(ctx)
        assert ctx["outlet_events"].partitions == {}


def test_without_a_key_the_windows_the_unit_ran_are_emitted(
    af_project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    d = dag(af_project, monkeypatch)
    op = task(d, "PipeloomRunOperator")
    argvs = fake_child(
        monkeypatch, succeeded(op.unit_id, partition_keys=["2026-11-02", "2026-11-03"])
    )
    ctx = context(op, None)
    op.execute(ctx)
    assert "--partition-key" not in argvs[0]
    assert ctx["outlet_events"].partitions == {
        o.name: ["2026-11-02", "2026-11-03"] for o in op.outlets
    }


def test_a_unit_that_is_not_an_interval_model_emits_no_partition(
    af_project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    d = dag(af_project, monkeypatch)
    op = task(d, "PipeloomRunOperator")
    fake_child(monkeypatch, succeeded(op.unit_id))  # no partition_keys in its event
    ctx = context(op, KEY)
    op.execute(ctx)
    assert ctx["outlet_events"].partitions == {}


def test_a_dag_without_the_option_ignores_the_key(
    af_project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    d = dag(af_project, monkeypatch, partitioned=False)
    op = task(d, "PipeloomRunOperator")
    argvs = fake_child(monkeypatch, succeeded(op.unit_id, partition_keys=[KEY]))
    ctx = context(op, KEY)
    op.execute(ctx)
    assert "--partition-key" not in argvs[0]
    assert ctx["outlet_events"].partitions == {}


def test_the_key_is_also_read_from_the_context(
    af_project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Airflow 3.3 and later put it in the context; 3.2 has it on the DAG run only."""
    d = dag(af_project, monkeypatch)
    op = task(d, "PipeloomRunOperator")
    argvs = fake_child(monkeypatch, succeeded(op.unit_id, partition_keys=[KEY]))
    ctx = context(op, None)
    ctx["partition_key"] = KEY
    op.execute(ctx)
    assert argvs[0][argvs[0].index("--partition-key") + 1] == KEY


def test_the_watcher_producer_runs_the_whole_selection_for_the_key(
    af_project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    d = dag(af_project, monkeypatch, mode=ExecutionMode.WATCHER)
    producer = d.get_task(naming.PRODUCER_ID)
    argvs = fake_child(monkeypatch, None)
    RunPaths(
        Path(producer.run_root), naming.airflow_run_id("d", "manual__1")
    ).run_results.parent.mkdir(parents=True, exist_ok=True)
    RunPaths(
        Path(producer.run_root), naming.airflow_run_id("d", "manual__1")
    ).run_results.write_text("{}", encoding="utf-8")
    producer.execute(context(producer, KEY))
    argv = argvs[0]
    assert argv[argv.index("--partition-key") + 1] == KEY


def test_a_watcher_emits_the_partitions_its_unit_ran(
    af_project: Project, monkeypatch: pytest.MonkeyPatch
) -> None:
    d = dag(af_project, monkeypatch, mode=ExecutionMode.WATCHER)
    op = task(d, "PipeloomWatcherSensor")
    paths = RunPaths(Path(op.run_root), naming.airflow_run_id("d", "manual__1"))
    attempt = paths.attempt(op.unit_id, 1)
    attempt.parent.mkdir(parents=True, exist_ok=True)
    row = {"unit_id": op.unit_id, "status": "succeeded", "partition_keys": ["2026-11-02"]}
    attempt.write_text(json.dumps(row), encoding="utf-8")
    ctx = context(op, None, **{naming.PRODUCER_ID: "success"})
    op.execute(ctx)
    assert ctx["outlet_events"].partitions == {o.name: ["2026-11-02"] for o in op.outlets}
    # a DAG run that carries a key emits it when the unit ran that window ...
    row["partition_keys"] = [KEY]
    attempt.write_text(json.dumps(row), encoding="utf-8")
    again = context(op, KEY, **{naming.PRODUCER_ID: "success"})
    op.execute(again)
    assert again["outlet_events"].partitions == {o.name: [KEY] for o in op.outlets}
    # ... or found it done, and nothing otherwise
    row.update(partition_keys=[], outcome="up_to_date")
    attempt.write_text(json.dumps(row), encoding="utf-8")
    done = context(op, KEY, **{naming.PRODUCER_ID: "success"})
    op.execute(done)
    assert done["outlet_events"].partitions == {o.name: [KEY] for o in op.outlets}
    row.pop("outcome")
    attempt.write_text(json.dumps(row), encoding="utf-8")
    held = context(op, KEY, **{naming.PRODUCER_ID: "success"})
    op.execute(held)
    assert held["outlet_events"].partitions == {}
