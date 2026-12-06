"""A 200-unit WATCHER run with one failure leaves a bounded XCom (ADR-0072): the producer and the
watchers push none, and a waiting watcher defers with a few hundred bytes of trigger state."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from pipeloom.api import Project, ProjectOptions
from pipeloom.artifacts.layout import RunPaths
from pipeloom.plan.manifest import write_manifest
from pipeloom_airflow import naming
from pipeloom_airflow._compat import AirflowFailException
from pipeloom_airflow.config import ExecutionConfig, ExecutionMode, ProjectConfig
from pipeloom_airflow.dag import PipeloomDag
from pipeloom_airflow.testing.context import FakeTaskInstance, make_context

AFTER = datetime(2026, 11, 5, 12, 0, tzinfo=UTC)
UNITS = 200
MAX_XCOM_BYTES = 4096
"""What the whole run may leave in XCom, summed over every task. It is zero today; the bound
only has to stay far below what a result per unit would add up to."""


def test_200_units_with_one_failure_leave_a_bounded_xcom(tmp_path: Path) -> None:
    from tests.conftest import make_project

    lines = ["models:"] + [f"  - {{name: m{i:03d}, sql: select 1 as x}}" for i in range(UNITS)]
    project = make_project(
        tmp_path / "p",
        {
            "pipeloom.yml": (
                "config_version: 1\nname: wide\nengine: {kind: memory}\ncatalog: {kind: memory}\n"
                "targets:\n  ci:\n    naming: {kind: none}\n"
            ),
            "models/m.yml": "\n".join(lines) + "\n",
        },
    )
    outcome = Project(ProjectOptions(project_dir=project, target="ci", env={})).compile()
    assert outcome.value is not None
    manifest = project / "manifest.json"
    write_manifest(outcome.value, manifest, stable=True)
    dag = PipeloomDag(
        dag_id="d",
        schedule=None,
        start_date=datetime(2026, 1, 1),
        project_config=ProjectConfig(project.as_posix(), manifest_path=manifest.as_posix()),
        target="ci",
        execution_config=ExecutionConfig(mode=ExecutionMode.WATCHER, watcher_timeout=3600.0),
    )
    watchers: list[Any] = [t for t in dag.tasks if type(t).__name__ == "PipeloomWatcherSensor"]
    assert len(watchers) == UNITS
    paths = RunPaths(project / "target", naming.airflow_run_id("d", "manual__1"))
    bad = watchers[7].unit_id
    for w in watchers:
        attempt = paths.attempt(w.unit_id, 1)
        attempt.parent.mkdir(parents=True, exist_ok=True)
        failed = w.unit_id == bad
        error = {"code": "PLM204", "message": "boom " * 50, "category": "permanent"}
        row = {
            "unit_id": w.unit_id,
            "status": "failed" if failed else "succeeded",
            "retries_used": 0,
            "error": error if failed else None,
        }
        attempt.write_text(json.dumps(row), encoding="utf-8")

    def context(w: Any) -> tuple[FakeTaskInstance, dict[str, Any]]:
        ti = FakeTaskInstance(
            dag_id="d",
            run_id="manual__1",
            task_id=w.task_id,
            states={naming.PRODUCER_ID: "running"},
        )
        return ti, make_context(ti, run_after=AFTER, params={})

    pushed: list[Any] = []
    failures = 0
    for w in watchers:
        ti, ctx = context(w)
        try:
            pushed.append(w.execute(ctx))  # a return value would become an XCom
        except AirflowFailException:
            failures += 1
        pushed.extend(ti.xcoms.values())
    assert failures == 1
    assert all(p is None for p in pushed)
    assert len(json.dumps(pushed)) <= MAX_XCOM_BYTES

    # a watcher that waits defers with a small trigger, not with data
    waiting = watchers[8]
    paths.attempt(waiting.unit_id, 1).unlink()
    ti, ctx = context(waiting)
    with pytest.raises(BaseException) as info:  # TaskDeferred is not an Exception
        waiting.execute(ctx)
    assert type(info.value).__name__ == "TaskDeferred"
    state = json.dumps([info.value.trigger.serialize(), info.value.kwargs])  # type: ignore[attr-defined]
    assert len(state) <= MAX_XCOM_BYTES
    assert ti.xcoms == {}
