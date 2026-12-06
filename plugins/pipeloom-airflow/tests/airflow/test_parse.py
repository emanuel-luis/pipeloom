"""The DAG templates parse in a real DagBag, in a subprocess that cannot reach any network or
database, within the parse budgets. Airflow parses a DAG file before every task, so the budget
is also the start-up cost of each task."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from pipeloom.api import Project, ProjectOptions
from pipeloom.plan.manifest import write_manifest
from pipeloom_airflow import naming

HERE = Path(__file__).resolve().parent
Plan = tuple[Any, Any]
SCALE = float(os.environ.get("PIPELOOM_TEST_PARSE_BUDGET_SCALE", "1"))
"""Parse budgets times this; the WSL script sets 3 because /mnt/<drive> imports are slow."""


@pytest.fixture
def wide(tmp_path: Path) -> tuple[Path, Path]:
    from tests.conftest import make_project

    lines = ["models:"] + [f"  - {{name: m{i:03d}, sql: select 1 as x}}" for i in range(500)]
    project = make_project(
        tmp_path / "wide",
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
    return project, manifest


TRIES = 3
"""A parse that is over its budget is timed again, up to this many times, and the best time
counts: one slow import on a busy runner is noise, while a real regression is slow every time."""


def parse(
    tmp_path: Path,
    dag_file: str,
    af_project: tuple[Path, Path, str],
    wide: tuple[Path, Path],
    extra: dict[str, str] | None = None,
    *,
    budget: float | None = None,
) -> dict[str, Any]:
    """Parse `dag_file` in a subprocess. With a `budget` (seconds, times SCALE), the best of
    up to TRIES parses must be inside it, and that result is returned."""
    best: dict[str, Any] | None = None
    times: list[float] = []
    for i in range(TRIES):
        result = parse_once(tmp_path / f"try{i}", dag_file, af_project, wide, extra)
        times.append(result["parse_s"])
        if best is None or result["parse_s"] < best["parse_s"]:
            best = result
        if budget is None or result["parse_s"] < budget * SCALE:
            break
    assert best is not None
    if budget is not None:
        assert best["parse_s"] < budget * SCALE, f"{dag_file}: parse times {times}, budget {budget}"
    return best


def parse_once(
    tmp_path: Path,
    dag_file: str,
    af_project: tuple[Path, Path, str],
    wide: tuple[Path, Path],
    extra: dict[str, str] | None,
) -> dict[str, Any]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    home = tmp_path / "home"
    out = tmp_path / "parsed.json"
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(tmp_path),
        "AIRFLOW_HOME": str(home),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
        "AIRFLOW__CORE__DAGS_FOLDER": str(HERE / "dags"),
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{home}/never.db",
        "AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT": "120",
        "PYTHONHASHSEED": "0",
        "PIPELOOM_AF_PROJECT": af_project[0].as_posix(),
        "PIPELOOM_AF_MANIFEST": af_project[1].as_posix(),
        "PIPELOOM_AF_CACHE": (tmp_path / "cache").as_posix(),
        "PIPELOOM_AF_WIDE_PROJECT": wide[0].as_posix(),
        "PIPELOOM_AF_WIDE_MANIFEST": wide[1].as_posix(),
        **(extra or {}),
    }
    done = subprocess.run(
        [sys.executable, "-I", str(HERE / "_parse_helper.py"), str(HERE / "dags" / dag_file), out],
        env=env,
        timeout=180,
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stderr[-4000:]
    assert not (home / "never.db").exists()
    result: dict[str, Any] = json.loads(out.read_text(encoding="utf-8"))
    assert result["import_errors"] == {}, result["import_errors"]
    return result


@pytest.mark.timeout(240)
@pytest.mark.parametrize("dag_file", ["shop_local.py", "shop_venv.py"])
def test_a_pipeloom_dag_parses_into_the_unit_graph(
    tmp_path: Path, af_project: Any, af_plan: Plan, wide: Any, dag_file: str
) -> None:
    result = parse(tmp_path, dag_file, af_project, wide, budget=2.0)
    (dag,) = result["dags"].values()
    plan = af_plan[0]
    tasks = dag["tasks"]
    assert set(tasks) == {t.task_id for t in plan.tasks} | {naming.FINALIZE_ID}
    assert dag["serialized_tasks"] == len(tasks)
    assert "full_refresh" in dag["params"]
    for t in plan.tasks:
        assert tasks[t.task_id]["class"] == "PipeloomRunOperator"
        assert tasks[t.task_id]["upstream"] == list(t.upstream)
        assert tasks[t.task_id]["retries"] == t.retries
    finalize = tasks[naming.FINALIZE_ID]
    assert finalize["class"] == "PipeloomFinalizeOperator"
    assert finalize["trigger_rule"] == "all_done" and finalize["retries"] == 1
    assert finalize["upstream"] == sorted(plan.leaves)
    by_model = {t.models[0]: t.task_id for t in plan.tasks}
    assert tasks[by_model["child"]]["upstream"] == [by_model["base"]]
    if dag_file == "shop_local.py":
        assert tasks[by_model["base"]]["outlets"] == ["pipeloom://afproj/dev/main.base"]


@pytest.mark.timeout(240)
def test_the_kubernetes_dag_parses_into_pod_operators(
    tmp_path: Path, af_project: Any, af_plan: Plan, wide: Any
) -> None:
    result = parse(tmp_path, "shop_k8s.py", af_project, wide, budget=4.0)
    tasks = result["dags"]["shop_k8s"]["tasks"]
    plan = af_plan[0]
    assert set(tasks) == {t.task_id for t in plan.tasks} | {naming.FINALIZE_ID}
    for t in plan.tasks:
        assert tasks[t.task_id]["class"] == "PipeloomKubernetesOperator"
        assert tasks[t.task_id]["upstream"] == list(t.upstream)
        assert tasks[t.task_id]["retries"] == t.retries
    finalize = tasks[naming.FINALIZE_ID]
    assert finalize["class"] == "PipeloomKubernetesFinalizeOperator"
    assert finalize["trigger_rule"] == "all_done" and finalize["retries"] == 1
    assert finalize["upstream"] == sorted(plan.leaves)


@pytest.mark.timeout(240)
def test_the_databricks_dag_parses_into_launch_sensors_and_finalize(
    tmp_path: Path, af_project: Any, dbx_project: Any, wide: Any
) -> None:
    extra = {
        "PIPELOOM_AF_DBX_PROJECT": dbx_project[0].as_posix(),
        "PIPELOOM_AF_DBX_MANIFEST": dbx_project[1].as_posix(),
    }
    result = parse(tmp_path, "shop_databricks.py", af_project, wide, extra, budget=2.0)
    tasks = result["dags"]["shop_databricks"]["tasks"]
    graph = {
        k: (v["class"], v["upstream"], v["trigger_rule"], v["retries"]) for k, v in tasks.items()
    }
    launch = naming.LAUNCH_ID
    assert graph == {
        launch: ("PipeloomDatabricksRunOperator", [], "all_success", 2),
        "a": ("PipeloomDatabricksTaskSensor", [launch], "all_success", 0),
        "b": ("PipeloomDatabricksTaskSensor", ["a"], "all_success", 0),
        "c": ("PipeloomDatabricksTaskSensor", [launch], "all_success", 0),
        naming.FINALIZE_ID: ("PipeloomDatabricksTaskSensor", ["b", "c", launch], "all_done", 0),
    }


@pytest.mark.timeout(240)
def test_the_watcher_dag_parses_into_producer_watchers_and_finalize(
    tmp_path: Path, af_project: Any, af_plan: Plan, wide: Any
) -> None:
    result = parse(tmp_path, "shop_watcher.py", af_project, wide, budget=2.0)
    tasks = result["dags"]["shop_watcher"]["tasks"]
    plan = af_plan[0]
    producer = naming.PRODUCER_ID
    assert set(tasks) == {t.task_id for t in plan.tasks} | {producer, naming.FINALIZE_ID}
    assert tasks[producer]["class"] == "PipeloomWatcherProducerOperator"
    assert (tasks[producer]["upstream"], tasks[producer]["retries"]) == ([], 0)
    for t in plan.tasks:
        assert tasks[t.task_id]["class"] == "PipeloomWatcherSensor"
        assert tasks[t.task_id]["upstream"] == list(t.upstream)
        assert tasks[t.task_id]["retries"] == t.retries
    finalize = tasks[naming.FINALIZE_ID]
    assert finalize["class"] == "PipeloomFinalizeOperator"
    assert finalize["trigger_rule"] == "all_done"
    assert finalize["upstream"] == sorted([*plan.leaves, producer])
    by_model = {t.models[0]: t.task_id for t in plan.tasks}
    assert tasks[by_model["base"]]["outlets"] == ["pipeloom://afproj/dev/main.base"]


@pytest.mark.timeout(240)
def test_a_task_group_nests_the_units_between_other_tasks(
    tmp_path: Path, af_project: Any, af_plan: Plan, wide: Any
) -> None:
    result = parse(tmp_path, "shop_group.py", af_project, wide)
    tasks = result["dags"]["shop_group"]["tasks"]
    plan = af_plan[0]
    units = {f"shop.untagged.{t.task_id}" for t in plan.tasks}
    assert set(tasks) == units | {"start", "end", f"shop.{naming.FINALIZE_ID}"}
    for task_id in units:
        if task_id.endswith(next(t.task_id for t in plan.tasks if t.models == ("base",))):
            assert tasks[task_id]["upstream"] == ["start"]
    assert tasks["end"]["upstream"] == [f"shop.{naming.FINALIZE_ID}"]


@pytest.mark.timeout(240)
def test_500_units_parse_within_the_budget(tmp_path: Path, af_project: Any, wide: Any) -> None:
    result = parse(tmp_path, "wide_500.py", af_project, wide, budget=8.0)
    tasks = result["dags"]["wide_500"]["tasks"]
    assert len(tasks) == 501
    assert len(tasks[naming.FINALIZE_ID]["upstream"]) == 500
