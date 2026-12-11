"""operator_args may not name a keyword argument dag.py passes to an operator: the reserved set
of each mode is checked against the constructor calls of a real DAG build."""

from __future__ import annotations

from typing import Any

import pytest

from pipeloom_airflow import dag as dag_module
from pipeloom_airflow.config import (
    ExecutionConfig,
    ExecutionMode,
    KubernetesConfig,
    ProjectConfig,
    reserved_operator_args,
)
from pipeloom_airflow.dag import PipeloomDag
from pipeloom_airflow.operators import PipeloomFinalizeOperator, PipeloomRunOperator
from pipeloom_airflow.operators.kubernetes import (
    PipeloomKubernetesFinalizeOperator,
    PipeloomKubernetesOperator,
)
from pipeloom_airflow.watcher.producer import PipeloomWatcherProducerOperator
from pipeloom_airflow.watcher.sensor import PipeloomWatcherSensor

OPERATORS = (
    PipeloomRunOperator,
    PipeloomFinalizeOperator,
    PipeloomKubernetesOperator,
    PipeloomKubernetesFinalizeOperator,
    PipeloomWatcherProducerOperator,
    PipeloomWatcherSensor,
)
OVERRIDDEN = {"priority_weight", "weight_rule"}
"""The watcher producer overrides these on top of operator_args, without a TypeError."""
K8S = ExecutionConfig(
    mode=ExecutionMode.KUBERNETES,
    env={"A": "b"},
    kubernetes=KubernetesConfig("img", namespace="ns", pod_kwargs={"volumes": []}),
)


@pytest.mark.parametrize(
    "execution",
    [
        ExecutionConfig(),
        ExecutionConfig(mode=ExecutionMode.WATCHER),
        K8S,
        ExecutionConfig(
            mode=ExecutionMode.KUBERNETES, kubernetes=KubernetesConfig("img", pod_kwargs={})
        ),
    ],
    ids=["local", "watcher", "kubernetes", "kubernetes-bare"],
)
def test_every_kwarg_dag_passes_is_reserved(
    execution: ExecutionConfig, af_project: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: set[str] = set()
    meta = type(PipeloomRunOperator)
    original = meta.__call__

    def spy(cls: Any, *args: Any, **kwargs: Any) -> Any:
        if cls in OPERATORS:
            seen.update(kwargs)
        return original(cls, *args, **kwargs)

    monkeypatch.setattr(meta, "__call__", spy)
    project, manifest, _ = af_project
    if execution.mode is ExecutionMode.KUBERNETES:
        monkeypatch.setattr(dag_module, "_k8s_provider_installed", lambda: True)
    PipeloomDag(
        dag_id="d",
        schedule=None,
        project_config=ProjectConfig(project.as_posix(), manifest_path=manifest.as_posix()),
        target="dev",
        execution_config=execution,
    )
    pod = set(execution.kubernetes.pod_kwargs) if execution.kubernetes else set()
    unreserved = seen - reserved_operator_args(execution) - pod - OVERRIDDEN
    assert not unreserved, f"dag.py passes {sorted(unreserved)} but operator_args may name them"
    assert seen, "the spy saw no operator"
