"""Configuration of the Airflow plugin. Stdlib and the core only; nothing here touches the disk."""

from __future__ import annotations

import ntpath
import posixpath
import string
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Final, Literal

from pydantic import JsonValue

from pipeloom.diagnostics import Report
from pipeloom.graph.selectors import Selection, is_unit_selection
from pipeloom_airflow.naming import PLACEHOLDERS


class LoadMode(StrEnum):
    MANIFEST = "manifest"
    PROJECT = "project"


class ExecutionMode(StrEnum):
    LOCAL = "local"
    VIRTUALENV = "virtualenv"
    KUBERNETES = "kubernetes"
    DATABRICKS = "databricks"
    DOCKER = "docker"
    WATCHER = "watcher"


@dataclass(frozen=True)
class ProjectConfig:
    """Where the DAG file reads the project."""

    project_dir: str
    manifest_path: str | None = None
    vars: Mapping[str, JsonValue] = field(default_factory=dict)
    cache_dir: str | None = None


@dataclass(frozen=True)
class RenderConfig:
    load_method: LoadMode = LoadMode.MANIFEST
    select: tuple[str, ...] = ()
    exclude: tuple[str, ...] = ()
    group_by: Literal["none", "folder", "tag"] = "none"
    """Visual TaskGroups only; every unit is still one task."""
    emit_assets: bool = False
    partitioned_assets: bool = False
    """Experimental (ADR-0072). Needs `emit_assets`, Airflow 3.3 or later and the LOCAL,
    VIRTUALENV or WATCHER mode. A DAG run that carries a partition key runs exactly that window of
    each interval model, and an interval unit's assets get one event per partition it holds."""
    asset_uri: str = "pipeloom://{project}/{target}/{relation}"


@dataclass(frozen=True)
class KubernetesConfig:
    image: str
    namespace: str | None = None
    python: str = "python"
    pod_kwargs: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ExecutionConfig:
    mode: ExecutionMode = ExecutionMode.LOCAL
    project_dir: str | None = None
    manifest_path: str | None = None
    """Where units execute; the defaults are ProjectConfig's."""
    virtualenv_dir: str | None = None
    kubernetes: KubernetesConfig | None = None
    env: Mapping[str, str] = field(default_factory=dict)
    databricks_conn_id: str = "databricks_default"
    databricks_pipeline: str = "main"
    databricks_ensure_job: bool = False
    databricks_poll: Literal["per_task", "shared"] = "per_task"
    """`per_task`: each sensor polls its own task, so results show live. `shared`: the launch
    waits for the whole run and the sensors read its snapshot."""
    databricks_poll_interval: float = 30.0
    databricks_timeout: float = 86400.0
    """Seconds the launch waits for the job run before it times out (and retries, attaching)."""
    databricks_client_factory: str | None = None
    """`module:attr`, for tests only."""
    watcher_workers: int | None = None
    """`--workers` of the producer's run; None keeps the target's."""
    watcher_poll_interval: float = 10.0
    watcher_timeout: float = 86400.0
    """Seconds: the producer's execution_timeout and each watcher's deadline for one try."""
    watcher_artifacts_root: str | None = None
    """Absolute path; overrides the artifacts root read from pipeloom.yml at parse time."""


PARTITIONED_MODES: Final = frozenset(
    {ExecutionMode.LOCAL, ExecutionMode.VIRTUALENV, ExecutionMode.WATCHER}
)

OPERATOR_ARGS_RESERVED: Final = (
    "task_id",
    "retries",
    "retry_delay",
    "trigger_rule",
    "outlets",
    "execution_timeout",
    "deferrable",
    "task_group",
    "unit_id",
    "command",
    "group_id",
    "select",
    "exclude",
    "task_units",
)
RUN_ARGS_RESERVED: Final = ("venv_dir", "env", "retry_on", "cancel_grace_s", "partitioned")
"""Constructor arguments of the LOCAL, VIRTUALENV and WATCHER operators that pipeloom sets itself."""
WATCHER_ARGS_RESERVED: Final = (
    "producer_task_id",
    "run_root",
    "poll_interval",
    "watch_timeout_s",
    "workers",
)
DATABRICKS_ARGS_RESERVED: Final = (
    "timeout",  # databricks_timeout
    "poll",
    "poll_interval",
    "conn_id",
    "client_factory",
    "wait_timeout_s",
    "task_key",
    "launch_task_id",
    "max_attempts",
    "command",
    "pipeline",
    "ensure_job",
    "select",
    "exclude",
    "group_id",
)
"""Constructor arguments of the DATABRICKS-mode operators that pipeloom sets itself."""
POD_KWARGS_RESERVED: Final = (
    "cmds",
    "arguments",
    "image",
    "name",
    "do_xcom_push",
    *OPERATOR_ARGS_RESERVED,
)


def pod_keys(execution: ExecutionConfig) -> set[str]:
    """The keyword arguments dag.py's `_pod_kwargs` gives every pod operator: pipeloom's image,
    termination grace, namespace and env, and the user's `pod_kwargs`."""
    k8s = execution.kubernetes
    assert k8s is not None
    keys = {"image", "termination_grace_period", *k8s.pod_kwargs}
    if k8s.namespace is not None:
        keys.add("namespace")
    if execution.env or "env_vars" in k8s.pod_kwargs:
        keys.add("env_vars")
    return keys


def reserved_operator_args(execution: ExecutionConfig) -> set[str]:
    """The operator keyword arguments pipeloom sets in this mode: `operator_args` may not name
    them. `tests/airflow/test_reserved_args.py` checks the set against what dag.py passes. The
    keys of `pod_kwargs` are left out: they are reported as present in both."""
    reserved = set(OPERATOR_ARGS_RESERVED)
    if execution.mode is ExecutionMode.DATABRICKS:
        reserved |= set(DATABRICKS_ARGS_RESERVED)
    elif execution.mode is ExecutionMode.KUBERNETES:
        reserved.add("python")
        if execution.kubernetes is not None:
            reserved |= pod_keys(execution) - set(execution.kubernetes.pod_kwargs)
    else:
        reserved |= set(RUN_ARGS_RESERVED)
        if execution.mode is ExecutionMode.WATCHER:
            reserved |= set(WATCHER_ARGS_RESERVED)
    return reserved


def _absolute(path: str) -> bool:
    """Absolute on either platform: the worker that runs a unit may not be the parser's OS."""
    return posixpath.isabs(path) or ntpath.isabs(path)


def validate_configs(
    project: ProjectConfig,
    render: RenderConfig,
    execution: ExecutionConfig,
    operator_args: Mapping[str, Any],
    report: Report,
) -> None:
    """Report PLA001 and PLA002. Strings only: execution-side paths are never touched."""

    def bad(message: str, hint: str | None = None) -> None:
        report.add("PLA002", message, hint=hint)

    if execution.mode is ExecutionMode.DOCKER:
        report.add(
            "PLA001",
            "execution mode 'docker' is not supported",
            hint="use local, virtualenv, kubernetes, databricks or watcher",
        )
    if render.partitioned_assets:
        report.add(
            "PLW001",
            "RenderConfig.partitioned_assets is experimental (ADR-0072) and can change or "
            "disappear in any release",
            hint="see docs/reference/stability.md before you depend on it",
            context={"feature": "partitioned_assets"},
        )
        if not render.emit_assets:
            bad("partitioned_assets needs emit_assets", "set emit_assets=True")
        if execution.mode not in PARTITIONED_MODES:
            bad(
                f"partitioned_assets does not support execution mode '{execution.mode.value}'",
                "use local, virtualenv or watcher",
            )
    if render.load_method is LoadMode.MANIFEST and not project.manifest_path:
        bad("load_method 'manifest' needs project.manifest_path", "or use load_method 'project'")
    paths = {
        "project.project_dir": project.project_dir,
        "project.manifest_path": project.manifest_path,
        "project.cache_dir": project.cache_dir,
        "execution.project_dir": execution.project_dir,
        "execution.manifest_path": execution.manifest_path,
        "execution.virtualenv_dir": execution.virtualenv_dir,
        "execution.watcher_artifacts_root": execution.watcher_artifacts_root,
    }
    for name, value in paths.items():
        if value is not None and not _absolute(value):
            bad(f"{name} must be an absolute path, got '{value}'")
    if execution.mode is ExecutionMode.VIRTUALENV and not execution.virtualenv_dir:
        bad("execution mode 'virtualenv' needs execution.virtualenv_dir")
    for name in (
        "databricks_timeout",
        "databricks_poll_interval",
        "watcher_timeout",
        "watcher_poll_interval",
    ):
        if not getattr(execution, name) > 0:
            bad(f"execution.{name} must be a positive number of seconds")
    if execution.watcher_workers is not None and execution.watcher_workers < 1:
        bad(f"execution.watcher_workers must be 1 or more, got {execution.watcher_workers}")
    if execution.mode is ExecutionMode.WATCHER and is_unit_selection(
        Selection(render.select, render.exclude)
    ):
        bad(
            "a WATCHER selection made only of unit: selectors runs the producer in unit mode",
            "select models by name, tag or path instead",
        )
    if execution.mode is ExecutionMode.KUBERNETES:
        if execution.kubernetes is None or not execution.kubernetes.image:
            bad("execution mode 'kubernetes' needs execution.kubernetes.image")
        else:
            for key in sorted(set(execution.kubernetes.pod_kwargs) & set(POD_KWARGS_RESERVED)):
                bad(f"pod_kwargs.{key} is set by pipeloom", "remove it from pod_kwargs")
            both = set(execution.kubernetes.pod_kwargs) & set(operator_args)
            for key in sorted(both - set(POD_KWARGS_RESERVED)):
                bad(f"'{key}' is in both pod_kwargs and operator_args", "keep it in one of them")
    for key in sorted(set(operator_args) & reserved_operator_args(execution)):
        bad(f"operator_args.{key} is set by pipeloom", "remove it from operator_args")
    try:
        fields = {f for _, f, _, _ in string.Formatter().parse(render.asset_uri) if f is not None}
    except ValueError as err:
        bad(f"asset_uri is not a valid template: {err}")
        return
    for name in sorted(fields - set(PLACEHOLDERS)):
        bad(f"asset_uri has an unknown placeholder '{{{name}}}'", f"use: {', '.join(PLACEHOLDERS)}")
