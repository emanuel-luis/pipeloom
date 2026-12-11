from __future__ import annotations

from typing import Any

from pipeloom.diagnostics import Report
from pipeloom_airflow.config import (
    ExecutionConfig,
    ExecutionMode,
    KubernetesConfig,
    LoadMode,
    ProjectConfig,
    RenderConfig,
    validate_configs,
)
from pipeloom_airflow.errors import PipeloomAirflowError
from pipeloom_airflow.version import check_airflow_version, check_partition_support


def check(
    project: ProjectConfig | None = None,
    render: RenderConfig | None = None,
    execution: ExecutionConfig | None = None,
    args: dict[str, Any] | None = None,
) -> list[tuple[str, str]]:
    report = Report()
    validate_configs(
        project or ProjectConfig("/p", manifest_path="/p/m.json"),
        render or RenderConfig(),
        execution or ExecutionConfig(),
        args or {},
        report,
    )
    return [(d.code, d.message) for d in report.sorted()]


def test_a_good_configuration_is_clean() -> None:
    assert check() == []
    assert check(render=RenderConfig(load_method=LoadMode.PROJECT)) == []


def test_databricks_timeout_and_poll_interval_must_be_positive() -> None:
    bad = ExecutionConfig(
        mode=ExecutionMode.DATABRICKS, databricks_timeout=0, databricks_poll_interval=-1
    )
    assert check(execution=bad) == [
        ("PLA002", "execution.databricks_poll_interval must be a positive number of seconds"),
        ("PLA002", "execution.databricks_timeout must be a positive number of seconds"),
    ]
    assert ExecutionConfig().databricks_timeout == 86400.0


def test_watcher_settings_are_validated() -> None:
    assert check(execution=ExecutionConfig(mode=ExecutionMode.WATCHER)) == []
    bad = ExecutionConfig(
        mode=ExecutionMode.WATCHER,
        watcher_workers=0,
        watcher_poll_interval=0,
        watcher_timeout=-1,
        watcher_artifacts_root="rel/root",
    )
    assert check(execution=bad) == [
        ("PLA002", "execution.watcher_artifacts_root must be an absolute path, got 'rel/root'"),
        ("PLA002", "execution.watcher_poll_interval must be a positive number of seconds"),
        ("PLA002", "execution.watcher_timeout must be a positive number of seconds"),
        ("PLA002", "execution.watcher_workers must be 1 or more, got 0"),
    ]
    assert ExecutionConfig().watcher_timeout == 86400.0
    assert ExecutionConfig().watcher_poll_interval == 10.0


def test_a_watcher_selection_of_unit_atoms_only_is_pla002() -> None:
    watcher = ExecutionConfig(mode=ExecutionMode.WATCHER)
    units = RenderConfig(select=("unit:a", "unit:b"))
    assert check(render=units, execution=watcher) == [
        (
            "PLA002",
            "a WATCHER selection made only of unit: selectors runs the producer in unit mode",
        )
    ]
    assert check(render=RenderConfig(select=("unit:a", "tag:x")), execution=watcher) == []
    assert check(render=units) == []


def test_docker_is_pla001() -> None:
    assert [c for c, _ in check(execution=ExecutionConfig(mode=ExecutionMode.DOCKER))] == ["PLA001"]


def test_manifest_needs_a_path() -> None:
    found = check(project=ProjectConfig("/p"))
    assert found == [("PLA002", "load_method 'manifest' needs project.manifest_path")]


def test_relative_paths_are_pla002_on_either_platform() -> None:
    found = check(project=ProjectConfig("/p", manifest_path="m.json", cache_dir="c"))
    assert [m for _, m in found] == [
        "project.cache_dir must be an absolute path, got 'c'",
        "project.manifest_path must be an absolute path, got 'm.json'",
    ]
    ok = ProjectConfig("C:\\proj", manifest_path="\\\\host\\share\\m.json")
    assert check(project=ok) == []


def test_virtualenv_needs_a_directory() -> None:
    found = check(execution=ExecutionConfig(mode=ExecutionMode.VIRTUALENV))
    assert [c for c, _ in found] == ["PLA002"]
    assert (
        check(execution=ExecutionConfig(mode=ExecutionMode.VIRTUALENV, virtualenv_dir="/v")) == []
    )


def test_kubernetes_needs_an_image_and_owns_some_pod_keys() -> None:
    k8s = ExecutionConfig(mode=ExecutionMode.KUBERNETES)
    assert [c for c, _ in check(execution=k8s)] == ["PLA002"]
    empty = ExecutionConfig(mode=ExecutionMode.KUBERNETES, kubernetes=KubernetesConfig(""))
    assert [c for c, _ in check(execution=empty)] == ["PLA002"]
    owned = {k: 1 for k in ("cmds", "arguments", "image", "name", "task_id", "deferrable")}
    owned["do_xcom_push"] = 1
    bad = ExecutionConfig(
        mode=ExecutionMode.KUBERNETES, kubernetes=KubernetesConfig("i", pod_kwargs=owned)
    )
    assert len(check(execution=bad)) == 7
    fine = ExecutionConfig(
        mode=ExecutionMode.KUBERNETES,
        kubernetes=KubernetesConfig("i", pod_kwargs={"volumes": []}),
    )
    assert check(execution=fine) == []


def test_operator_args_own_keys() -> None:
    keys = [
        "task_id",
        "retries",
        "retry_delay",
        "trigger_rule",
        "outlets",
        "execution_timeout",
        "deferrable",
    ]
    assert len(check(args=dict.fromkeys(keys, 1))) == 7
    assert check(args={"pool": "p", "queue": "q"}) == []


def test_operator_args_own_the_constructor_kwargs_of_each_mode() -> None:
    run_keys = ["unit_id", "command", "task_group", "venv_dir", "env", "retry_on", "partitioned"]
    assert len(check(args=dict.fromkeys(run_keys, 1))) == len(run_keys)
    watcher = ExecutionConfig(mode=ExecutionMode.WATCHER)
    found = check(execution=watcher, args={"poll_interval": 1, "run_root": "x"})
    assert [c for c, _ in found] == ["PLA002"] * 2
    assert check(args={"poll_interval": 1}) == []  # only WATCHER mode sets it


def test_pod_defaults_and_finalize_kwargs_are_owned_too() -> None:
    k8s = ExecutionConfig(
        mode=ExecutionMode.KUBERNETES,
        env={"A": "b"},
        kubernetes=KubernetesConfig("i", namespace="ns"),
    )
    keys = ["image", "namespace", "env_vars", "termination_grace_period", "select", "task_units"]
    assert len(check(execution=k8s, args=dict.fromkeys(keys, 1))) == len(keys)
    watcher = ExecutionConfig(mode=ExecutionMode.WATCHER)
    assert len(check(execution=watcher, args={"workers": 2})) == 1


def test_databricks_operator_args_own_more_keys() -> None:
    owned = ["timeout", "poll", "conn_id", "poll_interval", "client_factory", "task_key"]
    databricks = ExecutionConfig(mode=ExecutionMode.DATABRICKS)
    found = check(execution=databricks, args=dict.fromkeys(owned, 1))
    assert [c for c, _ in found] == ["PLA002"] * len(owned)
    assert "operator_args.timeout is set by pipeloom" in [m for _, m in found]
    assert check(args={"timeout": 5}) == []  # only DATABRICKS mode sets it


def test_asset_uri_placeholders() -> None:
    assert check(render=RenderConfig(asset_uri="x://{project}/{model}/{unique_id}")) == []
    found = check(render=RenderConfig(asset_uri="x://{schema}"))
    assert found == [
        ("PLA002", "asset_uri has an unknown placeholder '{schema}'"),
    ]
    assert [c for c, _ in check(render=RenderConfig(asset_uri="x://{"))] == ["PLA002"]


def test_the_error_formats_its_diagnostics() -> None:
    report = Report()
    report.add("PLA002", "boom")
    err = PipeloomAirflowError(report.sorted())
    assert "PLA002" in str(err) and "boom" in str(err)
    assert err.diagnostics == report.sorted()


def test_partitioned_assets_need_emit_assets_and_a_mode_that_reports_partitions() -> None:
    on = RenderConfig(emit_assets=True, partitioned_assets=True)
    assert [c for c, _ in check(render=on)] == ["PLW001"]  # experimental, ADR-0072
    assert check() == []
    for mode in (ExecutionMode.VIRTUALENV, ExecutionMode.WATCHER):
        found = check(render=on, execution=ExecutionConfig(mode=mode, virtualenv_dir="/v"))
        assert [c for c, _ in found] == ["PLW001"]
    codes = [
        (c, m) for c, m in check(render=RenderConfig(partitioned_assets=True)) if c != "PLW001"
    ]
    assert [c for c, _ in codes] == ["PLA002"] and "emit_assets" in codes[0][1]
    for mode in (ExecutionMode.KUBERNETES, ExecutionMode.DATABRICKS):
        found = check(render=on, execution=ExecutionConfig(mode=mode))
        assert any("does not support execution mode" in m for _, m in found)


def test_the_partition_version_table() -> None:
    table = {"3.2.2": False, "3.3.0": True, "3.4.0rc2": True, "3.9.1": True, "4.0.0": False}
    for version, ok in table.items():
        report = Report()
        assert check_partition_support(version, report) is ok
        assert [d.code for d in report.sorted()] == ([] if ok else ["PLA010"])


def test_version_table() -> None:
    table = {
        "3.2.0": True,
        "3.3.2": True,
        "3.4.0rc2": True,
        "3.1.9": False,
        "3.0.6": False,
        "2.11.0": False,
        "4.0.0": False,
        "junk": False,
    }
    for version, ok in table.items():
        report = Report()
        assert check_airflow_version(version, report) is ok
        assert [d.code for d in report.sorted()] == ([] if ok else ["PLA005"])
