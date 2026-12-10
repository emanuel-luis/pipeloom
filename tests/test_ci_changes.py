"""The CI path classifier (tools/ci_changes.py): a table of changed paths to expected outputs."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("ci_changes", ROOT / "tools" / "ci_changes.py")
assert spec and spec.loader
ci_changes = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ci_changes)

JOBS = ("spark", "duckdb", "airflow", "dagster", "databricks", "polars_floor", "perf", "demo")


def on(out: dict[str, str]) -> set[str]:
    return {j for j in JOBS if out[j] == "true"}


@pytest.mark.parametrize(
    "paths",
    [
        [],
        ["src/pipeloom/cli/main.py"],
        ["tests/test_cli_run.py"],
        ["pyproject.toml"],
        ["uv.lock"],
        [".github/workflows/ci.yml", "docs/index.md"],
        ["tools/versions.py"],
        ["plugins/pipeloom-polars/src/pipeloom_polars/spec.py"],
        ["plugins/pipeloom-spark/src/pipeloom_spark/spec.py", "src/pipeloom/api.py"],
        ["some/unknown/file.bin"],
        ["plugins/pipeloom-newcomer/src/x.py"],
    ],
)
def test_everything_runs(paths: list[str]) -> None:
    out = ci_changes.classify(paths)
    assert out["all"] == "true" and out["tests"] == ""
    assert on(out) == set(JOBS)


def test_spark_only_runs_spark_and_its_dependents() -> None:
    out = ci_changes.classify(["plugins/pipeloom-spark/src/pipeloom_spark/engine.py"])
    assert out["all"] == "false"
    # databricks imports spark, airflow's tests import databricks
    assert on(out) == {"spark", "databricks", "airflow"}
    tests = out["tests"].split()
    assert "plugins/pipeloom-spark/tests" in tests
    assert "plugins/pipeloom-databricks/tests" in tests
    assert "plugins/pipeloom-duckdb/tests" not in tests
    assert (
        "tests/runtime/test_reads_unit_tests.py" in tests
    )  # a core test that imports pipeloom_spark


def test_leaf_plugin_runs_only_itself() -> None:
    out = ci_changes.classify(["plugins/pipeloom-dagster/tests/test_definitions.py"])
    assert on(out) == {"dagster"}
    assert "plugins/pipeloom-dagster/tests" in out["tests"].split()
    assert "plugins/pipeloom-spark/tests" not in out["tests"]


def test_duckdb_turns_on_the_demo() -> None:
    out = ci_changes.classify(["plugins/pipeloom-duckdb/src/pipeloom_duckdb/spec.py"])
    assert on(out) == {"duckdb", "demo"}


def test_docs_only_runs_the_doc_readers() -> None:
    out = ci_changes.classify(
        ["docs/guide/x.md", "README.md", "changelog.d/feat-x.md", "mkdocs.yml"]
    )
    assert out["all"] == "false" and on(out) == set()
    assert set(ci_changes.DOC_TESTS) <= set(out["tests"].split())
    assert not any(t.startswith("plugins/") for t in out["tests"].split())


def test_tests_that_reach_a_plugin_by_engine_kind_are_included() -> None:
    duck = ci_changes.classify(["plugins/pipeloom-duckdb/src/pipeloom_duckdb/spec.py"])
    assert "tests/test_cli_demo.py" in duck["tests"].split()
    pandas = ci_changes.classify(["plugins/pipeloom-pandas/src/pipeloom_pandas/spec.py"])
    assert "tests/test_portable.py" in pandas["tests"].split()


def test_docs_changes_run_the_tests_that_open_docs() -> None:
    out = ci_changes.classify(["docs/examples/index.md"])
    assert "tests/examples/test_gallery.py" in out["tests"].split()


def test_examples_run_their_readers() -> None:
    out = ci_changes.classify(["examples/tpch_polars/pipeloom.yml"])
    assert out["all"] == "false" and on(out) == set()
    tests = out["tests"].split()
    assert "tests/examples" in tests and "tests/test_yaml_style.py" in tests


def test_other_workflows_only_run_the_yaml_style_reader() -> None:
    out = ci_changes.classify([".github/workflows/release.yml"])
    assert out["all"] == "false" and "tests/test_yaml_style.py" in out["tests"].split()


def test_windows_separators_are_normalised() -> None:
    out = ci_changes.classify(["plugins\\pipeloom-dagster\\src\\x.py"])
    assert on(out) == {"dagster"}


def test_main_all_flag(capsys: pytest.CaptureFixture[str]) -> None:
    assert ci_changes.main(["--all"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert "all=true" in lines and "spark=true" in lines and "tests=" in lines
