"""schema_contract (ADR-0059): modes per entity in a run, the freeze flag, and the legacy mapping."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from pipeloom.cli import main
from pipeloom.runtime.schema_policy import LEGACY, Contract, contract_for
from tests.conftest import make_project

SEED = "main.a: [{id: 1, v: 10}]"


def _project(tmp_path: Path, write: str, sql: str, seed: str = SEED) -> Path:
    tables = f", tables: {{{seed}}}" if seed else ""
    return make_project(
        tmp_path,
        {
            "pipeloom.yml": (
                "config_version: 1\nname: shop\npython_paths: [src]\n"
                "targets:\n  dev:\n"
                f"    engine: {{kind: memory, root: store{tables}}}\n"
                "    catalog: {kind: memory, root: store}\n"
                "    naming: {kind: none}\n"
            ),
            "models/m.yml": f"models:\n  - name: a\n    sql: {sql}\n    write: {write}\n",
        },
    )


def _run(root: Path, *flags: str) -> dict[str, Any]:
    argv = ["run", "--project-dir", str(root), "--log-format", "json", "--run-id", "r1", *flags]
    CliRunner().invoke(main, argv, env={"PIPELOOM_TARGET": "", "PIPELOOM_USER": "tester"})
    doc: dict[str, Any] = json.loads((root / "target/runs/r1/run_results.json").read_bytes())
    return doc


def _row(doc: dict[str, Any]) -> dict[str, Any]:
    (row,) = doc["results"]
    out: dict[str, Any] = row
    return out


ADD = "select 2 as id, 20 as v, 'n' as extra"
CASES = [
    # contract, sql, seed, entity, mode, status
    ("{new_column: fail}", ADD, SEED, "new_column", "fail", "failed"),
    ("{new_column: evolve}", ADD, SEED, "new_column", "evolve", "succeeded"),
    ("{new_column: drop_value}", ADD, SEED, "new_column", "drop_value", "succeeded"),
    ("{type_change: fail}", "select 2 as id, 'x' as v", SEED, "type_change", "fail", "failed"),
    (
        "{type_change: drop_value}",
        "select 2 as id, 3.0 as v",
        SEED,
        "type_change",
        "drop_value",
        "succeeded",
    ),
    ("{new_table: fail}", "select 1 as id", "", "new_table", "fail", "failed"),
]


@pytest.mark.parametrize(("contract", "sql", "seed", "entity", "mode", "status"), CASES)
def test_entity_and_mode_are_recorded(
    tmp_path: Path, contract: str, sql: str, seed: str, entity: str, mode: str, status: str
) -> None:
    root = _project(tmp_path, f"{{strategy: append, schema_contract: {contract}}}", sql, seed)
    row = _row(_run(root))
    assert row["status"] == status
    change = row["schema_changes"][0]
    assert (change["entity"], change["mode"]) == (entity, mode)
    if status == "failed":
        assert row["error"]["code"] == "PLM202"
        assert change["action"] == "rejected" and "schema_contract" in row["error"]["message"]


def test_evolve_adds_the_column_and_drop_value_keeps_the_table(tmp_path: Path) -> None:
    root = _project(tmp_path, "{strategy: append, schema_contract: {new_column: drop_value}}", ADD)
    assert _row(_run(root))["schema_changes"][0]["action"] == "ignored"


def test_the_contract_wins_over_on_schema_change(tmp_path: Path) -> None:
    write = "{strategy: append, on_schema_change: sync_all_columns, schema_contract: {new_column: fail}}"
    root = _project(tmp_path, write, ADD)
    assert _row(_run(root))["status"] == "failed"


def test_freeze_fails_a_change_the_model_allows(tmp_path: Path) -> None:
    root = _project(tmp_path, "{strategy: append, on_schema_change: append_new_columns}", ADD)
    row = _row(_run(root, "--schema-contract", "freeze"))
    assert row["status"] == "failed" and row["error"]["code"] == "PLM202"
    assert row["schema_changes"][0]["mode"] == "fail"


def test_freeze_allows_a_first_build_and_an_unchanged_schema(tmp_path: Path) -> None:
    root = _project(tmp_path, "{strategy: append}", "select 1 as id", seed="")
    doc = _run(root, "--schema-contract", "freeze")
    assert _row(doc)["status"] == "succeeded" and doc["args"]["schema_contract"] == "freeze"


def test_no_freeze_leaves_the_arg_out(tmp_path: Path) -> None:
    root = _project(tmp_path, "{strategy: append}", "select 1 as id", seed="")
    assert "schema_contract" not in _run(root)["args"]


def test_freeze_takes_only_freeze(tmp_path: Path) -> None:
    root = _project(tmp_path, "{strategy: append}", "select 1 as id", seed="")
    argv = ["run", "--project-dir", str(root), "--schema-contract", "evolve"]
    assert CliRunner().invoke(main, argv).exit_code == 2


def test_legacy_policies_map_onto_contracts() -> None:
    assert LEGACY["append_new_columns"] == Contract("evolve", "evolve", "fail", "keep")
    assert contract_for("fail", None) == LEGACY["fail"]
    frozen = contract_for("sync_all_columns", None, freeze=True)
    assert (frozen.new_table, frozen.new_column, frozen.type_change) == ("evolve", "fail", "fail")


def test_freeze_also_applies_to_a_write_that_replaces_the_table(tmp_path: Path) -> None:
    root = _project(tmp_path, "{strategy: overwrite}", ADD)
    row = _row(_run(root, "--schema-contract", "freeze"))
    assert row["status"] == "failed" and row["error"]["code"] == "PLM202"
    assert "--schema-contract freeze" in row["error"]["message"]
    assert "without --schema-contract freeze" in row["error"]["hint"]


def test_freeze_does_not_stop_a_full_refresh(tmp_path: Path) -> None:
    root = _project(tmp_path, "{strategy: overwrite}", ADD)
    assert (
        _row(_run(root, "--schema-contract", "freeze", "--full-refresh"))["status"] == "succeeded"
    )


def test_retry_keeps_the_freeze(tmp_path: Path) -> None:
    root = _project(tmp_path, "{strategy: append}", ADD)
    assert _row(_run(root, "--schema-contract", "freeze"))["status"] == "failed"
    argv = ["retry", "--project-dir", str(root), "--from", "r1", "--run-id", "r2"]
    CliRunner().invoke(main, argv, env={"PIPELOOM_TARGET": "", "PIPELOOM_USER": "tester"})
    doc = json.loads((root / "target/runs/r2/run_results.json").read_bytes())
    assert doc["args"]["schema_contract"] == "freeze"
    assert _row(doc)["status"] == "failed"
