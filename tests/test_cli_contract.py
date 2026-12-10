"""`pipeloom contract export` (ADR-0074): the contract validates against the vendored ODCS schema."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import CliRunner
from jsonschema import Draft201909Validator

from pipeloom.cli import main
from pipeloom.quality.threshold import Threshold
from tests.conftest import make_project

ENV = {"PIPELOOM_TARGET": "", "PIPELOOM_DISABLE_PLUGIN_AUTOLOAD": ""}
SCHEMA = Path(__file__).parent / "fixtures" / "odcs" / "odcs-json-schema-v3.1.0.json"
PROJECT = "config_version: 1\nname: shop\ntargets:\n  dev:\n    engine:\n      kind: memory\n    catalog:\n      kind: memory\n    naming:\n      kind: none\n"
MODEL = 'from pipeloom import model\n\n\n@model(\n    description="Orders.",\n    columns=[\n        {"name": "id", "dtype": "int64", "nullable": False},\n        {"name": "name", "dtype": "string"},\n        {"name": "blob", "dtype": "binary"},\n        {"name": "ts", "dtype": "timestamp[us, UTC]"},\n    ],\n    expectations=[\n        {"name": "ids", "check": {"not_null": ["id"]}},\n        {"name": "uniq", "check": {"unique": ["id"]}, "on_violation": "warn"},\n        {"name": "pair", "check": {"unique": ["id", "name"]}},\n        {"name": "rng", "check": {"range": {"column": "id", "min": 1, "max": 9}}},\n        {"name": "vals", "check": {"accepted_values": {"column": "name", "values": ["a", "b"]}}},\n        {"name": "rx", "check": {"regex": {"column": "name", "pattern": "^a"}}},\n        {"name": "rows", "check": {"row_count": {"min": 1, "max": 100}}},\n        {"name": "fresh", "check": {"freshness": {"column": "ts", "max_age": "1d"}}},\n    ],\n)\ndef orders(ctx):\n    return ctx.sql("select 1 as id")\n'


def _project(tmp_path: Path) -> Path:
    return make_project(tmp_path, {"pipeloom.yml": PROJECT, "models/m.py": MODEL}, convert=False)


def _export(project: Path, *args: str) -> Any:
    return CliRunner().invoke(
        main, ["contract", "export", "orders", "--project-dir", str(project), *args], env=ENV
    )


def test_contract_validates_and_lossy_mappings_warn(tmp_path: Path) -> None:
    result = _export(_project(tmp_path), "--log-format", "json")
    assert result.exit_code == 0, result.stderr
    doc = yaml.safe_load(result.stdout)
    assert (
        list(Draft201909Validator(json.loads(SCHEMA.read_text(encoding="utf-8"))).iter_errors(doc))
        == []
    )
    assert doc["kind"] == "DataContract" and doc["version"] == "1.0.0"
    obj = doc["schema"][0]
    props = {p["name"]: p for p in obj["properties"]}
    assert props["id"]["required"] is True and props["id"]["logicalType"] == "integer"
    assert "logicalType" not in props["blob"] and props["blob"]["physicalType"] == "binary"
    assert props["id"]["logicalTypeOptions"] == {"minimum": 1, "maximum": 9}
    assert {q["metric"] for q in obj["quality"]} == {"duplicateValues", "rowCount"}
    codes = [json.loads(ln)["data"].get("code") for ln in result.stderr.splitlines()]
    assert "PLQ355" in codes and "PLQ356" in codes


def test_range_on_a_string_column_is_lossy(tmp_path: Path) -> None:
    model = MODEL.replace('"column": "id", "min"', '"column": "name", "min"')
    project = make_project(tmp_path, {"pipeloom.yml": PROJECT, "models/m.py": model}, convert=False)
    result = _export(project, "--log-format", "json")
    assert result.exit_code == 0, result.stderr
    doc = yaml.safe_load(result.stdout)
    props = {p["name"]: p for p in doc["schema"][0]["properties"]}
    assert "logicalTypeOptions" not in props["name"] and "logicalTypeOptions" not in props["id"]
    assert any(
        "Check rng" in json.loads(ln)["data"].get("message", "")
        for ln in result.stderr.splitlines()
    )


def _lossy_messages(result: Any) -> list[str]:
    return [json.loads(ln)["data"].get("message", "") for ln in result.stderr.splitlines()]


def test_history_checks_and_reconcile_are_lossy(tmp_path: Path) -> None:
    model = MODEL.replace(
        '"row_count": {"min": 1, "max": 100}',
        '"row_count": {"min": 1, "max": 100, "change_vs_last": {"op": "<=", "value": 0.5}}',
    ).replace(
        "\n)\ndef orders",
        '\n    data_tests=[{"name": "rec", "check": {"reconcile": {"to": {"ref": "parent"}, "group_by": ["id"], "measure": "id"}}}],\n)\ndef orders',
    )
    parent = 'from pipeloom import model\n\n\n@model()\ndef parent(ctx):\n    return ctx.sql("select 1 as id")\n'
    files = {"pipeloom.yml": PROJECT, "models/m.py": model, "models/p.py": parent}
    result = _export(make_project(tmp_path, files, convert=False), "--log-format", "json")
    assert result.exit_code == 0, result.stderr
    msgs = _lossy_messages(result)
    assert any("Check rows" in m and "a row_count history check" in m for m in msgs)
    assert any("Check rec" in m and "reconcile" in m for m in msgs)


def test_output_json_out_and_version(tmp_path: Path) -> None:
    project = _project(tmp_path)
    result = _export(
        project, "--output", "json", "--out", "c/orders.json", "--contract-version", "2.1.0"
    )
    assert result.exit_code == 0, result.stderr
    doc = json.loads((project / "c" / "orders.json").read_text(encoding="utf-8"))
    assert doc["version"] == "2.1.0" and doc["id"] == "shop.orders"
    assert result.stdout.strip() == (project / "c" / "orders.json").as_posix()


def test_unknown_model_is_a_usage_error(tmp_path: Path) -> None:
    result = CliRunner().invoke(
        main, ["contract", "export", "nope", "--project-dir", str(_project(tmp_path))], env=ENV
    )
    assert result.exit_code == 2


@pytest.mark.parametrize(
    ("op", "x", "ok"),
    [
        ("<", 1, True),
        ("<=", 2, True),
        (">", 2, False),
        (">=", 2, True),
        ("==", 3, False),
        ("!=", 3, True),
    ],
)
def test_threshold(op: Any, x: float, ok: bool) -> None:
    assert Threshold(op, 2).passes(x) is ok
