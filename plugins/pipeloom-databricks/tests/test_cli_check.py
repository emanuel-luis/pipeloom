"""The Databricks CLI version check of `pipeloom databricks bundle` (PLD016, ADR-0073)."""

from __future__ import annotations

import subprocess
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from click.testing import CliRunner

from pipeloom.diagnostics import Report
from pipeloom_databricks import cli_check
from pipeloom_databricks.cli import databricks
from pipeloom_databricks.cli_check import BELOW_CLI, MIN_CLI, check_cli_version, cli_version_text

Sim = Any
ROOT = Path(__file__).resolve().parents[3]


def codes(text: str | None) -> list[str]:
    report = Report()
    check_cli_version(report, text)
    return [d.code for d in report.sorted()]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Databricks CLI v0.279.0", []),
        ("Databricks CLI v1.18.0", []),
        ("Databricks CLI v1.999.9", []),
        ("Databricks CLI v0.278.9", ["PLD016"]),
        ("Databricks CLI v2.0.0", ["PLD016"]),
        ("Version 0.18.0", ["PLD016"]),
        ("something else", []),
        (None, []),
    ],
)
def test_the_range_is_checked_without_a_floor_in_the_bundle(
    text: str | None, expected: list[str]
) -> None:
    assert codes(text) == expected


def test_no_cli_or_no_answer_is_silent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_check.shutil, "which", lambda name: None)
    assert cli_version_text() is None
    monkeypatch.setattr(cli_check.shutil, "which", lambda name: "/bin/databricks")

    def boom(*args: object, **kwargs: object) -> None:
        raise subprocess.TimeoutExpired("databricks", 10)

    monkeypatch.setattr(cli_check.subprocess, "run", boom)
    assert cli_version_text() is None
    ok = SimpleNamespace(stdout="Databricks CLI v1.2.3\n")
    monkeypatch.setattr(cli_check.subprocess, "run", lambda *a, **k: ok)
    assert cli_version_text() == "Databricks CLI v1.2.3"


def bundle(s: Sim, tmp_path: Path) -> Any:
    (tmp_path / "databricks.yml").write_text("bundle: {name: sim}\n", encoding="utf-8")
    argv = [
        "bundle",
        "--project-dir",
        str(s.root),
        "--target",
        "prod",
        "--out",
        str(tmp_path / "r"),
    ]
    return CliRunner().invoke(databricks, argv)


@pytest.mark.parametrize(("text", "warns"), [("Databricks CLI v0.100.0", True), (None, False)])
def test_bundle_warns_about_a_cli_outside_the_range_and_still_writes(
    sim: Callable[..., Sim],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    text: str | None,
    warns: bool,
) -> None:
    monkeypatch.setattr("pipeloom_databricks.cli.cli_version_text", lambda: text)
    r = bundle(sim(), tmp_path)
    assert r.exit_code == 0, r.stderr
    assert ("PLD016" in r.stderr) is warns
    assert (tmp_path / "r").is_dir()


def test_the_ci_minimum_leg_installs_the_floor_of_the_check() -> None:
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert f"- leg: min\n            version: {'.'.join(map(str, MIN_CLI))}\n" in ci
    assert BELOW_CLI > MIN_CLI
