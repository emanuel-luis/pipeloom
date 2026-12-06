"""Scenarios for the case files of the Databricks codes that need no project (`tests/cases`)."""

from __future__ import annotations

from pathlib import Path

from pipeloom.diagnostics import Diagnostic, Report
from pipeloom_databricks.cli_check import check_cli_version


def pld016(project_dir: Path) -> list[Diagnostic]:
    """A Databricks CLI below the first version with the direct deployment engine."""
    report = Report()
    check_cli_version(report, "Databricks CLI v0.200.1")
    return list(report.sorted())
