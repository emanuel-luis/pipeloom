"""The Databricks CLI a bundle is deployed with, checked against the range pipeloom was tested on.

pipeloom never runs the CLI to deploy (that is the SDK's job), and sets no floor in the bundle. The
`bundle` command only looks at `databricks --version` and warns (PLD016). A CLI that is not
installed, or whose output has no version, is silent.
"""

from __future__ import annotations

import re
import shutil
import subprocess
from typing import Final

from pipeloom.diagnostics import Report

MIN_CLI: Final = (0, 279, 0)
"""The first CLI with the direct deployment engine (DATABRICKS_BUNDLE_ENGINE=direct)."""
BELOW_CLI: Final = (2, 0, 0)
"""The first major version that was not tested; releases below it are in the range."""
_VERSION = re.compile(r"(\d+)\.(\d+)\.(\d+)")


def cli_version_text() -> str | None:
    """The output of `databricks --version`, or None when there is no CLI or it does not answer."""
    exe = shutil.which("databricks")
    if exe is None:
        return None
    try:
        done = subprocess.run(
            [exe, "--version"], capture_output=True, text=True, timeout=10, check=False
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return done.stdout.strip() or None


def _dotted(version: tuple[int, ...]) -> str:
    return ".".join(map(str, version))


def check_cli_version(report: Report, text: str | None) -> None:
    """PLD016 (a warning) when the version in `text` is outside [MIN_CLI, BELOW_CLI)."""
    found = None if text is None else _VERSION.search(text)
    if found is None:
        return
    version = tuple(int(g) for g in found.groups())
    if MIN_CLI <= version < BELOW_CLI:
        return
    report.add(
        "PLD016",
        f"Databricks CLI {_dotted(version)} is outside the range pipeloom checks bundles with "
        f"({_dotted(MIN_CLI)} up to, not including, {_dotted(BELOW_CLI)})",
        hint="install a CLI in the range before 'databricks bundle validate' or deploy; "
        "pipeloom sets no floor in the bundle",
        context={"version": _dotted(version)},
    )
