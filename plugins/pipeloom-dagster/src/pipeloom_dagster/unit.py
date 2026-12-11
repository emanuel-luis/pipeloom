"""Run one unit in a child process and read what it left behind (ADR-0049 protocol)."""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pipeloom.artifacts.layout import RunPaths

TAIL = 4000
"""Characters of the child's output kept in a failure message."""


@dataclass(frozen=True)
class UnitCommand:
    """Everything a materialization needs to run its unit."""

    unit_id: str
    argv: tuple[str, ...]
    """The unit graph argv with `{project_dir}` and `{manifest}` filled; `{run_id}` is not."""
    artifacts_root: Path
    data_tests: bool


@dataclass(frozen=True)
class UnitOutcome:
    exit_code: int
    row: Mapping[str, Any] | None
    """The newest attempt row of the unit in this run, if the child wrote one."""
    output: str


def command(cmd: UnitCommand, run_id: str, partition_key: str | None) -> list[str]:
    argv = [a.replace("{run_id}", run_id) for a in cmd.argv]
    assert argv[:2] == ["pipeloom", "run"]
    extra = ["--orchestrator-id", f"dagster_run_id={run_id.removeprefix('dagster-')}"]
    if cmd.data_tests:
        extra += ["--data-tests", "true"]
    if partition_key is not None:
        extra += ["--partition-key", partition_key]
    return [sys.executable, "-m", "pipeloom", "run", *argv[2:], *extra]


def latest_attempt(
    root: Path, run_id: str, unit_id: str, floor: int = 1
) -> Mapping[str, Any] | None:
    """The newest attempt row numbered `floor` or more: a retry reuses the run id, and a child that
    died before writing must not report the previous attempt."""
    paths = RunPaths(root, run_id)
    numbers = [n for n in paths.attempt_numbers(unit_id) if n >= floor]
    if not numbers:
        return None
    doc = json.loads(paths.attempt(unit_id, numbers[-1]).read_text(encoding="utf-8"))
    return doc if isinstance(doc, dict) else None


def run_unit(
    cmd: UnitCommand,
    run_id: str,
    partition_key: str | None,
    env: Mapping[str, str] | None = None,
    extra_args: Sequence[str] = (),
) -> UnitOutcome:
    floor = RunPaths(cmd.artifacts_root, run_id).next_attempt(cmd.unit_id)
    # ponytail: subprocess.run kills the child on KeyboardInterrupt only; no SIGTERM grace.
    done = subprocess.run(
        [*command(cmd, run_id, partition_key), *extra_args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=None if env is None else dict(env),
        check=False,
    )
    row = latest_attempt(cmd.artifacts_root, run_id, cmd.unit_id, floor)
    return UnitOutcome(done.returncode, row, (done.stdout + done.stderr)[-TAIL:])
