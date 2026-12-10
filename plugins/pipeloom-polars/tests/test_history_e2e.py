"""History checks and the reconcile data test on polars (ADR-0057)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from tests.conftest import make_project

from pipeloom.api import Project, ProjectOptions
from pipeloom.runtime.run import RunOptions
from pipeloom.testing.clock import FakeClock

YML = (
    "config_version: 1\nname: hist\ntargets:\n  dev:\n    engine:\n      kind: polars\n"
    "    catalog:\n      kind: filesystem\n      root: wh\n"
)


def _run(root: Path, run_id: str, minute: int, **opts: Any) -> Any:
    clock = FakeClock(datetime(2026, 1, 1, 0, minute, tzinfo=UTC), step=timedelta(0))
    project = Project(ProjectOptions(project_dir=root, env={}), clock=clock, invocation_id=run_id)
    return project.run(RunOptions(run_id=run_id, workers=1, **opts))


def _entries(outcome: Any, model: str) -> list[dict[str, Any]]:
    import json

    doc = json.loads(outcome.run_results.read_bytes())
    row = next(r for r in doc["results"] if r["unique_id"] == f"model.hist.{model}")
    entries: list[dict[str, Any]] = row["expectations"]
    return entries


def test_change_vs_last_warns_only_on_the_jump(tmp_path: Path) -> None:
    counter = tmp_path / "n.txt"
    model = (
        "import polars as pl\n"
        "from pipeloom import model\n\n\n"
        "@model(expectations=[{'name': 'rows', 'on_violation': 'warn', 'check': {'row_count': "
        "{'change_vs_last': {'op': '<=', 'value': 0.5}}}}])\n"
        f"def a(ctx):\n    n = int(open({counter.as_posix()!r}).read())\n"
        "    return pl.LazyFrame({'id': list(range(n))})\n"
    )
    make_project(tmp_path, {"pipeloom.yml": YML, "models/m.py": model}, convert=False)
    seen = []
    for i, n in enumerate((10, 11, 40)):
        counter.write_text(str(n), encoding="utf-8")
        out = _run(tmp_path, f"r{i}", i)
        assert out.exit_code == 0
        seen.append(_entries(out, "a")[0])
    assert [e["failed"] for e in seen] == [0, 0, 1]
    assert all("config_hash" in e for e in seen)
    # a full refresh stays out of the baseline: the next run compares with run r2, not r3
    counter.write_text("400", encoding="utf-8")
    out = _run(tmp_path, "r3", 3, full_refresh=True)
    assert _entries(out, "a")[0]["baseline"] is False
    counter.write_text("41", encoding="utf-8")
    assert _entries(_run(tmp_path, "r4", 4), "a")[0]["failed"] == 0


def test_reconcile_reports_a_missing_and_a_drifted_group(tmp_path: Path) -> None:
    models = (
        "import polars as pl\n"
        "from pipeloom import model, ref\n\n\n"
        "@model()\ndef parent(ctx):\n"
        "    return pl.LazyFrame({'k': ['a', 'b', 'c'], 'v': [1.0, 2.0, 3.0]})\n\n\n"
        "@model(data_tests=[{'name': 'same', 'on_violation': 'warn', 'check': {'reconcile': {"
        "'to': {'ref': 'parent'}, 'group_by': ['k'], 'measure': 'v', "
        "'where': [{'column': 'k', 'op': '!=', 'value': 'z'}], 'rel_tolerance': 0.01}}}])\n"
        "def child(ctx, parent=ref('parent')):\n"
        "    return pl.LazyFrame({'k': ['a', 'b', 'z', 'd'], 'v': [1.0, 2.5, 9.0, 4.0]})\n"
    )
    make_project(tmp_path, {"pipeloom.yml": YML, "models/m.py": models}, convert=False)
    out = _run(tmp_path, "r", 0, data_tests=True)
    assert out.exit_code == 0, [d.message for d in out.diagnostics]
    entry = next(e for e in _entries(out, "child") if e["name"] == "same")
    # c is missing from the child, d from the parent, b drifted; z is filtered out
    assert entry["kind"] == "reconcile" and entry["failed"] == 3
