"""The reconcile data test on DuckDB (ADR-0057)."""

from __future__ import annotations

import json
from pathlib import Path

from tests.conftest import make_project

from pipeloom.api import Project, ProjectOptions
from pipeloom.runtime.run import RunOptions
from pipeloom.testing.clock import FakeClock

YML = (
    "config_version: 1\nname: hist\ntargets:\n  dev:\n"
    "    engine: {kind: duckdb}\n"
    "    catalog: {kind: duckdb, path: target/warehouse.duckdb}\n"
    "    state: {kind: json, path: .pipeloom/state}\n    naming: {kind: none}\n"
)

MODELS = (
    "from pipeloom import model, ref\n\n\n"
    "@model\ndef parent(ctx):\n"
    "    return ctx.sql(\"select * from (values ('a', 1.0), ('b', 2.0), ('c', 3.0)) t(k, v)\")\n\n\n"
    "@model(data_tests=[{'name': 'same', 'on_violation': 'warn', 'check': {'reconcile': {"
    "'to': {'ref': 'parent'}, 'group_by': ['k'], 'measure': 'v', "
    "'where': [{'column': 'k', 'op': '!=', 'value': 'z'}], 'rel_tolerance': 0.01}}}])\n"
    "def child(ctx, parent=ref('parent')):\n"
    "    return ctx.sql(\"select * from (values ('a', 1.0), ('b', 2.5), ('z', 9.0), ('d', 4.0)) t(k, v)\")\n"
)


def test_reconcile_reports_a_missing_and_a_drifted_group(tmp_path: Path) -> None:
    make_project(tmp_path, {"pipeloom.yml": YML, "models/m.py": MODELS}, convert=False)
    project = Project(ProjectOptions(project_dir=tmp_path, env={}), clock=FakeClock())
    out = project.run(RunOptions(run_id="r", workers=1, data_tests=True))
    assert out.exit_code == 0, [d.message for d in out.diagnostics]
    doc = json.loads(out.run_results.read_bytes())
    row = next(r for r in doc["results"] if r["unique_id"] == "model.hist.child")
    entry = next(e for e in row["expectations"] if e["name"] == "same")
    # c is missing from the child, d from the parent, b drifted; z is filtered out
    assert entry["kind"] == "reconcile" and entry["failed"] == 3
