"""The read layer (ADR-0075)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from pipeloom.api import ArtifactReader, ReadError, catalog
from pipeloom.artifacts.layout import RunPaths
from pipeloom.artifacts.results import RESULTS_SCHEMA
from pipeloom.diagnostics import Report
from pipeloom.plan.manifest import read_manifest
from tests.conftest import FIXTURES


def _events(root: Path, run_id: str, inv: str, text: str) -> None:
    path = RunPaths(root, run_id).events(inv)
    path.parent.mkdir(parents=True)
    path.write_bytes(text.encode())


def test_events_by_offset_leave_a_partial_line(tmp_path: Path) -> None:
    _events(tmp_path, "r1", "i1", '{"a":1}\n{"a":2}\n{"a":')
    reader = ArtifactReader(tmp_path)
    first = reader.events("r1", "i1", limit=1)
    assert [e["a"] for e in first.events] == [1]
    rest = reader.events("r1", "i1", first.next_offset)
    assert [e["a"] for e in rest.events] == [2]
    again = reader.events("r1", "i1", rest.next_offset)
    assert again.events == () and again.next_offset == rest.next_offset
    assert reader.invocations("r1") == ("i1",)


@pytest.mark.parametrize("bad", ["..", "a/b", "a\\b", ".hidden", ""])
def test_ids_that_are_not_one_segment_are_refused(tmp_path: Path, bad: str) -> None:
    reader = ArtifactReader(tmp_path)
    with pytest.raises(ReadError):
        reader.events(bad, "i1")
    with pytest.raises(ReadError):
        reader.events("r1", bad)


@pytest.mark.parametrize("good", ["_nightly", "-1"])
def test_run_ids_the_cli_accepts_are_valid_segments(tmp_path: Path, good: str) -> None:
    # `pipeloom run --run-id` accepts [A-Za-z0-9._-]{1,64}; only a leading dot is refused here
    with pytest.raises(ReadError) as info:
        ArtifactReader(tmp_path).events(good, "i1")
    assert "is not a" not in str(info.value)


def _results_file(root: Path, run_id: str, started: str, rows: int) -> None:
    run = {
        "run_id": run_id,
        "project": "p",
        "target": "t",
        "plan_hash": "h",
        "status": "succeeded",
        "started_at": started,
        "ended_at": None,
        "counts": {},
    }
    results = [{"unit_id": str(i)} for i in range(rows)]
    doc = {"schema": RESULTS_SCHEMA, "args": {}, "run": run, "results": results}
    path = RunPaths(root, run_id).run_results
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")


def test_summaries_and_document_match_runs_without_parsing_the_rows(tmp_path: Path) -> None:
    _results_file(tmp_path, "a", "2026-01-01T00:00:00+00:00", 3)
    _results_file(tmp_path, "b", "2026-01-02T00:00:00+00:00", 20000)  # rows past the head read
    reader = ArtifactReader(tmp_path)
    full = reader.runs("p", "t")
    assert reader.summaries("p", "t") == {k: v.summary for k, v in full.items()}
    assert reader.document("b") == full["b"] and len(full["b"].rows) == 20000
    assert reader.document("missing") is None and reader.document("..") is None
    assert reader.summaries("p", "other") == {}


def test_events_with_a_limit_stop_reading(tmp_path: Path) -> None:
    _events(tmp_path, "r1", "i1", "".join(f'{{"a":{i}}}\n' for i in range(1000)))
    page = ArtifactReader(tmp_path).events("r1", "i1", limit=2)
    assert [e["a"] for e in page.events] == [0, 1] and page.next_offset == 16


def test_missing_and_foreign_files_raise(tmp_path: Path) -> None:
    reader = ArtifactReader(tmp_path)
    with pytest.raises(ReadError):
        reader.events("r1", "i1")
    with pytest.raises(ReadError):
        reader.results()
    (tmp_path / "run_results.json").write_text(json.dumps({"schema": "other"}))
    with pytest.raises(ReadError, match="is not a pipeloom.run_results/1 document"):
        reader.results(project="p")
    assert reader.runs("p", "ci") == {}


def test_catalog_lists_models_and_sources(tmp_path: Path) -> None:
    manifest = FIXTURES / "shop" / "manifest.json"
    if not manifest.is_file():  # the fixture ships no manifest: compile one
        from click.testing import CliRunner

        from pipeloom.cli import main

        manifest = tmp_path / "manifest.json"
        args = ["compile", "--project-dir", str(FIXTURES / "shop"), "--target", "ci"]
        assert CliRunner().invoke(main, [*args, "--out", str(manifest)]).exit_code == 0
    report = Report()
    plan = (
        ArtifactReader(manifest.parent).manifest(report)
        if manifest.name == "manifest.json"
        else None
    )
    assert plan is not None and read_manifest(manifest, Report()) is not None
    entries = catalog(plan)
    assert [e.unique_id for e in entries] == sorted(e.unique_id for e in entries)
    assert {e.kind for e in entries} == {"model", "source"}
    assert all(e.file for e in entries)
