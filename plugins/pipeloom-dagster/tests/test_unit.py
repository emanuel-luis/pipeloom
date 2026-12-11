"""latest_attempt reads only rows of the current try."""

from __future__ import annotations

import json
from pathlib import Path

from pipeloom.artifacts.layout import RunPaths
from pipeloom_dagster.unit import latest_attempt


def test_a_retry_whose_child_wrote_nothing_does_not_report_the_previous_attempt(
    tmp_path: Path,
) -> None:
    paths = RunPaths(tmp_path, "r1")
    path = paths.attempt("u", 1)
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"attempt": 1}), encoding="utf-8")
    assert latest_attempt(tmp_path, "r1", "u") == {"attempt": 1}
    assert latest_attempt(tmp_path, "r1", "u", floor=paths.next_attempt("u")) is None
