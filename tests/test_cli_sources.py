"""pipeloom sources freshness (ADR-0057)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from click.testing import CliRunner

from pipeloom.cli import main
from tests.conftest import make_project

YML = """\
config_version: 1
name: shop
sources:
  raw:
    format: memory
    tables:
      t:
        table: raw_t
        freshness: {{column: ts, max_age: 3600}}
targets:
  dev:
    engine:
      kind: memory
      tables:
        main.raw_t:
          - ts: "{ts}"
    catalog:
      kind: memory
"""


def _invoke(root: Path, *extra: str) -> tuple[int, str]:
    res = CliRunner().invoke(
        main,
        ["sources", "freshness", "--project-dir", str(root), "--log-format", "json", *extra],
        env={"PIPELOOM_TARGET": ""},
    )
    return res.exit_code, res.stdout


def test_a_recent_source_is_fresh(tmp_path: Path) -> None:
    ts = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
    make_project(tmp_path, {"pipeloom.yml": YML.format(ts=ts)}, convert=False)
    code, out = _invoke(tmp_path)
    assert code == 0
    source, status, age, limit = out.strip().split("\t")
    assert (source, status, limit) == ("raw.t", "fresh", "3600") and float(age) > 0


def test_an_old_source_is_stale_and_json_output(tmp_path: Path) -> None:
    make_project(
        tmp_path, {"pipeloom.yml": YML.format(ts="2020-01-01T00:00:00+00:00")}, convert=False
    )
    code, out = _invoke(tmp_path, "--output", "json")
    assert code == 1
    [row] = json.loads(out)
    assert row["source"] == "raw.t" and row["status"] == "stale"
