"""A rendered bundle against the direct deployment engine (ADR-0073).

The static test needs nothing. The CLI test runs `databricks bundle validate` with the direct
engine against a stand-in workspace on 127.0.0.1 that only answers the current-user call, so no
workspace, profile or token is involved. It is skipped when no `databricks` CLI is on the path;
the CI legs set PIPELOOM_TEST_DATABRICKS_CLI=1, which turns a missing CLI into a failure.
"""

from __future__ import annotations

import http.server
import json
import os
import re
import shutil
import subprocess
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import CliRunner

from pipeloom_databricks.cli import databricks

Sim = Any
INTERVAL = """sources:
  - {name: raw, format: parquet, location: raw_in}
models:
  - {name: a, sql: select 1 as x}
  - name: w
    materialized: incremental
    sql: select * from raw
    inputs: {raw: {source: raw}}
    incremental: {input: raw, interval: {event_time: x, grain: day, begin: '2026-01-01'}}
"""
SUBSTITUTION = re.compile(r"\$\{[^}]*\}")


def write_bundle(s: Sim, root: Path, host: str) -> dict[str, Any]:
    """The sim project's bundle in `root`; the parsed job."""
    (root / "databricks.yml").write_text(
        "bundle: {name: sim}\ninclude: [resources/*.job.yml]\n"
        f"targets:\n  prod:\n    workspace: {{host: '{host}', root_path: /Workspace/Users/ci@example.com/sim}}\n",
        encoding="utf-8",
    )
    argv = [
        "bundle",
        "--project-dir",
        str(s.root),
        "--target",
        "prod",
        "--pipeline",
        "main",
        "--out",
        str(root / "resources"),
    ]
    done = CliRunner().invoke(databricks, argv)
    assert done.exit_code == 0, done.stderr
    doc = yaml.safe_load((root / "resources" / "pipeloom_sim_main_prod.job.yml").read_text("utf-8"))
    job: dict[str, Any] = doc["resources"]["jobs"]["pipeloom_sim_main_prod"]
    return job


def test_the_job_yaml_resolves_inside_the_bundle_for_the_direct_engine(
    sim: Callable[..., Sim], tmp_path: Path
) -> None:
    """The direct engine resolves a reference to the local config or to the remote state, so a
    job may name no other resource, and every key it uses must exist in the job."""
    job = write_bundle(sim(models=INTERVAL, engine="polars"), tmp_path, "https://example.invalid")
    text = json.dumps(job)
    allowed = ("${workspace.file_path}", "{{job.", "{{task.")
    assert all(m.startswith(allowed) for m in SUBSTITUTION.findall(text) if m.startswith("${"))
    assert not [m for m in SUBSTITUTION.findall(text) if m.startswith("${resources")]
    tasks = {t["task_key"]: t for t in job["tasks"]}
    assert len(tasks) == len(job["tasks"])
    envs = {e["environment_key"] for e in job.get("environments", ())}
    for t in tasks.values():
        assert {d["task_key"] for d in t.get("depends_on", ())} <= set(tasks)
        assert t.get("environment_key") in envs | {None}
    assert [p["name"] for p in job["parameters"]][-2:] == ["window_start", "window_end"]


class Workspace(http.server.BaseHTTPRequestHandler):
    """Answers the calls that `bundle validate` makes: the current user, a folder, and POSTs."""

    def do_GET(self) -> None:
        if self.path.startswith("/api/2.0/preview/scim/v2/Me"):
            doc: dict[str, Any] = {"userName": "ci@example.com", "id": "1"}
        elif self.path.startswith("/api/2.0/workspace/get-status"):
            doc = {"object_type": "DIRECTORY", "object_id": 1, "path": "/"}
        else:
            doc = {}
        body = json.dumps(doc).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:  # validate also asks to create the root folder
        body = b"{}"
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def workspace() -> Iterator[str]:
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Workspace)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def test_bundle_validate_passes_on_the_direct_engine(
    sim: Callable[..., Sim], tmp_path: Path, workspace: str
) -> None:
    exe = shutil.which("databricks")
    if exe is None:
        if os.environ.get("PIPELOOM_TEST_DATABRICKS_CLI"):
            pytest.fail("PIPELOOM_TEST_DATABRICKS_CLI is set and there is no databricks CLI")
        pytest.skip("no databricks CLI on the path")
    write_bundle(sim(models=INTERVAL, engine="polars"), tmp_path, workspace)
    env = {
        **{k: v for k, v in os.environ.items() if not k.startswith("DATABRICKS_")},
        "DATABRICKS_TOKEN": "stand-in",
        "DATABRICKS_CONFIG_FILE": str(tmp_path / "no-profiles"),
        "DATABRICKS_BUNDLE_ENGINE": "direct",
    }
    done = subprocess.run(
        [exe, "bundle", "validate", "--target", "prod", "--output", "json"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    assert "unknown field" not in done.stderr.lower(), done.stderr
    job = json.loads(done.stdout)["resources"]["jobs"]["pipeloom_sim_main_prod"]
    assert [p["name"] for p in job["parameters"]][-2:] == ["window_start", "window_end"]
