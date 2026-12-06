"""The `pipeloom openlineage export` command."""

from __future__ import annotations

import json
from pathlib import Path

from click.testing import CliRunner
from tests.runtime.test_runner import shop

from pipeloom.cli import main


def invoke(*args: str) -> tuple[int, str]:
    result = CliRunner().invoke(main, list(args), env={"PIPELOOM_USER": "tester"})
    return result.exit_code, result.stdout


def test_export_replays_a_finished_run(tmp_path: Path) -> None:
    root = shop(tmp_path)
    common = ["--project-dir", str(root), "--target", "ci"]
    assert invoke("run", "--run-id", "r1", *common)[0] == 0
    code, out = invoke("openlineage", "export", "--run", "r1", *common)
    assert code == 0
    events = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
    assert events[0]["job"]["name"] == "shop" and events[0]["eventType"] == "START"
    assert events[-1]["eventType"] == "COMPLETE"
    assert {e["job"]["namespace"] for e in events} == {"pipeloom.ci"}

    file = tmp_path / "ol.jsonl"
    flags = ["--namespace", "ns", "--dataset-namespace", "wh", "--output", str(file)]
    assert invoke("openlineage", "export", "--run", "r1", *flags, *common)[0] == 0
    written = [json.loads(line) for line in file.read_text(encoding="utf-8").splitlines()]
    assert len(written) == len(events) and {e["job"]["namespace"] for e in written} == {"ns"}


def test_export_defaults_to_the_configured_sink_namespaces(tmp_path: Path) -> None:
    root = shop(tmp_path)
    common = ["--project-dir", str(root), "--target", "ci"]
    assert invoke("run", "--run-id", "r1", *common)[0] == 0
    with (root / "pipeloom.yml").open("a", encoding="utf-8") as f:
        f.write("events:\n  sinks:\n    - kind: openlineage\n      namespace: cfg\n")
        f.write("      dataset_namespace: cfg-ds\n")
    code, out = invoke("openlineage", "export", "--run", "r1", *common)
    assert code == 0
    events = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
    assert {e["job"]["namespace"] for e in events} == {"cfg"}
    outputs = [d for e in events for d in e.get("outputs", [])]
    assert outputs and {d["namespace"] for d in outputs} == {"cfg-ds"}
    code, out = invoke("openlineage", "export", "--run", "r1", "--namespace", "x", *common)
    assert {json.loads(x)["job"]["namespace"] for x in out.splitlines() if x.startswith("{")} == {
        "x"
    }


def test_export_of_an_unknown_run_exits_1(tmp_path: Path) -> None:
    root = shop(tmp_path)
    code, _ = invoke(
        "openlineage", "export", "--run", "nope", "--project-dir", str(root), "--target", "ci"
    )
    assert code == 1
