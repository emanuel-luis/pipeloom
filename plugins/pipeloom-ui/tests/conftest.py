from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from pathlib import Path

import pytest

from pipeloom_ui.server import UiServer
from pipeloom_ui.store import Store

RUN = "20261206T000000Z-abc123"
RUN2 = "20261207T000000Z-def456"


def _manifest(checksum: str) -> dict[str, object]:
    def node(name: str, parents: list[str]) -> dict[str, object]:
        return {
            "name": name,
            "file": f"models/{name}.py",
            "line": 3,
            "materialized": "table",
            "checksums": {"code": checksum if name == "b" else "x"},
            "inputs": parents,
        }

    return {
        "schema": "pipeloom.manifest/1",
        "nodes": {"model.p.a": node("a", []), "model.p.b": node("b", ["model.p.a"])},
        "parent_map": {"model.p.a": [], "model.p.b": ["model.p.a"]},
        "child_map": {"model.p.a": ["model.p.b"], "model.p.b": []},
    }


@pytest.fixture
def artifacts(tmp_path: Path) -> Path:
    for run_id, checksum in ((RUN, "1"), (RUN2, "2")):
        folder = tmp_path / "runs" / run_id
        (folder / "events").mkdir(parents=True)
        (folder / "manifest.json").write_text(json.dumps(_manifest(checksum)))
        rows = [
            {"unique_id": "model.p.a", "status": "succeeded", "duration_ms": 5},
            {
                "unique_id": "model.p.b",
                "status": "failed",
                "partition_keys": ["2026-12-01"],
                "watermark_before": "WM-BEFORE",
                "watermark_after": "WM-AFTER",
                "error": {"code": "PLX001", "message": "ERROR-TEXT"},
            },
        ]
        run = {
            "run_id": run_id,
            "status": "failed",
            "started_at": run_id[:8],
            "ended_at": None,
            "counts": {"succeeded": 1, "failed": 1},
        }
        (folder / "run_results.json").write_text(json.dumps({"run": run, "results": rows}))
        (folder / "events" / "inv1.jsonl").write_text(
            "\n".join(
                json.dumps({"type": f"e{i}", "seq": i, "data": {"v": "EVENT-DATA"}})
                for i in range(3)
            )
            + "\n"
        )
    return tmp_path


@pytest.fixture(scope="module")
def server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[UiServer]:
    root = tmp_path_factory.mktemp("ui")
    for run_id, checksum in ((RUN, "1"), (RUN2, "2")):
        folder = root / "runs" / run_id
        (folder / "events").mkdir(parents=True)
        (folder / "manifest.json").write_text(json.dumps(_manifest(checksum)))
        rows = [
            {"unique_id": "model.p.a", "status": "succeeded", "duration_ms": 5},
            {"unique_id": "model.p.b", "status": "failed", "partition_keys": ["2026-12-01"]},
        ]
        run = {"run_id": run_id, "status": "failed", "started_at": run_id[:8], "counts": {}}
        (folder / "run_results.json").write_text(json.dumps({"run": run, "results": rows}))
        (folder / "events" / "inv1.jsonl").write_text(
            "\n".join(json.dumps({"type": f"e{i}", "seq": i}) for i in range(3)) + "\n"
        )
    srv = UiServer(Store(root))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield srv
    srv.shutdown()
    srv.server_close()
