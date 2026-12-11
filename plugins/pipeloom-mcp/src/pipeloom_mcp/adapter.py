"""Every read the server makes, in one place (ADR-0062).

The server reads files under one artifacts root and the diagnostic catalog. It imports no user code,
opens no engine or catalog, runs no SQL and writes nothing. When the read layer in
`pipeloom.artifacts` lands, only this module changes.
"""

from __future__ import annotations

import json
import re
from collections import deque
from pathlib import Path
from typing import Any

from pipeloom.artifacts.layout import RunPaths
from pipeloom.artifacts.plan_diff import diff_plans, document
from pipeloom.artifacts.read import read_run_header
from pipeloom.diagnostics import Report, suggest
from pipeloom.diagnostics.codes import CATALOG, docs_url
from pipeloom.plan.manifest import read_manifest
from pipeloom.plan.model import Plan

_RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")


class ReadError(Exception):
    """A request the artifacts cannot answer. The message is safe to show the client."""


class Artifacts:
    def __init__(self, root: Path) -> None:
        self.root = root

    def _paths(self, run_id: str) -> RunPaths:
        # A run id becomes a folder name, so it may not carry a separator or "..".
        if not _RUN_ID.fullmatch(run_id) or ".." in run_id:
            raise ReadError("invalid run id")
        return RunPaths(self.root, run_id)

    def _results(self, run_id: str) -> dict[str, Any]:
        path = self._paths(run_id).run_results
        try:
            doc = json.loads(path.read_bytes().decode("utf-8"))
        except (OSError, ValueError) as exc:
            raise ReadError(f"run {run_id} has no readable run_results.json") from exc
        if not isinstance(doc, dict) or not isinstance(doc.get("run"), dict):
            raise ReadError(f"run {run_id} has no readable run_results.json")
        return doc

    def run_ids(self) -> list[str]:
        folder = self.root / "runs"
        if not folder.is_dir():
            return []
        return sorted(p.name for p in folder.iterdir() if p.is_dir() and _RUN_ID.fullmatch(p.name))

    def runs(self, limit: int) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for run_id in self.run_ids():
            try:
                run = read_run_header(self._paths(run_id).run_results)
            except ReadError:
                continue
            if run is None:
                continue  # still running or crashed: no results yet
            keys = ("run_id", "project", "target", "status", "started_at", "ended_at", "counts")
            out.append({key: run.get(key) for key in keys})
        out.sort(key=lambda r: str(r["started_at"]), reverse=True)
        return out[: max(1, min(limit, 200))]

    def _latest(self) -> str:
        for run in self.runs(1):
            return str(run["run_id"])
        raise ReadError("no finished runs under the artifacts root")

    def _plan(self, run_id: str | None) -> tuple[str, Plan]:
        rid = run_id or self._latest()
        plan = read_manifest(self._paths(rid).manifest, Report())
        if plan is None:
            raise ReadError(f"run {rid} has no usable manifest")
        return rid, plan

    def models(self, run_id: str | None) -> dict[str, Any]:
        rid, plan = self._plan(run_id)
        rows = [
            {
                "unique_id": n.unique_id,
                "name": n.name,
                "materialized": n.materialized,
                "tags": list(n.tags),
                "file": n.file,
            }
            for n in sorted(plan.nodes.values(), key=lambda n: n.unique_id)
        ]
        return {"run_id": rid, "models": rows}

    def node(self, unique_id: str, run_id: str | None) -> dict[str, Any]:
        rid, plan = self._plan(run_id)
        node = plan.nodes.get(unique_id)
        if node is None:
            raise ReadError(f"no model {unique_id} in run {rid}")
        rows = self._results(rid).get("results") or []
        results = [r for r in rows if isinstance(r, dict) and r.get("unit_id") in node.unit_ids]
        return {"run_id": rid, "node": node.model_dump(mode="json"), "results": results}

    def lineage(
        self, unique_id: str, direction: str, depth: int, run_id: str | None
    ) -> dict[str, Any]:
        if direction not in ("up", "down"):
            raise ReadError("direction must be 'up' or 'down'")
        rid, plan = self._plan(run_id)
        if unique_id not in plan.nodes and unique_id not in plan.sources:
            raise ReadError(f"no model or source {unique_id} in run {rid}")
        edges = plan.parent_map if direction == "up" else plan.child_map
        limit = max(1, min(depth, 50))
        seen: dict[str, int] = {}
        queue = deque([(unique_id, 0)])
        while queue:
            uid, d = queue.popleft()
            if d >= limit:
                continue
            for nxt in edges.get(uid, ()):
                if nxt not in seen:
                    seen[nxt] = d + 1
                    queue.append((nxt, d + 1))
        found = [{"unique_id": u, "distance": d} for u, d in sorted(seen.items())]
        return {"run_id": rid, "start": unique_id, "direction": direction, "found": found}

    def plan_diff(self, base_run_id: str, run_id: str | None) -> dict[str, Any]:
        _, ref = self._plan(base_run_id)
        rid, cur = self._plan(run_id)
        changes = diff_plans(ref, cur, None, Report())
        return {"base_run_id": base_run_id, "run_id": rid, **document(cur, changes, "none")}


def explain_code(code: str) -> dict[str, Any]:
    key = code.strip().upper()
    entry = CATALOG.get(key)
    if entry is None:
        hint = suggest(key, CATALOG)
        raise ReadError(f"unknown code; {hint}" if hint else "unknown code")
    return {
        "code": entry.code,
        "title": entry.title,
        "layer": entry.layer.value,
        "severity": entry.severity.value,
        "since": entry.since,
        "retired": entry.retired,
        "explanation": entry.explanation,
        "docs": docs_url(entry.code),
    }
