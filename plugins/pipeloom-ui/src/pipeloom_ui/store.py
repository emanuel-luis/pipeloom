"""Reads a run folder tree (`<root>/runs/<run_id>/`) and returns JSON-ready data. Files only: nothing
here imports a project's models or a plugin."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Final

EVENT_PAGE: Final = 500
_RUN_ID: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
_RESERVED: Final = frozenset(
    {"con", "prn", "aux", "nul", *(f"com{i}" for i in range(10)), *(f"lpt{i}" for i in range(10))}
)


def valid_run_id(run_id: str) -> bool:
    """A conservative shape check: no separators, drive letters, UNC prefixes, reserved Windows
    device names (with or without an extension) or trailing dots."""
    if not _RUN_ID.fullmatch(run_id) or run_id.endswith(".") or ".." in run_id:
        return False
    return run_id.split(".", 1)[0].lower() not in _RESERVED


def _load(path: Path) -> dict[str, Any] | None:
    try:
        doc = json.loads(path.read_bytes().decode("utf-8"))
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) else None


class Store:
    def __init__(self, root: Path) -> None:
        self.root = root.resolve()

    def _run_dir(self, run_id: str) -> Path | None:
        """The run folder, or None. The id must be listed by the directory itself, so a
        case-insensitive file system cannot answer for a different spelling."""
        if not valid_run_id(run_id):
            return None
        runs = self.root / "runs"
        try:
            names = {p.name for p in runs.iterdir() if p.is_dir()}
        except OSError:
            return None
        if run_id not in names:
            return None
        found = (runs / run_id).resolve()
        return found if found.parent == runs.resolve() else None

    def runs(self) -> list[dict[str, Any]]:
        runs = self.root / "runs"
        out: list[dict[str, Any]] = []
        try:
            folders = sorted(p for p in runs.iterdir() if p.is_dir() and valid_run_id(p.name))
        except OSError:
            return out
        for folder in folders:
            results = _load(folder / "run_results.json")
            if results is None and not (folder / "manifest.json").is_file():
                continue
            run = (results or {}).get("run") or {}
            out.append(
                {
                    "run_id": folder.name,
                    "status": run.get("status", "running"),
                    "started_at": run.get("started_at"),
                    "ended_at": run.get("ended_at"),
                    "counts": run.get("counts") or {},
                }
            )
        out.sort(key=lambda r: (str(r["started_at"] or ""), r["run_id"]), reverse=True)
        return out

    def graph(self, run_id: str) -> dict[str, Any] | None:
        folder = self._run_dir(run_id)
        manifest = None if folder is None else _load(folder / "manifest.json")
        if folder is None or manifest is None:
            return None
        results = _load(folder / "run_results.json") or {}
        rows = {r.get("unique_id"): r for r in results.get("results") or [] if isinstance(r, dict)}
        parents: dict[str, list[str]] = manifest.get("parent_map") or {}
        children: dict[str, list[str]] = manifest.get("child_map") or {}
        nodes = []
        for uid, node in (manifest.get("nodes") or {}).items():
            row = rows.get(uid)
            nodes.append(
                {
                    "id": uid,
                    "name": node.get("name"),
                    "file": node.get("file"),
                    "line": node.get("line"),
                    "materialized": node.get("materialized"),
                    "status": row.get("status") if row else None,
                    "duration_ms": row.get("duration_ms") if row else None,
                    "parents": parents.get(uid, []),
                    "children": children.get(uid, []),
                    "result": row,
                }
            )
        return {"run": results.get("run"), "nodes": nodes}

    def events(self, run_id: str, offset: int = 0) -> dict[str, Any] | None:
        folder = self._run_dir(run_id)
        if folder is None:
            return None
        lines: list[str] = []
        for path in sorted((folder / "events").glob("*.jsonl")):
            try:
                lines.extend(path.read_text(encoding="utf-8").splitlines())
            except OSError:
                continue
        offset = max(offset, 0)
        page = lines[offset : offset + EVENT_PAGE]
        events: list[Any] = []
        for line in page:
            try:
                events.append(json.loads(line))
            except ValueError:
                events.append({"type": "unreadable", "raw": line[:200]})
        return {"events": events, "next": offset + len(page)}

    def diff(self, a: str, b: str) -> dict[str, Any] | None:
        """Nodes added, removed or changed between two manifests, with the checksum parts that
        moved (code, config, contract, tests, upstream)."""
        graphs = []
        for run_id in (a, b):
            folder = self._run_dir(run_id)
            manifest = None if folder is None else _load(folder / "manifest.json")
            if manifest is None:
                return None
            graphs.append(manifest.get("nodes") or {})
        old, new = graphs
        changed = {}
        for uid in sorted(old.keys() & new.keys()):
            was, now = old[uid].get("checksums") or {}, new[uid].get("checksums") or {}
            moved = sorted(k for k in was.keys() | now.keys() if was.get(k) != now.get(k))
            if moved:
                changed[uid] = moved
        return {
            "added": sorted(new.keys() - old.keys()),
            "removed": sorted(old.keys() - new.keys()),
            "changed": changed,
        }
