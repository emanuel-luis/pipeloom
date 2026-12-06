"""Reads a run folder tree (`<root>/runs/<run_id>/`) and returns JSON-ready data. Files only: nothing
here imports a project's models or a plugin."""

from __future__ import annotations

import base64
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


def _cursor(raw: str | None) -> dict[str, int]:
    """Decode the opaque events cursor (file name to lines already sent); junk means start over."""
    try:
        doc = json.loads(base64.urlsafe_b64decode(raw or "e30="))
    except ValueError:
        return {}
    if not isinstance(doc, dict):
        return {}
    return {k: v for k, v in doc.items() if isinstance(k, str) and isinstance(v, int) and v > 0}


def _load(path: Path) -> dict[str, Any] | None:
    try:
        doc = json.loads(path.read_bytes().decode("utf-8"))
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) else None


def _redact_row(row: dict[str, Any]) -> dict[str, Any]:
    """Drop watermark values and error text; keep the error code."""
    out = {**row, "watermark_before": None, "watermark_after": None}
    error = row.get("error")
    if isinstance(error, dict):
        out["error"] = {"code": error.get("code")}
    return out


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

    def graph(self, run_id: str, values: bool = True) -> dict[str, Any] | None:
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
                    "result": row if values or row is None else _redact_row(row),
                }
            )
        return {"run": results.get("run"), "nodes": nodes}

    def events(
        self, run_id: str, cursor: str | None = None, values: bool = True
    ) -> dict[str, Any] | None:
        """New events since CURSOR, ordered by (ts, seq). Every invocation writes its own
        <invocation_id>.jsonl, so the cursor keeps one line count per file and `next` is the
        updated cursor. A last line without a newline is still being written and waits."""
        folder = self._run_dir(run_id)
        if folder is None:
            return None
        seen = _cursor(cursor)
        found: list[tuple[str, int, str, dict[str, Any]]] = []
        for path in sorted((folder / "events").glob("*.jsonl")):
            try:
                text = path.read_bytes().decode("utf-8", errors="replace")
            except OSError:
                continue
            lines = text.split("\n")[:-1]  # the last piece has no newline yet
            ts, seq = "", 0
            for line in lines[seen.get(path.name, 0) :]:
                try:
                    event = json.loads(line)
                except ValueError:
                    event = None
                if isinstance(event, dict):
                    ts, seq = str(event.get("ts") or ""), int(event.get("seq") or 0)
                else:  # an unreadable line sorts with its predecessor so the file keeps its order
                    event = {"type": "unreadable", "raw": line[:200]}
                found.append((ts, seq, path.name, event))
        found.sort(key=lambda f: f[:3])
        page = found[:EVENT_PAGE]
        for _, _, name, _ in page:
            seen[name] = seen.get(name, 0) + 1
        events = [e if values else {**e, "data": {}} for *_, e in page]
        token = base64.urlsafe_b64encode(json.dumps(seen).encode()).decode()
        return {"events": events, "next": token}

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
