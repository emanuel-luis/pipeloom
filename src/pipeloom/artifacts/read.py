"""The read layer (ADR-0075): one place that reads run artifacts for people and agents.

It covers the manifest, run_results, events by byte offset, the finished runs under an
artifacts root and a catalog of the models and sources of a plan. Docs, the CLI and later the
MCP server and the UI read through it. It never writes, never opens a state store and never
imports user code.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Final, Literal

from pipeloom.artifacts.layout import RunPaths
from pipeloom.artifacts.results import RESULTS_SCHEMA
from pipeloom.diagnostics import Report
from pipeloom.plan.manifest import read_manifest
from pipeloom.plan.model import Plan

_SEGMENT: Final = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9._-]*")
"""A run id or an invocation id: one path segment, never a separator or a leading dot."""


class ReadError(Exception):
    """An artifact is missing, unreadable or of the wrong kind. The message names the file."""


@dataclass(frozen=True)
class RunSummary:
    run_id: str
    project: str
    target: str
    plan_hash: str
    status: str
    started_at: datetime
    ended_at: datetime | None
    parent_run_id: str | None
    invocation_ids: tuple[str, ...]
    counts: Mapping[str, int]


@dataclass(frozen=True)
class RunDocument:
    summary: RunSummary
    rows: tuple[dict[str, Any], ...]
    """The `results` rows of run_results.json."""


@dataclass(frozen=True)
class EventPage:
    events: tuple[dict[str, Any], ...]
    next_offset: int
    """Byte offset to pass back for the following page; a partial last line is not consumed."""


@dataclass(frozen=True)
class CatalogEntry:
    unique_id: str
    kind: Literal["model", "source"]
    name: str
    file: str
    line: int | None
    materialized: str | None
    """The model's materialization; None for a source."""
    relation_name: str | None
    tags: tuple[str, ...]


def read_results(path: Path, project: str | None = None) -> dict[str, Any]:
    """The run_results document at `path`. With `project`, it must belong to that project."""
    try:
        doc = json.loads(path.read_bytes().decode("utf-8"))
    except (OSError, ValueError):
        doc = None
    if not isinstance(doc, dict) or doc.get("schema") != RESULTS_SCHEMA:
        raise ReadError(f"{path.as_posix()} is not a {RESULTS_SCHEMA} document")
    run = doc.get("run")
    if (
        not isinstance(run, dict)
        or not isinstance(doc.get("results"), list)
        or (project is not None and run.get("project") != project)
    ):
        raise ReadError(
            f"{path.as_posix()} does not belong to project '{project}' or has no run"
            if project is not None
            else f"{path.as_posix()} has no run"
        )
    return doc


_HEAD_BYTES: Final = 64 * 1024
_RUN_KEY: Final = '\n  "run": '


def read_run_header(path: Path) -> dict[str, Any] | None:
    """The `run` object of a run_results.json, or None when the file is missing or foreign.

    The writer puts `run` before the result rows, so the first 64 KiB hold it and a run of many
    units is not parsed to read its status. Any other layout is parsed whole.
    """
    try:
        with path.open("rb") as fh:
            head = fh.read(_HEAD_BYTES).decode("utf-8", errors="replace")
    except OSError:
        return None
    if head.startswith(f'{{\n  "schema": "{RESULTS_SCHEMA}"'):
        start = head.find(_RUN_KEY)
        if start >= 0:
            try:
                run, _ = json.JSONDecoder().raw_decode(head, start + len(_RUN_KEY))
            except ValueError:
                run = None
            if isinstance(run, dict):
                return run
    try:
        doc = json.loads(path.read_bytes().decode("utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(doc, dict) or doc.get("schema") != RESULTS_SCHEMA:
        return None
    run = doc.get("run")
    return run if isinstance(run, dict) else None


def _summary(run: Mapping[str, Any]) -> RunSummary:
    ended = run["ended_at"]
    return RunSummary(
        run_id=run["run_id"],
        project=run["project"],
        target=run["target"],
        plan_hash=run["plan_hash"],
        status=run["status"],
        started_at=datetime.fromisoformat(run["started_at"]),
        ended_at=None if ended is None else datetime.fromisoformat(ended),
        parent_run_id=run.get("parent_run_id"),
        invocation_ids=tuple(run.get("invocation_ids") or ()),
        counts=dict(run["counts"]),
    )


def catalog(plan: Plan) -> tuple[CatalogEntry, ...]:
    """Every model and source of the plan, sorted by unique id."""
    entries = [
        CatalogEntry(
            n.unique_id,
            "model",
            n.name,
            n.file,
            n.line,
            n.materialized,
            None if n.relation is None else n.relation.relation_name,
            n.tags,
        )
        for n in plan.nodes.values()
    ] + [
        CatalogEntry(s.unique_id, "source", s.name, s.file, None, None, None, s.tags)
        for s in plan.sources.values()
    ]
    return tuple(sorted(entries, key=lambda e: e.unique_id))


class ArtifactReader:
    """Reads the files under one artifacts root (`<project>/target` by default)."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def _paths(self, run_id: str) -> RunPaths:
        if not _SEGMENT.fullmatch(run_id):
            raise ReadError(f"'{run_id}' is not a run id")
        return RunPaths(self.root, run_id)

    def manifest(self, report: Report, run_id: str | None = None) -> Plan | None:
        """The plan of a run, or of the root copy when `run_id` is None. None after PLX107."""
        path = self.root / "manifest.json" if run_id is None else self._paths(run_id).manifest
        return read_manifest(path, report)

    def results(self, run_id: str | None = None, project: str | None = None) -> dict[str, Any]:
        """run_results.json of a run, or the root copy when `run_id` is None."""
        path = self.root / "run_results.json" if run_id is None else self._paths(run_id).run_results
        return read_results(path, project)

    def runs(self, project: str, target: str) -> dict[str, RunDocument]:
        """The finished runs of a project and target, by run id. Folders without a readable
        run_results.json (running, crashed) are skipped."""
        out: dict[str, RunDocument] = {}
        for path in sorted((self.root / "runs").glob("*/run_results.json")):
            try:
                doc = json.loads(path.read_bytes().decode("utf-8"))
                if doc.get("schema") != RESULTS_SCHEMA:
                    continue
                summary = _summary(doc["run"])
                rows = tuple(doc["results"])
            except (OSError, ValueError, KeyError, TypeError, AttributeError):
                continue
            if summary.project == project and summary.target == target:
                out[summary.run_id] = RunDocument(summary, rows)
        return out

    def summaries(self, project: str, target: str) -> dict[str, RunSummary]:
        """Like `runs`, without the result rows: only the head of each file is read."""
        out: dict[str, RunSummary] = {}
        for path in sorted((self.root / "runs").glob("*/run_results.json")):
            run = read_run_header(path)
            if run is None:
                continue
            try:
                summary = _summary(run)
            except (KeyError, TypeError, ValueError):
                continue
            if summary.project == project and summary.target == target:
                out[summary.run_id] = summary
        return out

    def document(self, run_id: str) -> RunDocument | None:
        """One finished run with its rows; None when it is missing, unreadable or foreign."""
        try:
            path = self._paths(run_id).run_results
            doc = read_results(path)
            summary = _summary(doc["run"])
            rows = tuple(doc["results"])
        except (ReadError, KeyError, TypeError, ValueError):
            return None
        return RunDocument(summary, rows) if summary.run_id == run_id else None

    def invocations(self, run_id: str) -> tuple[str, ...]:
        """The invocation ids that have an event file in the run folder, sorted."""
        folder = self._paths(run_id).run_dir / "events"
        if not folder.is_dir():
            return ()
        return tuple(sorted(p.stem for p in folder.glob("*.jsonl")))

    def events(
        self, run_id: str, invocation_id: str, offset: int = 0, limit: int | None = None
    ) -> EventPage:
        """Events of one invocation from byte `offset`, at most `limit`. A last line without
        its newline is still being written and is left for the next call."""
        if not _SEGMENT.fullmatch(invocation_id):
            raise ReadError(f"'{invocation_id}' is not an invocation id")
        if offset < 0:
            raise ReadError("offset must not be negative")
        path = self._paths(run_id).events(invocation_id)
        try:
            with path.open("rb") as fh:
                fh.seek(offset)
                events: list[dict[str, Any]] = []
                consumed = 0
                for line in fh:  # stops at the limit: the rest of a long file is never read
                    if not line.endswith(b"\n") or (limit is not None and len(events) >= limit):
                        break
                    consumed += len(line)
                    try:
                        event = json.loads(line.decode("utf-8"))
                    except ValueError as exc:
                        raise ReadError(f"{path.as_posix()} has a line that is not JSON") from exc
                    if isinstance(event, dict):
                        events.append(event)
        except OSError as exc:
            raise ReadError(f"{path.as_posix()} cannot be read: {exc}") from exc
        return EventPage(tuple(events), offset + consumed)
