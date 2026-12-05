"""`run_results.json` (`pipeloom.run_results/1`): the outcome of one run, one row per model."""

from __future__ import annotations

import hashlib
import json
import subprocess
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Literal

RESULTS_SCHEMA: Final = "pipeloom.run_results/1"

RunStatusName = Literal["succeeded", "failed", "cancelled"]

_FAILING_SKIPS: Final = ("upstream_failed", "fail_fast")

# Every row has every key. Fields 0.2 does not fill stay null or empty.
ROW_DEFAULTS: Final[Mapping[str, Any]] = {
    "unique_id": None,
    "unit_id": None,
    "ephemeral_inlined": [],
    "materialization": None,
    "strategy": None,
    "relation_name": None,
    "status": None,
    "attempt": None,
    "retries_used": 0,
    "started_at": None,
    "ended_at": None,
    "duration_ms": None,
    "queue_wait_ms": None,
    "rows_read": {},
    "rows_written": None,
    "rows_inserted": None,
    "rows_updated": None,
    "rows_deleted": None,
    "rows_dropped": None,
    "rows_quarantined": None,
    "bytes_read": None,
    "bytes_written": None,
    "target_version": None,
    "full_refresh": False,
    "is_incremental": False,
    "watermark_before": None,
    "watermark_after": None,
    "schema_hash": None,
    "schema_changes": [],
    "expectations": [],
    "warnings": [],
    "error": None,
    "engine": None,
    "engine_version": None,
    "executor": None,
    "idempotency_token": None,
    "skip_reason": None,
    "orchestrator_ids": {},
}


ROW_OPTIONAL: Final = (
    "intervals",
    "partition_keys",
    "held_back",
    "outcome",
    "failed_upstream",
    "rows_null_cursor",
)
"""Row fields added after 1.0 that only some rows carry (absent, not null, elsewhere)."""

MAX_LISTED: Final = 20
"""Names a message lists before it counts the rest (ADR-0056)."""


def listed(names: Sequence[str], limit: int = MAX_LISTED) -> str:
    """`a, b, c`, or the first `limit` names and `and N more`."""
    shown = ", ".join(names[:limit])
    rest = len(names) - limit
    return f"{shown} and {rest} more" if rest > 0 else shown


def failure_cause(unit_id: str, row: Mapping[str, Any]) -> str | None:
    """What the descendants of a failed unit name in `failed_upstream` (ADR-0056):
    `<unit_id>.<data_test>` when a blocking data test failed (PLQ303), else the unit id.
    None when only non-blocking data tests failed: the descendants still run."""
    error = row.get("error") or {}
    if error.get("code") != "PLQ303":
        return unit_id
    failed = [
        e
        for e in row.get("expectations", ())
        if e.get("scope") == "table" and e.get("action") == "fail" and e.get("failed")
    ]
    blocking = [e["name"] for e in failed if e.get("blocking", True)]
    if blocking:
        return f"{unit_id}.{blocking[0]}"
    return None if failed else unit_id


def result_row(**fields: Any) -> dict[str, Any]:
    """A results row: the defaults, then `fields`. An unknown field is a bug."""
    unknown = fields.keys() - ROW_DEFAULTS.keys()
    if unknown:
        raise KeyError(f"unknown run_results field(s): {sorted(unknown)}")
    row = {k: (v.copy() if isinstance(v, list | dict) else v) for k, v in ROW_DEFAULTS.items()}
    row.update(fields)
    return row


def schema_hash(columns: Iterable[tuple[str, str, bool]]) -> str:
    """sha256 of the canonical schema, given as (name, dtype, nullable) in column order."""
    doc = [{"name": n, "dtype": d, "nullable": nl} for n, d, nl in columns]
    text = json.dumps(doc, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def git_sha(cwd: Path, timeout: float = 2.0) -> str | None:
    """HEAD of the repository around `cwd`, or None when git is missing, slow or not a repo."""
    try:
        done = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    out = done.stdout.strip()
    return out if done.returncode == 0 and len(out) >= 7 else None


def status_of(rows: Sequence[Mapping[str, Any]], *, failure_first: bool = False) -> RunStatusName:
    """A skipped unit fails the run only for `upstream_failed` or `fail_fast` (or no reason);
    every other reason (`not_run`, the reserved ones of ADR-0056, an orchestrator's own, a reason
    added later) counts for nothing. A run that was stopped is
    cancelled even when a unit failed; `failure_first` (`pipeloom finalize`) lets a failure
    win instead."""
    statuses = {
        r["status"]
        for r in rows
        if r["status"] != "skipped" or r["skip_reason"] in (None, *_FAILING_SKIPS)
    }
    failed = bool(statuses & {"failed", "skipped", "timed_out"})
    if failure_first and failed:
        return "failed"
    if "cancelled" in statuses:
        return "cancelled"
    return "failed" if failed else "succeeded"


def exit_code_of(status: RunStatusName) -> int:
    return {"succeeded": 0, "failed": 1, "cancelled": 130}[status]


def counts_of(rows: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    out = {"total": len(rows)}
    for state in ("succeeded", "failed", "skipped", "cancelled", "timed_out"):
        out[state] = sum(1 for r in rows if r["status"] == state)
    return out


def totals_of(rows: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    done = [r for r in rows if r["status"] == "succeeded"]
    return {
        "rows_written": sum(r["rows_written"] or 0 for r in done),
        "bytes_written": sum(r["bytes_written"] or 0 for r in done),
    }


@dataclass(frozen=True)
class RunHeader:
    """What the invocation knows; the rows come from the unit attempts."""

    run_id: str
    invocation_id: str
    invocation_ids: Sequence[str]
    """Every invocation that worked on the run, oldest first."""
    project: str
    target: str
    plan_hash: str
    pipeloom_version: str
    plugins: Mapping[str, Any]
    args: Mapping[str, Any]
    selector: Mapping[str, Any]
    full_refresh: bool
    generated_at: str
    started_at: str
    ended_at: str
    duration_ms: int
    identity: Mapping[str, Any]
    python_version: str
    git_sha: str | None
    parent_run_id: str | None = None
    """The run this one retries."""


def build_run_results(
    header: RunHeader,
    rows: Sequence[dict[str, Any]],
    warnings: Sequence[str] = (),
    intermediate_ttl: float | None = None,
    *,
    failure_first: bool = False,
) -> dict[str, Any]:
    ordered = sorted(rows, key=lambda r: str(r["unit_id"]))
    status = status_of(ordered, failure_first=failure_first)
    h = header
    return {
        "schema": RESULTS_SCHEMA,
        "metadata": {
            "pipeloom_version": h.pipeloom_version,
            "generated_at": h.generated_at,
            "invocation_id": h.invocation_id,
            "plugins": dict(h.plugins),
        },
        "args": dict(h.args),
        "run": {
            "run_id": h.run_id,
            "parent_run_id": h.parent_run_id,
            "invocation_ids": list(h.invocation_ids),
            "project": h.project,
            "target": h.target,
            "plan_hash": h.plan_hash,
            "selector": dict(h.selector),
            "full_refresh": h.full_refresh,
            "status": status,
            "started_at": h.started_at,
            "ended_at": h.ended_at,
            "duration_ms": h.duration_ms,
            "counts": counts_of(ordered),
            "totals": totals_of(ordered),
            "identity": dict(h.identity),
            "pipeloom_version": h.pipeloom_version,
            "plugins": dict(h.plugins),
            "python_version": h.python_version,
            "git_sha": h.git_sha,
            "exit_code": exit_code_of(status),
            "intermediate_ttl": intermediate_ttl,
            "warnings": list(warnings),
        },
        "results": ordered,
    }
