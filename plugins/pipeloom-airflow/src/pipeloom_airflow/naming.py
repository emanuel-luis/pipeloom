"""Ids: the pipeloom run id and Airflow task ids. Asset URIs come from `pipeloom.plan.identity`.
Pure and deterministic."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Collection, Sequence
from typing import Final

from pipeloom.plan.identity import URI_PLACEHOLDERS

TASK_ID_MAX: Final = 200
FINALIZE_ID: Final = "pipeloom_finalize"
LAUNCH_ID: Final = "pipeloom_launch"
PRODUCER_ID: Final = "pipeloom_run"
_UNSAFE = re.compile(r"[^A-Za-z0-9_.-]")


def _hash8(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:8]


def airflow_run_id(dag_id: str, run_id: str, group_id: str | None = None) -> str:
    """`af-` and 16 hex of sha256 over the parts, NUL separated so no two inputs concatenate
    alike. The group id keeps two task groups of one DAG run apart."""
    parts = [dag_id, run_id] if group_id is None else [dag_id, run_id, group_id]
    return "af-" + hashlib.sha256("\0".join(parts).encode("utf-8")).hexdigest()[:16]


def task_id(raw: str, *, reserved: Collection[str]) -> str:
    """Raw name -> Airflow task id, from the name alone (ADR-0072). Unsafe characters become `_`;
    an id that had any, one above 200 characters, or one equal to a reserved id ends in `_` and 8
    hex of the sha256 of the raw name. Two units never share an id, and selecting more or fewer
    units never renames one, so a clear or a history survives a change of `select`."""
    safe = _UNSAFE.sub("_", raw)
    if safe != raw or len(safe) > TASK_ID_MAX or safe in reserved:
        safe = f"{safe[: TASK_ID_MAX - 9]}_{_hash8(raw)}"
    return safe


def task_ids(raw: Sequence[str], *, reserved: Collection[str]) -> dict[str, str]:
    """Raw name -> Airflow task id, see `task_id`."""
    return {r: task_id(r, reserved=reserved) for r in dict.fromkeys(raw)}


PLACEHOLDERS: Final = URI_PLACEHOLDERS
