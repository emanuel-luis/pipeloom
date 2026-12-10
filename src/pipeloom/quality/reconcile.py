"""The `reconcile` data test: compare per-group aggregates of two relations (ADR-0057)."""

from __future__ import annotations

import math
from collections.abc import Hashable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

Groups = Mapping[Hashable, float | None]
"""Aggregate per group key, as an engine returns it."""


@dataclass(frozen=True)
class ReconcileResult:
    missing_in_parent: int
    """Groups the model has and the parent lacks."""
    missing_in_model: int
    """Groups the parent has and the model lacks."""
    drifted: int
    """Groups on both sides whose values differ by more than the tolerance."""

    @property
    def failed(self) -> int:
        return self.missing_in_parent + self.missing_in_model + self.drifted

    def message(self) -> str:
        return (
            f"{self.missing_in_parent} group(s) missing from the parent, "
            f"{self.missing_in_model} missing from the model, {self.drifted} drifted"
        )


def _same(mine: float | None, theirs: float | None, abs_tol: float, rel_tol: float) -> bool:
    if mine is None or theirs is None:
        return mine is None and theirs is None
    if math.isnan(mine) or math.isnan(theirs):
        return math.isnan(mine) and math.isnan(theirs)
    gap = abs(mine - theirs)
    return gap <= abs_tol or gap <= rel_tol * abs(theirs)


def compare(
    model: Groups, parent: Groups, *, abs_tol: float = 0.0, rel_tol: float = 0.0
) -> ReconcileResult:
    """A group matches when the gap is at most `abs_tol`, or at most `rel_tol` times the parent's
    absolute value."""
    drifted = sum(
        1 for k, v in model.items() if k in parent and not _same(v, parent[k], abs_tol, rel_tol)
    )
    return ReconcileResult(
        sum(1 for k in model if k not in parent),
        sum(1 for k in parent if k not in model),
        drifted,
    )


def groups_from_rows(rows: Sequence[tuple[Any, ...]]) -> dict[Hashable, float | None]:
    """Rows of (key part, ..., value) as a group mapping."""
    return {tuple(r[:-1]): None if r[-1] is None else float(r[-1]) for r in rows}
