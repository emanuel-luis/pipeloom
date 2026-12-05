"""The completeness gate of interval models (ADR-0071).

An interval model reads upstream interval models. Before it runs a window, the gate asks whether
each upstream ledger covers that window. The answer is `(satisfied, unreachable, reason)`:
`unreachable` means the upstream can never fill the gap (the window starts before the upstream
`begin`), so waiting does not help; a plain gap is reachable, since the upstream may still run.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import NamedTuple

from pipeloom.config.partitions import Grain
from pipeloom.runtime import intervals
from pipeloom.runtime.intervals import Window


class Completeness(NamedTuple):
    satisfied: bool
    unreachable: bool
    reason: str | None
    """Why the gate is not satisfied; None when it is. Names the first upstream that falls short."""
    upstream: str | None = None
    """The model the reason is about."""
    through: datetime | None = None
    """When satisfied: the time the window's data is complete up to, which is what the unit
    records in its own ledger (the window end, or less for the current partial window)."""


@dataclass(frozen=True)
class Upstream:
    """An upstream interval model as the gate sees it."""

    name: str
    grain: Grain
    begin: datetime
    ledger: list[tuple[datetime, datetime]]


def _show(value: datetime) -> str:
    return intervals.to_utc(value).strftime("%Y-%m-%dT%H:%M:%SZ")


def completeness(window: Window, now: datetime, upstreams: Iterable[Upstream]) -> Completeness:
    """Whether every upstream has processed `window` (ADR-0071). A complete window needs the
    upstream ledger to cover all of it. The current, partial window needs the upstream to have
    recorded some of it, and counts as complete only up to the earliest end the upstreams
    recorded, so an upstream that ran an hour ago does not block a downstream that runs now.
    The first shortfall wins."""
    now = intervals.to_utc(now)
    partial = window.end > now
    through = min(window.end, now)
    for up in upstreams:
        first = intervals.truncate(up.begin, up.grain)
        if window.start < first:
            return Completeness(
                False,
                True,
                f"window {window.id} starts before upstream '{up.name}' begins "
                f"({_show(first)}), so it can never be complete",
                up.name,
            )
        end = next((e for s, e in up.ledger if s <= window.start < e), None)
        if end is None or (not partial and end < window.end):
            need = f"{_show(window.start)} to {_show(through)}"
            return Completeness(
                False, False, f"upstream '{up.name}' has not processed {need}", up.name
            )
        through = min(through, end)
    return Completeness(True, False, None, None, through)
