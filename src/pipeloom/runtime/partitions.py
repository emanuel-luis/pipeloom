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
    """Whether every upstream has processed `window` up to `now` (a partial window needs only
    the time that has passed, as the ledger records it). The first shortfall wins."""
    now = intervals.to_utc(now)
    need = (window.start, min(window.end, now))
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
        if not any(s <= need[0] and need[1] <= e for s, e in up.ledger):
            return Completeness(
                False,
                False,
                f"upstream '{up.name}' has not processed {_show(need[0])} to {_show(need[1])}",
                up.name,
            )
    return Completeness(True, False, None)
