"""The window of an interval run: the `window_start` and `window_end` job parameters (ADR-0073)."""

from __future__ import annotations

from datetime import datetime

from pipeloom.runtime.intervals import to_utc


def parse_window(start: str, end: str) -> tuple[datetime, datetime] | None:
    """`[start, end)` as UTC moments, or None when both are empty (a normal run).

    Naive means UTC, as for `pipeloom backfill`. ValueError when only one is given, a value is
    not an ISO date or date-time, or the start is not before the end.
    """
    if not start and not end:
        return None
    if not start or not end:
        raise ValueError("give the window start and end together, or neither")
    try:
        first, last = (to_utc(datetime.fromisoformat(v)) for v in (start, end))
    except ValueError:
        raise ValueError(f"'{start}' and '{end}' must be ISO dates or date-times") from None
    if first >= last:
        raise ValueError("the window start must be before its end")
    return first, last
