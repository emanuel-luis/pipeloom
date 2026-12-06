"""Checks that compare a value with earlier runs: change versus the last run, and a z-score.

Statistics are plain Python over what `StateStore.list_runs` and `list_units` return (ADR-0057)."""

from __future__ import annotations

import math
import statistics
from collections.abc import Mapping, Sequence
from typing import Any, Final

from pipeloom.quality.threshold import Threshold
from pipeloom.state.types import ListRunsUnsupported, list_runs

MAX_RUNS_SCANNED: Final = 200
"""The most runs one lookup reads, so a project with no comparable run does not scan forever."""


def zscore(history: Sequence[float], x: float) -> float | None:
    """How many sample standard deviations `x` is from the mean of `history`; None below 2
    points. A flat history gives 0 for the same value and infinity for any other."""
    if len(history) < 2:
        return None
    mean = statistics.fmean(history)
    sd = statistics.stdev(history)
    if sd == 0:
        return 0.0 if x == mean else math.inf
    return (x - mean) / sd


def relative_change(last: float, x: float) -> float:
    """`(x - last) / |last|`; 0 when both are 0 and infinity when only `last` is."""
    if last == 0:
        return 0.0 if x == 0 else math.inf
    return (x - last) / abs(last)


def history_failure(params: Mapping[str, Any], history: Sequence[float], x: float) -> bool:
    """True when a row_count spec's `change_vs_last` or `anomaly` fails for `x`. `history`
    is newest first and holds comparable runs only. No history never fails."""
    change = params.get("change_vs_last")
    if isinstance(change, dict) and history:
        limit = Threshold(change["op"], float(change["value"]))
        if not limit.passes(abs(relative_change(history[0], x))):
            return True
    anomaly = params.get("anomaly")
    if isinstance(anomaly, dict):
        points = list(history[: int(anomaly["window"])])
        score = zscore(points, x)
        if score is not None and len(points) >= int(anomaly["warmup"]):
            return abs(score) > float(anomaly["sigma"])
    return False


def comparable_values(
    store: object,
    project: str,
    target: str,
    unit_id: str,
    name: str,
    config_hash: str,
    *,
    current_run: str,
    limit: int,
) -> list[float]:
    """The values check `name` recorded for `unit_id` in earlier runs, newest first, at most
    `limit`. Retry runs (those with a parent), runs the unit did not succeed in, and entries
    marked `baseline: false` (backfill and full refresh) are skipped. The walk stops at the first
    entry with another config hash: a changed config resets the baseline."""
    out: list[float] = []
    before: str | None = None
    scanned = 0
    while len(out) < limit and scanned < MAX_RUNS_SCANNED:
        try:
            page = list_runs(store, project, target, 50, before)
        except ListRunsUnsupported:
            return out
        if not page:
            break
        for run in page:
            scanned += 1
            before = run.run_id
            if run.run_id == current_run or run.parent_run_id is not None:
                continue
            entry = _entry(store, run.run_id, unit_id, name)
            if entry is None or entry.get("baseline") is False:
                continue
            if entry.get("config_hash") != config_hash:
                return out
            value = entry.get("value")
            if isinstance(value, int | float) and not isinstance(value, bool):
                out.append(float(value))
                if len(out) == limit:
                    break
        if len(page) < 50:
            break
    return out


def _entry(store: Any, run_id: str, unit_id: str, name: str) -> dict[str, Any] | None:
    units = [u for u in store.list_units(run_id) if u.unit_id == unit_id]
    if not units or units[-1].status != "succeeded":
        return None
    for item in units[-1].data.get("expectations") or ():
        if isinstance(item, dict) and item.get("name") == name and item.get("kind") == "row_count":
            return item
    return None
