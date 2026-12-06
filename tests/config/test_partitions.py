"""The partition spec: formats, anchored regexes and keys (ADR-0071)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from hypothesis import given
from hypothesis import strategies as st

from pipeloom.config.partitions import DEFAULT_FORMATS, PartitionSpec, check_format
from pipeloom.events.model import UnitSkipped, UnitSucceeded
from pipeloom.runtime import intervals
from pipeloom.runtime.intervals import Window
from pipeloom.runtime.partitions import Upstream, completeness

GRAINS = ("hour", "day", "week", "month", "year")


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


@pytest.mark.parametrize(
    ("grain", "start", "key"),
    [
        ("hour", utc(2026, 11, 1, 13), "2026-11-01T13"),
        ("day", utc(2026, 11, 1), "2026-11-01"),
        ("week", utc(2026, 11, 2), "2026-11-02"),
        ("month", utc(2026, 11, 1), "2026-11"),
        ("year", utc(2026, 1, 1), "2026"),
    ],
)
def test_default_keys(grain: str, start: datetime, key: str) -> None:
    spec = PartitionSpec(grain, DEFAULT_FORMATS[grain])  # type: ignore[arg-type]
    assert spec.key(start) == key and spec.window_start(key) == start


@given(
    st.datetimes(min_value=datetime(1990, 1, 1), max_value=datetime(2090, 1, 1)),
    st.sampled_from(GRAINS),
)
def test_a_key_names_exactly_one_window(value: datetime, grain: str) -> None:
    spec = PartitionSpec(grain, DEFAULT_FORMATS[grain])  # type: ignore[arg-type]
    start = intervals.truncate(value, grain)  # type: ignore[arg-type]
    assert spec.window_start(spec.key(start)) == start
    nxt = intervals.advance(start, grain)  # type: ignore[arg-type]
    assert spec.key(nxt) != spec.key(start)


def test_the_regex_is_anchored() -> None:
    spec = PartitionSpec("day", "%Y%m%d")
    assert spec.pattern.pattern.startswith("\\A") and spec.pattern.pattern.endswith("\\Z")
    for bad in ("20260101x", "x20260101", "2026010", "2026-01-01", "20261301", "20260230", ""):
        with pytest.raises(ValueError):
            spec.window_start(bad)
    assert spec.window_start("20260101") == utc(2026, 1, 1)
    with pytest.raises(ValueError, match="Monday"):
        PartitionSpec("week", "%Y-%m-%d").window_start("2026-11-03")


def test_literal_text_is_escaped() -> None:
    spec = PartitionSpec("month", "y.%Y|m.%m")
    assert spec.key(utc(2026, 3, 1)) == "y.2026|m.03"
    with pytest.raises(ValueError):
        spec.window_start("yx2026|m.03")


@pytest.mark.parametrize(
    ("grain", "fmt", "word"),
    [
        ("day", "", "empty"),
        ("day", "%Y-%m", "%d is missing"),
        ("day", "%Y-%m-%d-%H", "finer"),
        ("day", "%Y-%Y-%m-%d", "twice"),
        ("day", "%Y-%b-%d", "unknown token"),
        ("hour", "%Y-%m-%d", "%H is missing"),
        ("year", "%Y-%m", "finer"),
        ("day", "%Y-%m-%d%", "lone"),
    ],
)
def test_bad_formats_are_reported(grain: str, fmt: str, word: str) -> None:
    problems = check_format(grain, fmt)  # type: ignore[arg-type]
    assert any(word in p for p in problems), problems
    with pytest.raises(ValueError):
        PartitionSpec(grain, fmt)  # type: ignore[arg-type]


def test_every_default_format_is_valid() -> None:
    for grain, fmt in DEFAULT_FORMATS.items():
        assert check_format(grain, fmt) == []  # type: ignore[arg-type]


def test_the_gate_answers_satisfied_waiting_or_unreachable() -> None:
    now = utc(2026, 1, 3, 6)
    window = Window(utc(2026, 1, 3), utc(2026, 1, 4))  # the partial window
    covered = Upstream("up", "day", utc(2026, 1, 1), [(utc(2026, 1, 1), now)])
    ok = completeness(window, now, [covered])
    assert (ok.satisfied, ok.unreachable, ok.reason, ok.through) == (True, False, None, now)
    ran_earlier = Upstream("up", "day", utc(2026, 1, 1), [(utc(2026, 1, 1), utc(2026, 1, 3, 5))])
    assert completeness(window, now, [ran_earlier]).through == utc(2026, 1, 3, 5)
    behind = Upstream("up", "day", utc(2026, 1, 1), [(utc(2026, 1, 1), utc(2026, 1, 3))])
    waiting = completeness(window, now, [covered, behind])
    assert (waiting.satisfied, waiting.unreachable, waiting.upstream) == (False, False, "up")
    assert waiting.reason is not None and "has not processed" in waiting.reason
    full = Window(utc(2026, 1, 2), utc(2026, 1, 3))  # a complete window needs all of it
    short = Upstream("up", "day", utc(2026, 1, 1), [(utc(2026, 1, 1), utc(2026, 1, 2, 12))])
    assert not completeness(full, now, [short]).satisfied
    assert completeness(full, now, [covered]).through == utc(2026, 1, 3)
    late = Upstream("up", "day", utc(2026, 1, 3), [])
    got = completeness(full, now, [late])
    assert (got.satisfied, got.unreachable) == (False, True)
    assert completeness(window, now, []).satisfied


def test_optional_event_fields_are_left_out_while_unset() -> None:
    plain = UnitSkipped(reason="fail_fast", upstream=None).to_data()
    assert "partition_keys" not in plain
    keyed = UnitSucceeded(
        materialization="incremental",
        strategy="append",
        relation=None,
        rows_written=None,
        rows_inserted=None,
        bytes_written=None,
        duration_ms=0,
        partition_keys=["2026-01-01"],
    ).to_data()
    assert keyed["partition_keys"] == ["2026-01-01"]
