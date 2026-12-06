"""The partition spec of an interval model (ADR-0071): one key per window, derived from the grain.

A key is the window start written with a format of `%Y`, `%m`, `%d` and `%H` tokens plus literal
text. The default formats give `2026-11-01` for a day, so an orchestrator can key an asset
partition by the same text. Every token the grain needs must appear once, and no finer token may,
so a key names exactly one window. A key is read back through an anchored regex built from the
format, never by a loose parse.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final, Literal

Grain = Literal["hour", "day", "week", "month", "year"]

DEFAULT_FORMATS: Final[dict[str, str]] = {
    "hour": "%Y-%m-%dT%H",
    "day": "%Y-%m-%d",
    "week": "%Y-%m-%d",  # the Monday that starts the week
    "month": "%Y-%m",
    "year": "%Y",
}
_TOKENS: Final = {
    "Y": r"(?P<Y>\d{4})",
    "m": r"(?P<m>\d{2})",
    "d": r"(?P<d>\d{2})",
    "H": r"(?P<H>\d{2})",
}
_NEEDED: Final[dict[str, str]] = {
    "hour": "YmdH",
    "day": "Ymd",
    "week": "Ymd",
    "month": "Ym",
    "year": "Y",
}
_PART: Final = re.compile(r"%(.?)|([^%]+)", re.DOTALL)


def _tokens(fmt: str) -> tuple[list[str], list[str]]:
    """The tokens of `fmt` in order, and the problems with its syntax."""
    found: list[str] = []
    problems: list[str] = []
    for m in _PART.finditer(fmt):
        tok = m.group(1)
        if tok is None or tok == "%":
            continue
        if tok in _TOKENS:
            found.append(tok)
        else:
            problems.append(f"unknown token '%{tok}' (use %Y, %m, %d, %H or %%)")
    return found, problems


def check_format(grain: Grain, fmt: str) -> list[str]:
    """What is wrong with `fmt` for `grain`; empty when it is valid (PLP418)."""
    if not fmt:
        return ["the format is empty"]
    found, problems = _tokens(fmt)
    needed = _NEEDED[grain]
    problems += [f"%{t} appears twice" for t in dict.fromkeys(found) if found.count(t) > 1]
    problems += [f"%{t} is missing, and grain {grain} needs it" for t in needed if t not in found]
    problems += [
        f"%{t} is finer than grain {grain}" for t in dict.fromkeys(found) if t not in needed
    ]
    if fmt.endswith("%"):
        problems.append("the format ends with a lone %")
    return problems


@dataclass(frozen=True)
class PartitionSpec:
    """Maps the windows of one grain to partition keys and back."""

    grain: Grain
    format: str

    def __post_init__(self) -> None:
        problems = check_format(self.grain, self.format)
        if problems:
            raise ValueError(f"invalid partition key format {self.format!r}: {'; '.join(problems)}")

    @property
    def pattern(self) -> re.Pattern[str]:
        """The anchored regex a key must match in full."""
        out = ""
        for m in _PART.finditer(self.format):
            tok, text = m.group(1), m.group(2)
            out += re.escape(text) if text is not None else "%" if tok == "%" else _TOKENS[tok]
        return re.compile(rf"\A{out}\Z")

    def key(self, start: datetime) -> str:
        """The key of the window that starts at `start` (UTC)."""
        s = start.astimezone(UTC) if start.tzinfo else start
        out = ""
        for m in _PART.finditer(self.format):
            tok, text = m.group(1), m.group(2)
            out += (
                text
                if text is not None
                else "%"
                if tok == "%"
                else f"{_FIELD[tok](s):0{_WIDTH[tok]}d}"
            )
        return out

    def window_start(self, key: str) -> datetime:
        """The start (UTC) of the window `key` names. ValueError when it matches no window of the
        grain: the wrong shape, a date that does not exist, or a week key that is not a Monday."""
        m = self.pattern.match(key)
        if m is None:
            raise ValueError(f"partition key {key!r} does not match {self.pattern.pattern}")
        g = {k: int(v) for k, v in m.groupdict().items()}
        start = datetime(g["Y"], g.get("m", 1), g.get("d", 1), g.get("H", 0), tzinfo=UTC)
        if self.grain == "week" and start.weekday() != 0:
            raise ValueError(f"partition key {key!r} is not a Monday")
        return start


_FIELD: Final = {
    "Y": lambda s: s.year,
    "m": lambda s: s.month,
    "d": lambda s: s.day,
    "H": lambda s: s.hour,
}
_WIDTH: Final = {"Y": 4, "m": 2, "d": 2, "H": 2}
