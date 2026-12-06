"""A comparison against a number, shared by the history checks and the contract export."""

from __future__ import annotations

import operator
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final, Literal

_OPS: Final[dict[str, Callable[[float, float], bool]]] = {
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
    "==": operator.eq,
    "!=": operator.ne,
}


@dataclass(frozen=True)
class Threshold:
    op: Literal["<", "<=", ">", ">=", "==", "!="]
    value: float

    def passes(self, x: float) -> bool:
        """True when `x <op> value` holds."""
        return _OPS[self.op](x, self.value)
