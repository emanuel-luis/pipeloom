"""A comparison with a number, shared by the anomaly checks and the ODCS export (ADR-0074)."""

from __future__ import annotations

import operator
from dataclasses import dataclass
from typing import Literal

_OPS = {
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
        return bool(_OPS[self.op](x, self.value))
