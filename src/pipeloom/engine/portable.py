"""Narwhals helpers engines may reuse. The only module of the core that imports narwhals."""

from __future__ import annotations

import re
from collections.abc import Callable, Collection, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Final, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import narwhals.stable.v2 as nw

from pipeloom.diagnostics import JsonValue
from pipeloom.engine.errors import WriteKeyError
from pipeloom.engine.types import (
    ROW_CHECKS,
    SCD2_COLUMNS,
    Column,
    ExpectationSpec,
    QualityCounts,
    Schema,
    WriteConfig,
)

_SIMPLE: tuple[tuple[Any, str], ...] = (
    (nw.Int8, "int8"),
    (nw.Int16, "int16"),
    (nw.Int32, "int32"),
    (nw.Int64, "int64"),
    (nw.Int128, "int128"),
    (nw.UInt8, "uint8"),
    (nw.UInt16, "uint16"),
    (nw.UInt32, "uint32"),
    (nw.UInt64, "uint64"),
    (nw.UInt128, "uint128"),
    (nw.Float32, "float32"),
    (nw.Float64, "float64"),
    (nw.String, "string"),
    (nw.Categorical, "string"),
    (nw.Boolean, "boolean"),
    (nw.Date, "date"),
    (nw.Time, "time"),
    (nw.Binary, "binary"),
)


def logical_dtype(dtype: Any) -> str:
    """The logical type name of a Narwhals dtype, or "unknown"."""
    for cls, name in _SIMPLE:
        if isinstance(dtype, cls):
            return name
    if isinstance(dtype, nw.Datetime):
        unit = f"timestamp[{dtype.time_unit}"
        return f"{unit}, {dtype.time_zone}]" if dtype.time_zone else f"{unit}]"
    if isinstance(dtype, nw.Duration):
        return f"duration[{dtype.time_unit}]"
    if isinstance(dtype, nw.Decimal):
        precision, scale = getattr(dtype, "precision", None), getattr(dtype, "scale", None)
        return f"decimal({precision},{scale})" if precision is not None else "decimal"
    if isinstance(dtype, nw.List):
        return f"list<{logical_dtype(dtype.inner)}>"
    if isinstance(dtype, nw.Struct):
        return (
            "struct<" + ",".join(f"{f.name}:{logical_dtype(f.dtype)}" for f in dtype.fields) + ">"
        )
    return "unknown"


def to_frame_api(native: Any, api: Literal["native", "narwhals"]) -> Any:
    """What a Python model receives: the engine's own frame or a Narwhals one."""
    if api == "native":
        return native
    if api == "narwhals":
        return nw.from_native(native)
    raise ValueError(f"unknown frame_api {api!r}")


def is_order_error(exc: BaseException) -> bool:
    """True when Narwhals refused an operation because a lazy frame has no row order.

    It raises `InvalidOperationError` with an `order_by` hint, for example for `cum_sum()` or
    `shift()` without `.over(order_by=...)`, or `first()` on a lazy frame."""
    return isinstance(exc, nw.exceptions.InvalidOperationError) and "order_by" in str(exc)


def from_frame_api(obj: Any) -> Any:
    """The native frame behind a model's result; a native frame passes through."""
    return nw.to_native(obj, pass_through=True)


def schema(native: Any) -> Schema:
    return tuple(
        Column(name, logical_dtype(dtype))
        for name, dtype in nw.from_native(native).collect_schema().items()
    )


def _collect(frame: Any) -> Any:
    return frame.collect() if isinstance(frame, nw.LazyFrame) else frame


def _plain(value: Any) -> Any:
    """A plain Python value, or None for a missing one (None, NaN, NaT, pandas NA)."""
    if value is None:
        return None
    try:
        if value != value:  # noqa: PLR0124 - NaN and NaT differ from themselves; pandas NA raises
            return None
    except TypeError:
        return None
    if hasattr(value, "to_pydatetime"):  # pandas Timestamp
        return value.to_pydatetime()
    if type(value).__module__ == "numpy":
        return value.item()
    return value


def to_rows(native: Any) -> list[dict[str, Any]]:
    """The rows of a frame as plain Python values; missing values are None."""
    frame = _collect(nw.from_native(native))
    return [{k: _plain(v) for k, v in row.items()} for row in frame.rows(named=True)]


_ORPHAN_KEY = "__pipeloom_key"


def _keys(native: Any, name: str) -> Any:
    """The non-null values of one column (NaN counts as null), as a one-column eager frame."""
    frame = _eager(native)
    ref = nw.col(name)
    if isinstance(frame.schema[name], nw.Float32 | nw.Float64):
        ref = ref.fill_nan(None)
    return frame.select(ref.alias(_ORPHAN_KEY)).filter(~nw.col(_ORPHAN_KEY).is_null())


def orphans(native: Any, column: str, parent: Any, field: str) -> int:
    """Rows of `native` whose non-null `column` matches no `field` value of `parent`: an anti
    join. Parent nulls never match."""
    child, keys = _keys(native, column), _keys(parent, field).unique()
    return int(child.join(keys, on=_ORPHAN_KEY, how="anti").shape[0])


_CMP: Final = {
    "<": lambda c, v: c < v,
    "<=": lambda c, v: c <= v,
    ">": lambda c, v: c > v,
    ">=": lambda c, v: c >= v,
    "==": lambda c, v: c == v,
    "!=": lambda c, v: c != v,
}


def group_aggregate(
    native: Any,
    group_by: Sequence[str],
    agg: str,
    measure: str | None,
    filters: Sequence[tuple[str, str, Any]],
) -> list[tuple[Any, ...]]:
    """Rows of (group key parts..., aggregate) of the frame after the (column, op, value)
    filters. `agg` is sum, count, min, max or mean; count counts rows and ignores `measure`."""
    frame = nw.from_native(native)  # lazy on Spark: only the grouped rows are collected
    for column, op, value in filters:
        frame = frame.filter(_CMP[op](nw.col(column), value))
    value_name = "__pipeloom_agg"
    if agg == "count":
        expr = nw.len()
    else:
        assert measure is not None
        expr = getattr(nw.col(measure), agg)()
    grouped = _collect(frame.group_by(*group_by).agg(expr.alias(value_name)))
    return [tuple(_plain(v) for v in row) for row in grouped.rows()]


def count(native: Any) -> int:
    return int(_collect(nw.from_native(native).select(nw.len())).item())


def max_value(native: Any, column: str) -> Any:
    """The maximum of `column` as a Python value; None for an empty frame."""
    return _plain(_collect(nw.from_native(native).select(nw.col(column).max())).item())


def filter_since(native: Any, column: str, lower: Any, *, inclusive: bool = True) -> Any:
    """Rows with `column >= lower` (`>` when not inclusive), as a native frame of the same kind."""
    frame = nw.from_native(native)
    lower, col = _in_zone(frame, column, lower), nw.col(column)
    keep = col >= lower if inclusive else col > lower
    return nw.to_native(frame.filter(keep))


def count_nulls(native: Any, column: str) -> int:
    """Rows whose `column` is null (NaN is null on pandas)."""
    frame = nw.from_native(native).select(nw.col(column).is_null().sum())
    return int(_collect(frame).item())


def filter_cursor(
    native: Any, column: str, lower: Any, *, inclusive: bool = True, keep_nulls: bool = False
) -> Any:
    """`filter_since` with an explicit choice for null rows. `lower` None means no bound: the
    filter then only drops the nulls (and does nothing when it keeps them)."""
    col = nw.col(column)
    frame = nw.from_native(native)
    if lower is None:
        if keep_nulls:
            return native
        keep = ~col.is_null()
    else:
        lower = _in_zone(frame, column, lower)
        keep = col >= lower if inclusive else col > lower
        if keep_nulls:
            keep = keep | col.is_null()
    return nw.to_native(frame.filter(keep))


def _in_zone(frame: Any, column: str, value: Any) -> Any:
    """An aware bound in the time zone of a zoned datetime column: polars compares a zoned
    column only with values of its own zone."""
    zone = getattr(frame.collect_schema().get(column), "time_zone", None)
    if not zone or not isinstance(value, datetime) or value.tzinfo is None:
        return value
    try:
        return value.astimezone(ZoneInfo(zone))
    except (ZoneInfoNotFoundError, ValueError):  # a fixed offset: the engine converts it
        return value


def _inside(frame: Any, column: str, start: Any, end: Any) -> Any:
    lo, hi = _in_zone(frame, column, start), _in_zone(frame, column, end)
    return nw.col(column).is_between(lo, hi, closed="left")


def filter_between(native: Any, column: str, start: Any, end: Any) -> Any:
    """Rows with `start <= column < end`; null rows are dropped."""
    frame = nw.from_native(native)
    return nw.to_native(frame.filter(_inside(frame, column, start, end)))


def split_range(native: Any, column: str, start: Any, end: Any) -> tuple[Any, int]:
    """The rows outside `[start, end)` (nulls included) and the count of rows inside it."""
    frame = _eager(native)
    kept = frame.filter(nw.col(column).is_null() | ~_inside(frame, column, start, end))
    return nw.to_native(kept), int(frame.shape[0] - kept.shape[0])


_QUALIFIED = re.compile(r"'(?:[^']|'')*'|\b(source|target)\.(\w+)")


def rewrite_qualified(cond: str) -> str:
    """`source.x` becomes `x` and `target.x` becomes `__pipeloom_t_x`; quoted literals stay."""

    def sub(m: re.Match[str]) -> str:
        if m.group(1) is None:
            return m.group(0)
        return m.group(2) if m.group(1) == "source" else f"__pipeloom_t_{m.group(2)}"

    return _QUALIFIED.sub(sub, cond)


# -- partition values ---------------------------------------------------------------------------
#
# A partition key is computed natively, never from a Python round trip of the values: a timestamp
# becomes its integer epoch in nanoseconds, a decimal its text, a float its value with NaN as
# null, a date or time its text. Rows are grouped by those exact native columns. The JSON key
# stored with a part file is a normalized text of the same value (ISO text for timestamps in UTC
# with nine fractional digits, a decimal without trailing zeros, null for null and NaN), so a
# value keeps matching after a lossless widening (decimal scale, timestamp unit, int to float).
# float32 to float64 is not lossless for most values and keys of those columns do not match.

_PIX = "__pix"
_PLEN = "__plen"
_NS = {"ns": 1, "us": 1_000, "ms": 1_000_000, "s": 1_000_000_000}
_EPOCH = datetime(1970, 1, 1)


@dataclass(frozen=True)
class _PartCol:
    name: str
    kind: Literal["ts", "dec", "float", "plain", "str"]
    scale: int = 1
    tz: bool = False


def _part_col(name: str, dtype: Any) -> _PartCol:
    if isinstance(dtype, nw.Datetime):
        return _PartCol(name, "ts", _NS[dtype.time_unit], dtype.time_zone is not None)
    if isinstance(dtype, nw.Decimal):
        return _PartCol(name, "dec")
    if isinstance(dtype, nw.Float32 | nw.Float64):
        return _PartCol(name, "float")
    if isinstance(dtype, nw.Boolean | nw.String) or logical_dtype(dtype).startswith(
        ("int", "uint")
    ):
        return _PartCol(name, "plain")
    return _PartCol(name, "str")


def _key_expr(col: _PartCol) -> Any:
    ref = nw.col(col.name)
    if col.kind == "ts":
        return ref.cast(nw.Int64)
    if col.kind in ("dec", "str"):
        return ref.cast(nw.String)
    if col.kind == "float":
        return ref.fill_nan(None)
    return ref


def _format_key(col: _PartCol, raw: Any) -> JsonValue:
    value = _plain(raw)
    if value is None:
        return None
    if col.kind == "ts":
        seconds, nanos = divmod(int(value) * col.scale, 1_000_000_000)
        text = (_EPOCH + timedelta(seconds=seconds)).isoformat(timespec="seconds")
        return f"{text}.{nanos:09d}" + ("+00:00" if col.tz else "")
    if col.kind == "dec":
        return format(Decimal(str(value)).normalize(), "f")
    return value  # type: ignore[no-any-return]


def _eager(native: Any) -> Any:
    return _collect(nw.from_native(native))


def empty_like(native: Any) -> Any:
    """The frame's columns and types with no rows."""
    return nw.to_native(_eager(native).head(0))


def check_columns(native: Any, columns: Sequence[str], what: str) -> None:
    """Raise `WriteKeyError` (PLM206) when a frame lacks one of `columns`."""
    have = set(_eager(native).columns)
    for column in columns:
        if column not in have:
            raise WriteKeyError(f"{what} column '{column}' is missing")


def _null_expr(col: _PartCol) -> Any:
    """Expression: the partition value is null. Read from the column itself for a timestamp,
    whose integer cast turns a pandas NaT into a fake number instead of null."""
    ref = nw.col(col.name)
    return (ref.fill_nan(None) if col.kind == "float" else ref).is_null()


def _keyed(
    frame: Any, partition_by: Sequence[str]
) -> tuple[Any, list[_PartCol], list[tuple[Any, ...]]]:
    """The frame plus a native key column (`__pk<i>`) and a null flag (`__pn<i>`) per partition
    column, the column specs and the distinct raw tuples (the n keys, then the n flags), in
    order of first appearance. The key of a null row is meaningless; the flag decides."""
    schema = frame.schema
    specs = [_part_col(c, schema[c]) for c in partition_by]
    keys = [f"__pk{i}" for i in range(len(specs))]
    flags = [f"__pn{i}" for i in range(len(specs))]
    keyed = frame.with_columns(
        *(_key_expr(s).alias(n) for s, n in zip(specs, keys, strict=True)),
        *(_null_expr(s).alias(n) for s, n in zip(specs, flags, strict=True)),
    )
    raws = [tuple(r) for r in keyed.select(*keys, *flags).unique(maintain_order=True).iter_rows()]
    return keyed, specs, raws


def _match(raw: tuple[Any, ...]) -> Any:
    """Expression: the row's key columns equal `raw` exactly (null equals null)."""
    n = len(raw) // 2
    hit: Any = nw.lit(True)
    for i in range(n):
        flag = nw.col(f"__pn{i}")
        if bool(_plain(raw[n + i])):
            hit = hit & flag
        else:
            hit = hit & ~flag & (nw.col(f"__pk{i}") == _plain(raw[i])).fill_null(False)
    return hit


def _json_key(specs: Sequence[_PartCol], raw: tuple[Any, ...]) -> tuple[JsonValue, ...]:
    n = len(specs)
    return tuple(
        None if bool(_plain(raw[n + i])) else _format_key(s, raw[i]) for i, s in enumerate(specs)
    )


def partition_keys(native: Any, partition_by: Sequence[str]) -> list[tuple[JsonValue, ...]]:
    """The distinct partition keys of a frame (null is a value), without splitting it."""
    _, specs, raws = _keyed(_eager(native), partition_by)
    return list(dict.fromkeys(_json_key(specs, r) for r in raws))


def _runs(
    native: Any, partition_by: Sequence[str]
) -> tuple[Any, Any, list[_PartCol], list[tuple[tuple[Any, ...], int, int]]]:
    """Sort the keyed frame once by partition key and row position, so each partition is one
    contiguous run. Returns the frame with a `__pix` row index, the sorted frame, the column
    specs and (raw key, offset, length) per partition in order of first appearance."""
    keyed, specs, raws = _keyed(_eager(native), partition_by)
    n = len(specs)
    keys = [f"__pk{i}" for i in range(n)]
    flags = [f"__pn{i}" for i in range(n)]
    order = [*flags, *keys]
    keyed = keyed.with_row_index(_PIX)
    ordered = keyed.sort(by=[*order, _PIX], nulls_last=True)
    sizes = ordered.group_by(*order).agg(nw.len().alias(_PLEN)).sort(by=order, nulls_last=True)

    def ident(raw: tuple[Any, ...]) -> tuple[Any, ...]:
        # the key of a null row is meaningless (a numpy NaN is never equal to itself)
        return (*(None if raw[n + i] else raw[i] for i in range(n)), *raw[n:])

    pos: dict[tuple[Any, ...], tuple[int, int]] = {}
    offset = 0
    for row in sizes.select(*keys, *flags, _PLEN).iter_rows():
        pos[ident(tuple(row[: 2 * n]))] = (offset, int(row[2 * n]))
        offset += int(row[2 * n])
    return keyed, ordered, specs, [(r, *pos[ident(r)]) for r in raws]


def partition_groups(
    native: Any, partition_by: Sequence[str]
) -> Iterator[tuple[tuple[JsonValue, ...], Any]]:
    """Yield (JSON key, native frame) for each distinct partition, one at a time so the caller
    can write and release it. Raises when the parts do not add up to the frame."""
    frame = _eager(native)
    cols = list(frame.columns)
    _, ordered, specs, runs = _runs(frame, partition_by)
    seen = 0
    for raw, offset, length in runs:
        part = ordered[offset : offset + length].select(*cols)
        seen += part.shape[0]
        yield _json_key(specs, raw), nw.to_native(part)
    if seen != frame.shape[0]:
        raise RuntimeError(f"partitioning lost rows: {seen} of {frame.shape[0]}")


def drop_partitions(
    native: Any, wanted: Collection[tuple[JsonValue, ...]], partition_by: Sequence[str]
) -> tuple[Any, int]:
    """`native` without the rows whose partition key is in `wanted`, and how many rows that
    removed. Row order is kept."""
    frame = _eager(native)
    keyed, ordered, specs, runs = _runs(frame, partition_by)
    hits = [(o, n) for r, o, n in runs if _json_key(specs, r) in wanted]
    if not hits:
        return nw.to_native(frame), 0
    gone = nw.concat([ordered[o : o + n].select(_PIX) for o, n in hits], how="vertical")
    kept = keyed.join(gone, on=_PIX, how="anti").sort(_PIX).select(*frame.columns)
    return nw.to_native(kept), int(frame.shape[0] - kept.shape[0])


# -- merge --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class MergeOutcome:
    frame: Any
    inserted: int
    updated: int
    deleted: int


_T = "__pipeloom_t_"
_MATCH = "__pipeloom_matched"
_NEW = "__pipeloom_new"
_COND = "__pipeloom_cond"
_DEL = "__pipeloom_del"


def _null_any(columns: Sequence[str]) -> Any:
    expr = nw.col(columns[0]).is_null()
    for c in columns[1:]:
        expr = expr | nw.col(c).is_null()
    return expr


def merge_frames(
    current: Any,
    batch: Any,
    cfg: WriteConfig,
    *,
    condition_hook: Callable[[Any, str], Any] | None,
) -> MergeOutcome:
    """Merge `batch` into `current` by `cfg.unique_key`; both share their columns. Row order is
    not preserved. `condition_hook(frame, condition)` evaluates the engine-dialect
    `update_condition` (already rewritten, see `rewrite_qualified`) on a native frame holding the
    batch columns and the target ones as `__pipeloom_t_<c>`, and returns a boolean native series.
    ponytail: assumes the target has no duplicate keys (merge keeps it that way)."""
    key = list(cfg.unique_key)
    if not key:
        raise WriteKeyError("merge needs a unique_key")
    check_columns(batch, key, "unique_key")
    check_columns(current, key, "unique_key")
    cur, bat = _eager(current), _eager(batch)
    cols = list(cur.columns)
    if set(bat.columns) != set(cols):
        raise ValueError("merge needs a batch with the columns of the target (align first)")
    bat = bat.select(*cols)
    nokey = _null_any(key)
    bat_keyed, bat_nokey = bat.filter(~nokey), bat.filter(nokey)
    cur_keyed, cur_nokey = cur.filter(~nokey), cur.filter(nokey)
    if bat_keyed.shape[0] and bool(bat_keyed.select(*key).is_duplicated().any()):
        raise WriteKeyError("the batch repeats a unique_key value")

    deletes = cfg.deletes
    soft = deletes is not None and deletes.mode == "soft"

    def flag_deletes(frame: Any) -> Any:
        if deletes is None:
            return frame.with_columns(nw.lit(False).alias(_DEL))
        hit = (nw.col(deletes.column) == deletes.value).fill_null(False)
        return frame.with_columns(hit.alias(_DEL))

    right = cur_keyed.with_columns(nw.lit(True).alias(_MATCH))
    right = right.rename({c: f"{_T}{c}" for c in cols})
    right = right.with_columns(*(nw.col(f"{_T}{k}").alias(f"{_T}k_{k}") for k in key))
    joined = bat_keyed.join(right, left_on=key, right_on=[f"{_T}k_{k}" for k in key], how="left")
    joined = flag_deletes(joined).with_columns(nw.col(_MATCH).is_null().alias(_NEW))
    if cfg.update_condition is None:
        joined = joined.with_columns(nw.lit(True).alias(_COND))
    else:
        if condition_hook is None:
            raise ValueError("update_condition needs a condition hook")
        mask = condition_hook(nw.to_native(joined), rewrite_qualified(cfg.update_condition))
        series = nw.from_native(mask, series_only=True).alias(_COND)
        joined = joined.with_columns(series).with_columns(nw.col(_COND).fill_null(False))
    is_new, is_del, cond = nw.col(_NEW), nw.col(_DEL), nw.col(_COND)
    inserts = joined.filter(is_new & ~is_del)
    changes = joined.filter(~is_new & cond)
    updates, deleted = changes.filter(~is_del), changes.filter(is_del)
    rewritten = changes if soft else updates
    nokey_inserts = flag_deletes(bat_nokey).filter(~is_del)
    survivors = (
        cur_keyed.join(changes.select(*key), on=key, how="anti") if changes.shape[0] else cur_keyed
    )
    parts = [cur_nokey, survivors, inserts, rewritten, nokey_inserts]
    frame = nw.concat([p.select(*cols) for p in parts], how="vertical")
    return MergeOutcome(
        nw.to_native(frame),
        int(inserts.shape[0] + nokey_inserts.shape[0]),
        int(updates.shape[0]),
        int(deleted.shape[0]),
    )


# -- scd2 ---------------------------------------------------------------------------------------

_SCD2_NAMES = tuple(c.name for c in SCD2_COLUMNS)
_TS = nw.Datetime("us", "UTC")


def scd2_time(cfg: WriteConfig) -> datetime:
    """The run start as an aware UTC datetime: every version of a run opens and closes at it."""
    ts = cfg.run_started_at
    if ts is None:
        raise ValueError("scd2 needs run_started_at")
    return ts.astimezone(UTC) if ts.tzinfo else ts.replace(tzinfo=UTC)


def _differs(column: str, dtype: Any) -> Any:
    """Expression: the batch value differs from the target's (null-safe, NaN is null)."""
    # pandas gives an all-null right column of a left join no type: cast it back.
    a, b = nw.col(column), nw.col(f"{_T}{column}").cast(dtype)
    if _is_float(dtype):
        a, b = a.fill_nan(None), b.fill_nan(None)
    return (a.is_null() != b.is_null()) | (a != b).fill_null(False)


def scd2_frames(current: Any | None, batch: Any, cfg: WriteConfig, ts: datetime) -> MergeOutcome:
    """Apply `batch` (business columns) to the scd2 table `current` (business columns, then the
    system columns); None is an empty table. `updated` counts rows closed by a change, `deleted`
    rows closed by a delete. Raises `WriteKeyError` for a null or repeated key in the batch, or a
    batch column named like a system column."""
    key, tracked = list(cfg.unique_key), list(cfg.tracked_columns)
    if not key:
        raise WriteKeyError("scd2 needs a unique_key")
    bat = _eager(batch)
    clash = [c for c in bat.columns if c in _SCD2_NAMES]
    if clash:
        raise WriteKeyError(f"the batch has scd2 system column(s) {', '.join(clash)}")
    check_columns(bat, key, "unique_key")
    check_columns(bat, tracked, "tracked_columns")
    if bat.shape[0] and bool(bat.select(_null_any(key).any()).item()):
        raise WriteKeyError("the batch has a null unique_key")
    if bat.shape[0] and bool(bat.select(*key).is_duplicated().any()):
        raise WriteKeyError("the batch repeats a unique_key value")
    deletes = cfg.deletes
    if deletes is not None and deletes.mode != "hard":
        raise ValueError("scd2 supports hard deletes only")
    if deletes is not None:
        check_columns(bat, (deletes.column,), "deletes")
    is_del = (
        (nw.col(deletes.column) == deletes.value).fill_null(False)
        if deletes is not None
        else nw.lit(False)
    )
    opened = [
        nw.lit(ts, _TS).alias("valid_from"),
        nw.lit(None, _TS).alias("valid_to"),
        nw.lit(True, nw.Boolean).alias("is_current"),
    ]
    if current is None:
        cols = [*bat.columns, *_SCD2_NAMES]
        flagged = bat.with_columns(is_del.alias(_DEL))
        inserts = flagged.filter(~nw.col(_DEL)).with_columns(*opened).select(*cols)
        return MergeOutcome(nw.to_native(inserts), int(inserts.shape[0]), 0, 0)
    cur = _eager(current)
    cols = list(cur.columns)
    business = [c for c in cols if c not in _SCD2_NAMES]
    if set(bat.columns) != set(business):
        raise ValueError("scd2 needs a batch with the business columns of the target (align first)")
    bat = bat.select(*business)
    live_flag = nw.col("is_current").fill_null(False)
    live, history = cur.filter(live_flag), cur.filter(~live_flag)
    right = live.select(
        *(nw.col(k).alias(f"{_T}k_{k}") for k in key),
        *(nw.col(c).alias(f"{_T}{c}") for c in tracked),
    ).with_columns(nw.lit(True).alias(_MATCH))
    joined = bat.join(right, left_on=key, right_on=[f"{_T}k_{k}" for k in key], how="left")
    diffs = [_differs(c, bat.schema[c]) for c in tracked]
    matched = nw.col(_MATCH).fill_null(False).cast(nw.Boolean)
    joined = joined.with_columns(is_del.alias(_DEL), matched.alias(_MATCH))
    if diffs:  # no tracked column (a table of keys only): nothing can change
        changes = nw.any_horizontal(*diffs, ignore_nulls=True)
        joined = joined.with_columns((nw.col(_MATCH) & ~nw.col(_DEL) & changes).alias(_NEW))
    else:
        joined = joined.with_columns(nw.lit(False).alias(_NEW))
    gone, changed = nw.col(_MATCH) & nw.col(_DEL), nw.col(_NEW)
    closing = joined.filter(gone | changed).select(*key)
    inserts = joined.filter(~nw.col(_DEL) & (~nw.col(_MATCH) | changed))
    inserts = inserts.select(*business).with_columns(*opened)
    closed = live.join(closing, on=key, how="inner").with_columns(
        nw.lit(ts, _TS).alias("valid_to"), nw.lit(False, nw.Boolean).alias("is_current")
    )
    untouched = live.join(closing, on=key, how="anti") if closing.shape[0] else live
    parts = [history, untouched, closed, inserts]
    frame = nw.concat([p.select(*cols) for p in parts], how="vertical")
    return MergeOutcome(
        nw.to_native(frame),
        int(inserts.shape[0]),
        int(joined.filter(changed).shape[0]),
        int(joined.filter(gone).shape[0]),
    )


# -- quality ------------------------------------------------------------------------------------
#
# Row checks become one non-null boolean column per check (`__pipeloom_v<i>`, true = the row
# violates it), built with explicit null guards: a null input passes (except not_null) and NaN is
# null. Counts then come from one `select`. Only `expr` checks use the engine dialect, through the
# `dialect_hook(frame, expression)` the engine passes: it evaluates the string on a native frame
# and returns a boolean native series (true passes, false fails, null passes).

_V = "__pipeloom_v"

DialectHook = Callable[[Any, str], Any]


def violation_name(i: int) -> str:
    return f"{_V}{i}"


def _row_specs(checks: Sequence[ExpectationSpec]) -> list[ExpectationSpec]:
    return [c for c in checks if c.kind in ROW_CHECKS]


def _is_float(dtype: Any) -> bool:
    return isinstance(dtype, nw.Float32 | nw.Float64)


def _violated(spec: ExpectationSpec, schema: Any) -> Any:
    """Expression: the row violates the (non-expr) row check."""
    out: Any = None
    for column in spec.columns:
        ref = nw.col(column)
        if _is_float(schema[column]):
            ref = ref.fill_nan(None)
        if spec.kind == "not_null":
            bad = ref.is_null()
        else:
            if spec.kind == "accepted_values":
                values = spec.params["values"]
                assert isinstance(values, list)
                bad = ~ref.is_in(values)
            elif spec.kind == "range":
                low, high = spec.params.get("min"), spec.params.get("max")
                bad = nw.lit(False)
                if low is not None:
                    bad = bad | (ref < low)
                if high is not None:
                    bad = bad | (ref > high)
            else:  # regex
                bad = ~ref.cast(nw.String).str.contains(str(spec.params["pattern"]))
            bad = ~ref.is_null() & bad
        bad = bad.fill_null(False)
        out = bad if out is None else out | bad
    return out


def violation_columns(
    native: Any, specs: Sequence[ExpectationSpec], *, dialect_hook: DialectHook
) -> Any:
    """`native` as an eager frame plus `__pipeloom_v<i>`, a non-null boolean per row check in
    `specs` (other kinds are skipped; `i` counts the row checks only)."""
    frame = _eager(native)
    schema = frame.schema
    rows = _row_specs(specs)
    if any(s.kind == "expr" for s in rows):
        floats = [n for n, t in schema.items() if _is_float(t)]
        clean = frame.with_columns(*(nw.col(n).fill_nan(None) for n in floats))
        raw = {
            violation_name(i): nw.from_native(
                dialect_hook(nw.to_native(clean), str(s.params["expr"])), series_only=True
            )
            .cast(nw.Boolean)
            .alias(violation_name(i))
            for i, s in enumerate(rows)
            if s.kind == "expr"
        }
        frame = frame.with_columns(*raw.values())
        frame = frame.with_columns(*(~nw.col(n) for n in raw))
        frame = frame.with_columns(*(nw.col(n).fill_null(False) for n in raw))
    cols = [
        _violated(s, schema).alias(violation_name(i))
        for i, s in enumerate(rows)
        if s.kind != "expr"
    ]
    if cols:
        frame = frame.with_columns(*cols)
    return nw.to_native(frame)


def count_violations(native: Any, specs: Sequence[ExpectationSpec]) -> QualityCounts:
    """Counts from a frame that `violation_columns` made for the same `specs`, in one select.
    `aggregates` is empty."""
    frame = _eager(native)
    rows = _row_specs(specs)
    drops = [violation_name(i) for i, s in enumerate(rows) if s.action == "drop"]
    exprs = [nw.len().alias("__n")]
    exprs += [
        nw.col(violation_name(i)).cast(nw.Int64).sum().alias(f"__f{i}") for i in range(len(rows))
    ]
    if drops:
        any_drop = nw.any_horizontal(*(nw.col(n) for n in drops), ignore_nulls=False)
        exprs.append(any_drop.cast(nw.Int64).sum().alias("__d"))
    row = frame.select(*exprs).row(0)
    failed = {s.name: int(row[1 + i] or 0) for i, s in enumerate(rows)}
    dropped = int(row[-1] or 0) if drops else 0
    return QualityCounts(int(row[0]), failed, dropped, {})


def aggregate_values(native: Any, specs: Sequence[ExpectationSpec]) -> dict[str, Any]:
    """unique: duplicate rows (rows with a null key part are left out); row_count: the rows;
    freshness: the max of the column as a Python value."""
    frame = _eager(native)
    out: dict[str, Any] = {}
    for spec in specs:
        if spec.kind == "row_count":
            out[spec.name] = int(frame.shape[0])
        elif spec.kind == "unique":
            keys = list(spec.columns)
            floats = [k for k in keys if _is_float(frame.schema[k])]
            keyed = frame.select(*keys).with_columns(*(nw.col(k).fill_nan(None) for k in floats))
            keyed = keyed.drop_nulls()
            out[spec.name] = int(keyed.shape[0] - keyed.unique().shape[0])
        elif spec.kind == "freshness":
            out[spec.name] = max_value(nw.to_native(frame), spec.columns[0])
    return out


def evaluate(
    native: Any, checks: Sequence[ExpectationSpec], *, dialect_hook: DialectHook
) -> QualityCounts:
    """The full `EngineSession.evaluate` for portable engines."""
    rows = _row_specs(checks)
    marked = violation_columns(native, rows, dialect_hook=dialect_hook) if rows else native
    counts = count_violations(marked, rows) if rows else QualityCounts(count(native), {}, 0, {})
    return QualityCounts(
        counts.total_rows, counts.failed, counts.dropped, aggregate_values(native, checks)
    )


@dataclass(frozen=True)
class DropSplit:
    kept: Any
    """Native frame: the original columns of the rows no drop check caught."""
    dropped: Any
    """Native frame: the other rows, plus one boolean column per drop check (`flags`)."""
    names: list[str]
    flags: list[str]
    """Column names of the drop checks, parallel to `names` (declaration order)."""


def split_drops(
    native: Any, checks: Sequence[ExpectationSpec], *, dialect_hook: DialectHook
) -> DropSplit:
    drops = [c for c in checks if c.kind in ROW_CHECKS and c.action == "drop"]
    frame = _eager(native)
    original = list(frame.columns)
    if not drops:
        return DropSplit(nw.to_native(frame), nw.to_native(frame.head(0)), [], [])
    marked = _eager(violation_columns(native, drops, dialect_hook=dialect_hook))
    flags = [violation_name(i) for i in range(len(drops))]
    bad = nw.any_horizontal(*(nw.col(f) for f in flags), ignore_nulls=False)
    return DropSplit(
        nw.to_native(marked.filter(~bad).select(*original)),
        nw.to_native(marked.filter(bad)),
        [d.name for d in drops],
        flags,
    )


DIFF_PREFIX = "__pipeloom_"
"""Prefix of the helper columns of `keyed_diff`, so they never collide with a key column."""


@dataclass(frozen=True)
class KeyedDiff:
    """Native frames of a keyed comparison of two frames (ADR-0053), each of the inputs' kind.
    Rows with a null key and keys that repeat on either side are left out of the other frames."""

    null_keys: tuple[Any, Any]
    """Per side, the rows whose key has a null."""
    duplicates: tuple[Any, Any]
    """Per side, one row per key that occurs more than once: the key columns."""
    source_only: Any
    """Source rows whose key the target lacks."""
    target_only: Any
    """Target rows whose key the source lacks."""
    stats: Any
    """One row over the key matches: `rows`, `partial`, then `d0`, `d1`, ... per compared column,
    the number of rows where that column differs."""
    partial: Any
    """Key matches with a difference: the key columns, then `s{i}`, `t{i}` and `d{i}` (the
    source value, the target value and whether they differ) per compared column."""


def keyed_diff(source: Any, target: Any, keys: Sequence[str], columns: Sequence[str]) -> KeyedDiff:
    """Compare two frames by `keys` over `columns` (present on both sides). Equality is
    null-safe: two nulls are equal, a null and a value differ."""
    key_cols = list(keys)
    has_null = nw.any_horizontal(*(nw.col(k).is_null() for k in key_cols), ignore_nulls=True)

    def split(native: Any) -> tuple[Any, Any, Any]:
        frame = nw.from_native(native)
        nulls, keyed = frame.filter(has_null), frame.filter(~has_null)
        dupes = (
            keyed.group_by(key_cols)
            .agg(nw.len().alias(DIFF_PREFIX + "n"))
            .filter(nw.col(DIFF_PREFIX + "n") > 1)
        ).select(key_cols)
        return nulls, keyed, dupes

    s_nulls, s_keyed, s_dupes = split(source)
    t_nulls, t_keyed, t_dupes = split(target)
    s_single = s_keyed.join(s_dupes, on=key_cols, how="anti").join(t_dupes, on=key_cols, how="anti")
    t_single = t_keyed.join(t_dupes, on=key_cols, how="anti").join(s_dupes, on=key_cols, how="anti")
    s_keys, t_keys = s_keyed.select(key_cols).unique(), t_keyed.select(key_cols).unique()
    named = list(enumerate(columns))
    joined = s_single.select(
        *key_cols, *(nw.col(c).alias(f"{DIFF_PREFIX}s{i}") for i, c in named)
    ).join(
        t_single.select(*key_cols, *(nw.col(c).alias(f"{DIFF_PREFIX}t{i}") for i, c in named)),
        on=key_cols,
        how="inner",
    )
    differs = [
        ~((nw.col(f"{DIFF_PREFIX}s{i}") == nw.col(f"{DIFF_PREFIX}t{i}")).fill_null(False))
        & ~(nw.col(f"{DIFF_PREFIX}s{i}").is_null() & nw.col(f"{DIFF_PREFIX}t{i}").is_null())
        for i, _ in named
    ]
    if not named:  # only key columns to compare: every key match is a match
        return KeyedDiff(
            (nw.to_native(s_nulls), nw.to_native(t_nulls)),
            (nw.to_native(s_dupes), nw.to_native(t_dupes)),
            nw.to_native(s_single.join(t_keys, on=key_cols, how="anti")),
            nw.to_native(t_single.join(s_keys, on=key_cols, how="anti")),
            nw.to_native(joined.select(nw.len().alias("rows"), nw.len().alias("partial") * 0)),
            nw.to_native(joined.head(0)),
        )
    flagged = joined.with_columns(
        *(d.alias(f"{DIFF_PREFIX}d{i}") for (i, _), d in zip(named, differs, strict=True))
    )
    any_diff = nw.any_horizontal(
        *(nw.col(f"{DIFF_PREFIX}d{i}") for i, _ in named), ignore_nulls=True
    )
    stats = flagged.select(
        nw.len().alias("rows"),
        any_diff.cast(nw.Int64).sum().alias("partial"),
        *(
            nw.col(f"{DIFF_PREFIX}d{i}").cast(nw.Int64).sum().alias(f"{DIFF_PREFIX}d{i}")
            for i, _ in named
        ),
    )
    partial = flagged.filter(any_diff).select(
        *key_cols,
        *(
            c
            for i, _ in named
            for c in (f"{DIFF_PREFIX}s{i}", f"{DIFF_PREFIX}t{i}", f"{DIFF_PREFIX}d{i}")
        ),
    )
    return KeyedDiff(
        (nw.to_native(s_nulls), nw.to_native(t_nulls)),
        (nw.to_native(s_dupes), nw.to_native(t_dupes)),
        nw.to_native(s_single.join(t_keys, on=key_cols, how="anti")),
        nw.to_native(t_single.join(s_keys, on=key_cols, how="anti")),
        nw.to_native(stats),
        nw.to_native(partial),
    )


def first_rows(native: Any, keys: Sequence[str], n: int) -> Any:
    """The first `n` rows in `keys` order (nulls last), as a native frame of the same kind."""
    return nw.to_native(nw.from_native(native).sort(list(keys), nulls_last=True).head(n))
