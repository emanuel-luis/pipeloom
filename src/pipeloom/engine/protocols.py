"""Protocols that engines, catalogs, naming strategies and secret providers implement."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from pipeloom.engine.types import (
    DropResult,
    EngineCapabilities,
    ExpectationSpec,
    IntermediateRef,
    Namespace,
    QualityCounts,
    QuarantineMeta,
    ReadSpec,
    Relation,
    Schema,
    TargetRef,
    WriteConfig,
    WriteResult,
)
from pipeloom.platform import Identity

if TYPE_CHECKING:
    from pipeloom.runtime.context import RuntimeContext


@runtime_checkable
class Reader(Protocol):
    def read(self, spec: ReadSpec) -> Relation: ...


@runtime_checkable
class Materializer(Protocol):
    """One per write strategy."""

    strategy: str

    def materialize(
        self, rel: Relation, target: TargetRef, cfg: WriteConfig, token: str
    ) -> WriteResult:
        """Write `rel`. `token` is the idempotency key: repeating it must not write twice."""
        ...


@runtime_checkable
class EngineSession(Protocol):
    native: Any
    """Escape hatch to the engine's own session object."""

    def reader(self, fmt: str) -> Reader: ...

    def materializer(self, strategy: str) -> Materializer: ...

    def sql(self, query: str, inputs: Mapping[str, Relation]) -> Relation: ...

    def schema(self, rel: Relation) -> Schema: ...

    def count(self, rel: Relation) -> int: ...

    def filter_since(
        self, rel: Relation, column: str, lower: Any, *, inclusive: bool = True
    ) -> Relation:
        """Rows with `column >= lower` (`>` when not inclusive); null rows are dropped."""
        ...

    def relation(self, native: Any) -> Relation:
        """Check a model's return value and wrap it; raise TypeError for a foreign type."""
        ...

    def persist(self, rel: Relation) -> Relation:
        """An in-memory copy that later reads reuse, for results shared by several units."""
        ...

    def create_view(
        self, target: TargetRef, query: str, inputs: Mapping[str, ReadSpec]
    ) -> WriteResult:
        """Create or replace a catalog view over `inputs`, which `query` names by alias."""
        ...

    def write_intermediate(self, rel: Relation, ref: IntermediateRef, token: str) -> WriteResult:
        """Persist `rel` at `ref.location`, overwriting; repeating `token` must not write twice.
        Needs the `intermediate` materialization."""
        ...

    def max_value(self, rel: Relation, column: str) -> Any:
        """The maximum as a plain Python value (never numpy or pandas); None when empty."""
        ...

    def evaluate(self, rel: Relation, checks: Sequence[ExpectationSpec]) -> QualityCounts:
        """Raw counts and aggregate values; the core judges them. Needs `quality`."""
        ...

    def apply_drops(
        self, rel: Relation, checks: Sequence[ExpectationSpec], *, quarantine: QuarantineMeta | None
    ) -> DropResult:
        """Split `rel` by the drop checks. Needs `quality`."""
        ...

    def align(self, rel: Relation, schema: Schema) -> Relation:
        """Select in `schema` order, add missing columns as typed nulls, cast to the types."""
        ...

    def applied_token(self, target: TargetRef, token: str) -> WriteResult | None:
        """The stored result (with `skipped=True`) of a write that used `token`, else None.
        None also when the engine is not idempotent."""
        ...

    def unit_scope(self, unit_id: str) -> AbstractContextManager[None]:
        """Tags the work done in this thread with `unit_id`, so `cancel` can find it."""
        ...

    def is_transient(self, exc: BaseException) -> bool | None:
        """True for a retryable error, False for a permanent one, None for no opinion."""
        ...

    def cancel(self, unit_id: str) -> None:
        """Cooperative; a no-op for engines that cannot cancel."""
        ...

    def from_rows(self, rows: Sequence[Mapping[str, Any]], schema: Schema) -> Relation:
        """A relation holding `rows`, typed by `schema`. Values are already plain Python values of
        the logical types (aware UTC datetimes for `timestamp[..., UTC]`). Plugin API 0.5, used by
        unit tests (ADR-0045); an engine without it gets PLX115 when a unit test runs."""
        ...

    def to_rows(self, rel: Relation) -> list[dict[str, Any]]:
        """The rows of `rel` as plain Python values (never numpy, pandas or engine types); null is
        None and timestamps with a time zone are aware UTC. Plugin API 0.5 (ADR-0045)."""
        ...

    def orphans(self, rel: Relation, column: str, parent: Relation, field: str) -> int:
        """Rows of `rel` whose non-null `column` (NaN is null) matches no `field` value of
        `parent`; parent nulls never match. Plugin API 0.5, used by relationships data tests
        (ADR-0045)."""
        ...


@runtime_checkable
class SupportsFilterBetween(Protocol):
    """Optional session member, plugin API (1, 1) (ADR-0054). Reach it through
    `filter_between`, which falls back to a Narwhals filter."""

    def filter_between(self, rel: Relation, column: str, start: Any, end: Any) -> Relation:
        """Rows with `start <= column < end`; null rows are dropped. The bounds are values of
        the column's type."""
        ...


def filter_between(
    session: EngineSession, rel: Relation, column: str, start: Any, end: Any
) -> Relation:
    """The session's own `filter_between`, else the portable filter (Narwhals frames)."""
    if isinstance(session, SupportsFilterBetween):
        return session.filter_between(rel, column, start, end)
    from pipeloom.engine import portable  # narwhals loads only when a run needs it

    native = portable.filter_between(rel.native, column, start, end)
    return Relation(native, rel.engine, rel.lazy)


@runtime_checkable
class SupportsNullCursor(Protocol):
    """Optional session members, plugin API (1, 1) (ADR-0027 amendment 1.3). Reach them through
    `count_nulls` and `filter_cursor`, which fall back to Narwhals."""

    def count_nulls(self, rel: Relation, column: str) -> int:
        """Rows whose `column` is null."""
        ...

    def filter_cursor(
        self,
        rel: Relation,
        column: str,
        lower: Any,
        *,
        inclusive: bool = True,
        keep_nulls: bool = False,
    ) -> Relation:
        """`filter_since`, but null rows are kept when `keep_nulls`. `lower` None means no bound:
        only the nulls are decided."""
        ...


def count_nulls(session: EngineSession, rel: Relation, column: str) -> int:
    """The session's own `count_nulls`, else the portable count (Narwhals frames)."""
    if isinstance(session, SupportsNullCursor):
        return session.count_nulls(rel, column)
    from pipeloom.engine import portable  # narwhals loads only when a run needs it

    return portable.count_nulls(rel.native, column)


def filter_cursor(
    session: EngineSession,
    rel: Relation,
    column: str,
    lower: Any,
    *,
    inclusive: bool = True,
    keep_nulls: bool = False,
) -> Relation:
    """The session's own `filter_cursor`, else the portable filter (Narwhals frames)."""
    if isinstance(session, SupportsNullCursor):
        return session.filter_cursor(rel, column, lower, inclusive=inclusive, keep_nulls=keep_nulls)
    from pipeloom.engine import portable

    native = portable.filter_cursor(
        rel.native, column, lower, inclusive=inclusive, keep_nulls=keep_nulls
    )
    return Relation(native, rel.engine, rel.lazy)


@runtime_checkable
class SupportsSparkHandle(Protocol):
    """Optional session member, plugin API (1, 2) (ADR-0069). Reach it through `spark_handle`."""

    def spark_handle(
        self, resolve: Callable[[str], ReadSpec | None], read: Callable[[str], Relation]
    ) -> Any:
        """The object a model gets as `ctx.spark`: a thin wrapper around the native session.
        `resolve(name)` gives the `ReadSpec` of the input a table name resolves to, None to
        pass the name through, or raises for a name of the project that is not an input.
        `read(name)` gives that input's relation, unfiltered, through the runner's read path."""
        ...


def spark_handle(
    session: EngineSession,
    resolve: Callable[[str], ReadSpec | None],
    read: Callable[[str], Relation],
) -> Any:
    """The session's `ctx.spark` handle, or None when the session has no Spark session."""
    if isinstance(session, SupportsSparkHandle):
        return session.spark_handle(resolve, read)
    return None


@runtime_checkable
class Engine(Protocol):
    name: str
    version: str
    capabilities: EngineCapabilities

    def session(
        self, ctx: RuntimeContext, *, catalog: Catalog
    ) -> AbstractContextManager[EngineSession]:
        """Open a session, one per invocation; it must be thread-safe. Cleanup is guaranteed
        when the context exits."""
        ...


@runtime_checkable
class Catalog(Protocol):
    def exists(self, target: TargetRef) -> bool: ...

    def ensure_namespace(self, ns: Namespace) -> None:
        """Idempotent."""
        ...

    def table_schema(self, target: TargetRef) -> Schema | None: ...


@runtime_checkable
class VersionedCatalog(Protocol):
    """Optional catalog member, plugin API (1, 3) (ADR-0058). `build --skip-unchanged` reads it.

    `data_version` is an opaque string that changes whenever the target's data changes (a Delta
    table version, a commit id, a content hash), and None when the target is missing or the
    catalog cannot tell. A catalog without this method is valid: units that depend on it
    always run.
    """

    def data_version(self, target: TargetRef) -> str | None: ...


@runtime_checkable
class SecretProvider(Protocol):
    def resolve(self, path: str) -> str: ...


@runtime_checkable
class NamingStrategy(Protocol):
    def relation(self, name: str, schema: str | None, identity: Identity) -> TargetRef:
        """The physical relation for a model. `schema` is the model's own, if it sets one."""
        ...
