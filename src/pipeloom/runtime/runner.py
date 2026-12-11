"""Run one execution unit: bind inputs, run the body, write the result, record the attempt."""

from __future__ import annotations

import asyncio
import inspect
import json
import threading
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path, PurePath
from typing import Any, Literal, NoReturn

from pipeloom.artifacts.io import write_json_once
from pipeloom.artifacts.layout import RunPaths
from pipeloom.artifacts.results import listed, result_row, schema_hash
from pipeloom.config.models import DataTestConfig
from pipeloom.config.partitions import PartitionSpec
from pipeloom.config.resolve import model_id, source_id
from pipeloom.diagnostics import JsonValue, Location
from pipeloom.diagnostics.codes import DOCS_BASE_URL
from pipeloom.discovery.loader import ModuleLoader
from pipeloom.engine import portable
from pipeloom.engine.errors import WriteKeyError, WriteRefusedError
from pipeloom.engine.protocols import (
    Catalog,
    Engine,
    EngineSession,
    count_nulls,
    filter_between,
    filter_cursor,
    spark_handle,
)
from pipeloom.engine.types import (
    ROW_CHECKS,
    SCD2_COLUMNS,
    Column,
    DeleteSpec,
    ExpectationSpec,
    IntermediateRef,
    QualityCounts,
    QuarantineMeta,
    ReadSpec,
    Relation,
    ReplaceRange,
    Schema,
    TargetRef,
    WriteConfig,
    WriteResult,
)
from pipeloom.events.bus import EventBus
from pipeloom.events.model import (
    ModelInputRead,
    ModelLog,
    ModelQualityEvaluated,
    ModelSchemaChanged,
    ModelWritten,
    StateWatermarkCommitted,
    UnitFailed,
    UnitSkipped,
    UnitStarted,
    UnitSucceeded,
)
from pipeloom.plan.identity import input_assets
from pipeloom.plan.model import Plan, PlanNode, PlanSource, PythonBody, default_strategy
from pipeloom.platform import is_absolute_location
from pipeloom.quality import (
    QualityReport,
    build_data_specs,
    build_specs,
    check_columns,
    judge,
    quarantine_target,
    quarantine_token,
)
from pipeloom.quality.history import comparable_values
from pipeloom.quality.reconcile import compare, groups_from_rows
from pipeloom.runtime import incremental, intervals, partitions
from pipeloom.runtime.context import ModelContext, RuntimeContext
from pipeloom.runtime.control import CancelToken, Reason, UnitInterrupted, interrupt_error
from pipeloom.runtime.errors import ErrorInfo, Phase, build_error, full_traceback
from pipeloom.runtime.executors import UnitCompletion, UnitHandle
from pipeloom.runtime.fingerprint import Fingerprints
from pipeloom.runtime.incremental import IncrementalError, IncrementalState, WatermarkConflict
from pipeloom.runtime.intervals import IntervalError, Window
from pipeloom.runtime.memo import EphemeralMemo
from pipeloom.runtime.reads import UndeclaredReadError, reader, spark_alias
from pipeloom.runtime.retry import NO_POLICY, UnitPolicy
from pipeloom.runtime.schema_policy import (
    ContractViolation,
    SchemaRejected,
    changes_json,
    check_contract,
    contract_for,
    resolve_columns,
    strip_scd2,
)
from pipeloom.runtime.sql import (
    SqlUnsupportedError,
    ViewInput,
    ViewModeError,
    ViewQuery,
    sql_runner,
    translate,
)
from pipeloom.secrets.redaction import Redactor
from pipeloom.state.types import StateKey, StateStore, UnitRecord

DEFAULT_SCHEMA = "main"


@dataclass(frozen=True)
class ModelResult:
    """What a unit reports to the scheduler: its results row and, on failure, why."""

    unit_id: str
    status: Literal["succeeded", "failed", "timed_out", "cancelled", "skipped"]
    attempt: int
    row: Mapping[str, Any]
    error: ErrorInfo | None = None


class _Fail(Exception):
    """A phase of a unit failed with `cause`; it becomes the unit's `ErrorInfo`."""

    def __init__(
        self, code: str, phase: Phase, cause: BaseException, message: str, hint: str | None
    ) -> None:
        super().__init__(message)
        self.code, self.phase, self.cause, self.message, self.hint = (
            code,
            phase,
            cause,
            message,
            hint,
        )


class _Skip(Exception):
    """The unit settles as skipped, which does not fail the run (ADR-0071)."""

    def __init__(self, reason: str, message: str, upstream: str | None = None) -> None:
        super().__init__(message)
        self.reason, self.message, self.upstream = reason, message, upstream


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _target_ref(dotted: str) -> TargetRef:
    parts = dotted.split(".")
    if len(parts) == 1:
        return TargetRef(None, DEFAULT_SCHEMA, parts[0])
    if len(parts) == 2:
        return TargetRef(None, parts[0], parts[1])
    return TargetRef(parts[0], parts[1], ".".join(parts[2:]))


def source_read_spec(source: PlanSource, project_dir: Path) -> ReadSpec:
    """How the engine reads a source: its table, or its location joined to the project dir."""
    options: dict[str, JsonValue] = dict(source.options)
    if source.table is not None:
        return ReadSpec("table", table=_target_ref(source.table), options=options)
    location = source.location or ""
    if not is_absolute_location(location):
        location = (project_dir / location).as_posix()
    return ReadSpec(source.format or "", location=location, options=options)


@dataclass
class _Inc:
    """The incremental input of one attempt and what was resolved for it."""

    alias: str
    column: str
    state: IncrementalState | None = None
    batch: Relation | None = None
    """The filtered input: the rows this attempt processes."""
    window: Window | None = None
    """An interval model: the window this input is filtered to (ADR-0054)."""
    nulls_excluded: int | None = None
    """on_cursor_value_missing: exclude: the input rows dropped for a null cursor."""


@dataclass
class _QualitySum:
    """The quality fields of an interval unit's row, summed over its windows."""

    dropped: int | None = None
    quarantined: int | None = None
    results: dict[tuple[Any, Any], dict[str, Any]] | None = None

    def add(self, row: Mapping[str, Any]) -> None:
        """Fold in the fields one window left in `row`."""
        if row["rows_dropped"] is not None:
            self.dropped = (self.dropped or 0) + row["rows_dropped"]
        if row["rows_quarantined"] is not None:
            self.quarantined = (self.quarantined or 0) + row["rows_quarantined"]
        results = self.results if self.results is not None else {}
        for e in row["expectations"]:
            seen = results.get((e["name"], e.get("scope")))
            if seen is None:
                results[(e["name"], e.get("scope"))] = dict(e)
                continue
            for count in ("passed", "failed"):
                if seen[count] is not None and e[count] is not None:
                    seen[count] += e[count]
                else:
                    seen[count] = None
            seen["value"] = e["value"]  # an aggregate's value is the last window's
        self.results = results

    def store(self, row: dict[str, Any]) -> None:
        if self.results is not None:
            row.update(
                expectations=list(self.results.values()),
                rows_dropped=self.dropped,
                rows_quarantined=self.quarantined,
            )


def _scd2_target(existing: Schema | None, batch: Schema, full_refresh: bool) -> Schema | None:
    """The business columns of an scd2 target, for the schema policy. Raises `WriteKeyError`
    when the batch has a system column or an existing target lacks them."""
    system = {c.name for c in SCD2_COLUMNS}
    clash = sorted(system & {c.name for c in batch})
    if clash:
        raise WriteKeyError(f"the batch has scd2 system column(s) {', '.join(clash)}")
    if existing is None:
        return None
    if full_refresh:  # the history is dropped; the policy still sees business columns only
        return strip_scd2(existing)
    missing = sorted(system - {c.name for c in existing})
    if missing:
        raise WriteKeyError(
            f"the target has no scd2 column(s) {', '.join(missing)}; run with --full-refresh"
        )
    return strip_scd2(existing)


def _commit_meta(row: Mapping[str, Any], meta: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
    """What a write stores with its token: the watermark and the outcome a replay reports."""
    return {
        **meta,
        "schema_hash": row["schema_hash"],
        "schema_changes": row["schema_changes"],
        "expectations": row["expectations"],
        "rows_dropped": row["rows_dropped"],
        "rows_quarantined": row["rows_quarantined"],
        "warnings": list(row["warnings"]),
    }


async def _await(awaitable: Awaitable[Any]) -> Any:
    return await awaitable


def call_model(fn: Callable[..., Any], ctx: ModelContext, args: Mapping[str, Any]) -> Any:
    """Call a model function the way `pipeloom run` does (see `ModelRunner._call`)."""
    params = inspect.signature(fn).parameters
    kinds = inspect.Parameter
    first = next(iter(params.values()), None)
    positional = (
        first is not None
        and first.name == "ctx"
        and first.kind in (kinds.POSITIONAL_ONLY, kinds.POSITIONAL_OR_KEYWORD)
    )
    if positional or any(p.kind is kinds.VAR_POSITIONAL for p in params.values()):
        out = fn(ctx, **args)
    elif "ctx" in params:
        out = fn(**{"ctx": ctx, **args})
    else:
        out = fn(**args)
    return asyncio.run(_await(out)) if inspect.isawaitable(out) else out


class ModelRunner:
    """Runs units for the thread executor: `run_unit` is its `run_unit` callable.

    One runner, one engine session and one state store serve every thread of an invocation.
    """

    def __init__(
        self,
        *,
        plan: Plan,
        engine: Engine,
        session: EngineSession,
        catalog: Catalog,
        state: StateStore,
        bus: EventBus,
        paths: RunPaths,
        rt: RuntimeContext,
        loader: ModuleLoader,
        memo: EphemeralMemo | None,
        executor_name: str,
        policies: Mapping[str, UnitPolicy] | None = None,
        redactor: Redactor | None = None,
        deferred: Mapping[str, TargetRef] | None = None,
        data_tests: bool = False,
        skip_unchanged: bool = False,
    ) -> None:
        self._run_data_tests = data_tests
        self._deferred = deferred or {}
        self._redactor = redactor or Redactor()
        self._plan = plan
        self._engine = engine
        self._session = session
        self._catalog = catalog
        self._state = state
        self._bus = bus
        self._paths = paths
        self._rt = rt
        self._loader = loader
        self._memo = memo
        self._executor = executor_name
        self._policies = policies or {}
        self._tls = threading.local()
        self._rows: dict[UnitHandle, tuple[dict[str, Any], datetime]] = {}
        self._first: dict[str, int] = {}
        self._skip_unchanged = skip_unchanged
        # Built for every run: a plain run must invalidate the stamps of the units it rewrites.
        self._fps: Fingerprints | None = Fingerprints(
            plan=plan,
            catalog=catalog,
            state=state,
            project=rt.project,
            target=rt.target,
            project_dir=rt.project_dir,
            vars=json.loads(json.dumps(dict(rt.vars), default=str)),
            engine=f"{engine.name} {engine.version}",
            run_id=rt.run_id,
            now=rt.clock.now,
            to_ref=_target_ref,
            deferred=frozenset(self._deferred),
            python_paths=plan.metadata.python_paths,
            data_tests=data_tests,
        )

    # -- the unit ---------------------------------------------------------------------------

    def attempt_number(self, unit_id: str) -> int:
        """The attempt number the next submit of `unit_id` writes."""
        return self._paths.next_attempt(unit_id)

    def _check(self) -> None:
        """A cancellation checkpoint: raises `UnitInterrupted` once this attempt was stopped."""
        token: CancelToken | None = getattr(self._tls, "token", None)
        if token is not None:
            token.check()

    def _stopped(self) -> bool:
        token: CancelToken | None = getattr(self._tls, "token", None)
        return token is not None and token.is_set()

    def run_unit(self, handle: UnitHandle, queued_at: float, token: CancelToken) -> UnitCompletion:
        self._tls.token = token
        unit_id = handle.unit_id
        rt = self._rt
        unit = self._plan.units[unit_id]
        node = self._plan.nodes[unit.nodes[-1]]
        started = rt.clock.now()
        t0 = rt.clock.monotonic()
        attempt = handle.attempt
        first = self._first.setdefault(unit_id, attempt)
        wait_ms = max(0, int((t0 - queued_at) * 1000))
        self._bus.emit(
            UnitStarted(
                materialization=node.materialized, executor=self._executor, queue_wait_ms=wait_ms
            ),
            unit_id=unit_id,
            model=node.name,
            attempt=attempt,
        )
        strategy = self._strategy(node)
        row = result_row(
            unique_id=node.unique_id,
            unit_id=unit_id,
            ephemeral_inlined=[self._plan.nodes[u].name for u in unit.nodes[:-1]],
            materialization=node.materialized,
            strategy=strategy,
            relation_name=self._relation_name(node),
            attempt=attempt,
            started_at=_iso(started),
            queue_wait_ms=wait_ms,
            full_refresh=rt.full_refresh,
            engine=self._engine.name,
            engine_version=self._engine.version,
            executor=self._executor,
            idempotency_token=None
            if strategy is None and node.materialized != "intermediate"
            else f"{rt.run_id}:{node.name}",
            retries_used=attempt - first,
            orchestrator_ids=dict(rt.identity.orchestrator_ids),
        )
        self._rows[handle] = (row, started)
        error: ErrorInfo | None = None
        trace: str | None = None
        interrupted: Reason | None = None
        skip: _Skip | None = None
        try:
            # One scope from the first read to the end of the write: engines that run lazily
            # (Spark) do their work at the write, and cancel must find it.
            with self._session.unit_scope(unit_id):
                self._execute(unit_id, node, strategy, attempt, started, row)
        except UnitInterrupted as stop:
            interrupted = stop.reason
        except _Fail as fail:
            error = build_error(
                fail.code,
                fail.cause,
                phase=fail.phase,
                message=fail.message,
                hint=fail.hint,
                project_dir=rt.project_dir,
                fallback=Location(node.file, node.line),
                session=self._session,
            )
            trace = full_traceback(fail.cause, rt.project_dir)
        except _Skip as settled:
            skip = settled
        except Exception as exc:  # noqa: BLE001 - a bug in the runner still ends the unit cleanly
            error = self._unexpected(exc, node)
            trace = full_traceback(exc, rt.project_dir)
        finally:
            if self._memo is not None:
                self._memo.release(unit_id)
        if interrupted is None and error is not None and token.is_set():
            interrupted = token.reason  # the failure is what the stop looked like to the engine
        status: Literal["succeeded", "failed", "timed_out", "cancelled", "skipped"] = (
            "failed" if error else "skipped" if skip else "succeeded"
        )
        if interrupted is None and not token.finish():
            interrupted = token.final_reason or "timeout"  # the scheduler won the race
        if interrupted is not None:
            error = interrupt_error(interrupted, unit_id, attempt, self._policy(unit_id).timeout)
            status = "timed_out" if interrupted == "timeout" else "cancelled"
        # Resolved secrets must not reach attempt files, the state store or run results.
        if error is not None:
            error = ErrorInfo.model_validate(self._redactor.scrub(error.model_dump(mode="json")))
        trace = self._redactor.scrub(trace)
        ended = rt.clock.now()
        duration_ms = max(0, int((rt.clock.monotonic() - t0) * 1000))
        self._rows.pop(handle, None)
        if skip is not None and status == "skipped":
            row["skip_reason"] = skip.reason
            if skip.reason != "up_to_date":  # a normal outcome, not a warning (ADR-0058)
                row["warnings"].append(f"{skip.reason}: {skip.message}")
        row.update(
            status=status,
            ended_at=_iso(ended),
            duration_ms=duration_ms,
            error=None if error is None else error.model_dump(mode="json"),
        )
        row.update(self._redactor.scrub(dict(row)))
        try:
            if not write_json_once(self._paths.attempt(unit_id, attempt), row):
                # The scheduler gave up on this attempt first; its file stands.
                self._bus.emit(
                    ModelLog(message=f"late result discarded: {status}", level="debug"),
                    unit_id=unit_id,
                    model=node.name,
                    attempt=attempt,
                )
                return UnitCompletion(
                    handle, status, attempt, None if error is None else error.category, None
                )
            self._state.record_unit(
                UnitRecord(
                    rt.run_id, unit_id, attempt, status, rt.invocation_id, started, ended, dict(row)
                )
            )
        except Exception as exc:
            self._bus.emit(
                UnitFailed(
                    error=self._unexpected(exc, node),
                    duration_ms=duration_ms,
                    traceback=full_traceback(exc, rt.project_dir),
                ),
                unit_id=unit_id,
                model=node.name,
                attempt=attempt,
            )
            raise
        if interrupted is not None:
            pass  # the scheduler emits unit.timed_out and unit.cancelled
        elif skip is not None:
            self._bus.emit(
                UnitSkipped(
                    reason=skip.reason,
                    upstream=skip.upstream,
                    partition_keys=row.get("held_back"),
                ),
                unit_id=unit_id,
                model=node.name,
                attempt=attempt,
            )
        elif error is None:
            self._bus.emit(
                UnitSucceeded(
                    materialization=node.materialized,
                    strategy=strategy,
                    relation=row["relation_name"],
                    rows_written=row["rows_written"],
                    rows_inserted=row["rows_inserted"],
                    bytes_written=row["bytes_written"],
                    duration_ms=duration_ms,
                    partition_keys=row.get("partition_keys"),
                    outcome=row.get("outcome"),
                ),
                unit_id=unit_id,
                model=node.name,
                attempt=attempt,
            )
        else:
            self._bus.emit(
                UnitFailed(
                    error=error,
                    duration_ms=duration_ms,
                    traceback=trace,
                    partition_keys=row.get("partition_keys"),
                ),
                unit_id=unit_id,
                model=node.name,
                attempt=attempt,
            )
        return UnitCompletion(
            handle,
            status,
            attempt,
            None if error is None else error.category,
            ModelResult(unit_id, status, attempt, row, error),
        )

    def _policy(self, unit_id: str) -> UnitPolicy:
        return self._policies.get(unit_id, NO_POLICY)

    def record_interrupt(self, handle: UnitHandle, reason: Reason) -> None:
        """Write the attempt file of an attempt the scheduler gave up on, whose thread may never
        return. The first terminal file wins, so a later result of the thread is discarded."""
        live = self._rows.get(handle)
        if live is None:
            return
        row, started = live
        unit_id, attempt = handle.unit_id, handle.attempt
        error = interrupt_error(reason, unit_id, attempt, self._policy(unit_id).timeout)
        ended = self._rt.clock.now()
        final = dict(row)
        final.update(
            status="timed_out" if reason == "timeout" else "cancelled",
            ended_at=_iso(ended),
            duration_ms=max(0, int((ended - started).total_seconds() * 1000)),
            error=error.model_dump(mode="json"),
        )
        if write_json_once(self._paths.attempt(unit_id, attempt), final):
            self._state.record_unit(
                UnitRecord(
                    self._rt.run_id,
                    unit_id,
                    attempt,
                    str(final["status"]),
                    self._rt.invocation_id,
                    started,
                    ended,
                    final,
                )
            )

    def _unexpected(self, exc: Exception, node: PlanNode) -> ErrorInfo:
        return build_error(
            "PLX101",
            exc,
            phase="body",
            message=f"unexpected error while running model '{node.name}'",
            hint="this is probably a pipeloom bug; report it with the traceback",
            project_dir=self._rt.project_dir,
            fallback=Location(node.file, node.line),
        )

    def _strategy(self, node: PlanNode) -> str | None:
        """Read from the plan: it stores the effective strategy. Only tables use one."""
        if node.materialized not in ("table", "incremental") or node.relation is None:
            return None
        strategy = node.config.write.strategy or default_strategy(node.materialized)
        # A full refresh rebuilds the table instead of adding to it. A first build keeps its
        # strategy: into an absent table it writes the same rows, and merge still checks the keys.
        keeps = strategy in ("append", "merge", "replace_partitions")
        return "overwrite" if self._rt.full_refresh and keeps else strategy

    def _location(self, model: str) -> str:
        """Where this run keeps the persisted result of an `intermediate` model."""
        return f"{self._rt.artifacts_root}/runs/{self._rt.run_id}/intermediate/{model}"

    def _shown(self, location: str) -> str:
        """The location for artifacts, events and messages: relative to the project when under it."""
        try:
            return PurePath(location).relative_to(self._rt.project_dir).as_posix()
        except ValueError:
            return location

    def _relation_name(self, node: PlanNode) -> str | None:
        if node.materialized == "intermediate":
            return self._shown(self._location(node.name))
        return None if node.relation is None else node.relation.relation_name

    def _read_spec(self, upstream: PlanNode) -> ReadSpec:
        if upstream.materialized == "intermediate":
            return ReadSpec("intermediate", location=self._location(upstream.name))
        if upstream.unique_id in self._deferred:  # --defer: the reference's relation
            return ReadSpec("table", table=self._deferred[upstream.unique_id])
        return ReadSpec("table", table=upstream.relation)

    def _execute_intermediate(
        self,
        unit_id: str,
        node: PlanNode,
        attempt: int,
        started: datetime,
        row: dict[str, Any],
    ) -> WriteResult:
        assert node.relation is not None
        rows_read: dict[str, int | None] = {}
        rel = self._compute(node, unit_id, attempt, started, {}, rows_read)
        row["rows_read"] = rows_read
        rel, before_write, finish = self._quality(node, node.relation, unit_id, rel, row)
        ref = IntermediateRef(
            self._rt.run_id, node.name, self._location(node.name), self._rt.run_started_at
        )
        t0 = self._rt.clock.monotonic()
        try:
            self._check()
            rel = self._contract(node, rel)
            if before_write is not None:
                before_write()
                self._check()
            result = self._session.write_intermediate(
                rel, ref, token=f"{self._rt.run_id}:{node.name}"
            )
        except _Fail:
            raise
        except WriteRefusedError as exc:
            self._fail(
                "PLM207",
                "write",
                exc,
                f"write refused for intermediate '{node.name}': a later transaction version exists",
                "another run wrote this model later, or a host clock is behind",
            )
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            self._fail(
                "PLM201",
                "write",
                exc,
                f"cannot write intermediate '{node.name}' to '{self._shown(ref.location)}'",
                "check that the artifacts root can be written, then run again",
            )
        finally:
            if finish is not None:
                finish()
        self._bus.emit(
            ModelWritten(
                relation=self._shown(ref.location),
                materialization="intermediate",
                strategy=None,
                rows_written=result.rows_written,
                rows_inserted=result.rows_inserted,
                bytes_written=result.bytes_written,
                duration_ms=max(0, int((self._rt.clock.monotonic() - t0) * 1000)),
                skipped=result.skipped,
            ),
            unit_id=node.name,
            model=node.name,
        )
        return result

    def _execute(
        self,
        unit_id: str,
        node: PlanNode,
        strategy: str | None,
        attempt: int,
        started: datetime,
        row: dict[str, Any],
    ) -> None:
        fps = self._fps
        if fps is None or not self._skip_unchanged:
            if fps is not None:
                fps.mark_dirty(unit_id)  # the table changes: an old stamp no longer describes it
            self._execute_node(unit_id, node, strategy, attempt, started, row)
            return
        fingerprint = self._decide(fps, unit_id, node, attempt)  # raises _Skip when unchanged
        fps.mark_dirty(unit_id)
        self._execute_node(unit_id, node, strategy, attempt, started, row)
        if fingerprint is not None:
            fps.remember(unit_id, fingerprint, self._run_data_tests or not node.data_tests)

    def _decide(self, fps: Fingerprints, unit_id: str, node: PlanNode, attempt: int) -> str | None:
        """`build --skip-unchanged` (ADR-0058): raise _Skip(up_to_date), or return the
        fingerprint to remember (None when the unit cannot be fingerprinted)."""
        rt = self._rt
        cfg = node.config.incremental
        fingerprint: str | None = None
        if rt.full_refresh:
            reason = "full refresh"
        elif rt.backfill is not None or (cfg is not None and cfg.interval is not None):
            reason = "interval models and backfills always run"
        else:
            fingerprint, why = fps.compute(unit_id)
            stamp = fps.stored(unit_id)
            exists, own = fps.own_version(unit_id)
            if fingerprint is None:
                reason = why or "no fingerprint"
            elif stamp is None:
                reason = "no earlier fingerprint"
            elif not exists:
                reason = "its target is missing"
            elif own is None:
                reason = "its table reports no data version"
            elif self._run_data_tests and node.data_tests and not stamp.tested:
                reason = "its data tests have not run"
            elif stamp.fingerprint != fingerprint:
                reason = "code, config or an input changed"
            elif stamp.own != own:
                reason = "its target changed since the last write"
            else:
                raise _Skip("up_to_date", "code, config and inputs are unchanged")
        self._bus.emit(
            ModelLog(message=f"skip-unchanged: runs because {reason}", level="info"),
            unit_id=unit_id,
            model=node.name,
            attempt=attempt,
        )
        return fingerprint

    def _execute_node(
        self,
        unit_id: str,
        node: PlanNode,
        strategy: str | None,
        attempt: int,
        started: datetime,
        row: dict[str, Any],
    ) -> None:
        self._check()
        target = node.relation
        if node.materialized == "view":
            assert target is not None
            view = self._python_view(node, unit_id, attempt, started)
            result = self._create_view(node, target, view)
        elif node.materialized == "intermediate":
            result = self._execute_intermediate(unit_id, node, attempt, started, row)
        elif node.materialized in ("table", "incremental") and strategy is not None:
            assert target is not None
            inc_cfg = node.config.incremental
            if node.materialized == "incremental" and inc_cfg and inc_cfg.interval is not None:
                self._execute_intervals(unit_id, node, target, attempt, started, row)
                return
            token = f"{self._rt.run_id}:{node.name}"
            # Step 1: a token already applied means a finished write; skip everything but the
            # watermark, which the write stored with the token.
            replay = self._replayed(target, token)
            if replay is not None:
                self._written(node, target, strategy, replay, self._rt.clock.monotonic())
                self._fill(row, replay)
                self._finish_replay(node, replay, row)
                self._data_tests(unit_id, node, attempt, row)  # a replay tests again
                return
            rows_read: dict[str, int | None] = {}
            local: dict[str, Relation] = {}
            cfg = node.config.incremental
            inc = (
                _Inc(cfg.input, cfg.column)
                if node.materialized == "incremental" and cfg is not None and cfg.column
                else None
            )
            rel = self._compute(node, unit_id, attempt, started, local, rows_read, inc)
            row["rows_read"] = rows_read
            if inc is not None and inc.nulls_excluded is not None:
                row["rows_null_cursor"] = inc.nulls_excluded
                if inc.nulls_excluded:
                    row["warnings"].append(f"null_cursor_excluded: {inc.nulls_excluded} rows")
            rel, before_write, finish = self._quality(node, target, unit_id, rel, row)
            # Step 9: the batch watermark, from the rows the body was given.
            meta: dict[str, JsonValue] = {}
            after: Any = None
            if inc is not None and inc.state is not None:
                batch_max = (
                    None if inc.batch is None else self._session.max_value(inc.batch, inc.column)
                )
                after = incremental.next_watermark(inc.state, batch_max)
                meta["watermark"] = incremental.to_meta(inc.state, after, inc.column)
                self._note_incremental(inc.state, after, row)
            try:
                rel = self._contract(node, rel)
                result = self._write(node, target, strategy, rel, row, meta, before_write)
            finally:
                if finish is not None:
                    finish()  # the event reports what was really quarantined
            self._fill(row, result)
            if inc is not None and inc.state is not None:
                self._commit_watermark(node, inc.state, after, inc.column)
            self._data_tests(unit_id, node, attempt, row)
            return
        else:  # L5 rejects the rest (PLC509) before a run starts
            raise ValueError(f"cannot run materialization '{node.materialized}'")
        self._fill(row, result)
        self._data_tests(unit_id, node, attempt, row)

    @staticmethod
    def _fill(row: dict[str, Any], result: WriteResult) -> None:
        row.update(
            rows_written=result.rows_written,
            rows_inserted=result.rows_inserted,
            rows_updated=result.rows_updated,
            rows_deleted=result.rows_deleted,
            bytes_written=result.bytes_written,
            target_version=result.target_version,
        )

    # -- interval models (ADR-0054) -----------------------------------------------------------

    def _interval_fail(self, node: PlanNode, exc: Exception, what: str) -> NoReturn:
        self._fail(
            "PLM209",
            "read",
            exc,
            f"cannot run the intervals of model '{node.name}': {what}",
            "check incremental.interval.event_time against the input and the output, and the "
            "state store",
        )

    def _execute_intervals(
        self,
        unit_id: str,
        node: PlanNode,
        target: TargetRef,
        attempt: int,
        started: datetime,
        row: dict[str, Any],
    ) -> None:
        """Run the windows first to last inside this one unit. Each window has its own token
        and ledger entry, so a failure leaves the earlier windows committed."""
        rt = self._rt
        cfg = node.config.incremental
        assert cfg is not None and cfg.interval is not None
        iv = cfg.interval
        now = intervals.to_utc(rt.run_started_at or rt.clock.now())
        key = self._key(node)
        bf = rt.backfill
        spec = iv.partition_spec()
        entries: list[dict[str, JsonValue]] = []
        row["intervals"] = entries
        try:
            lo, hi = bf.range_for(spec) if bf is not None else (now, now)
            if bf is not None and bf.partition_key is not None:
                # a key outside [begin, now) is a mistake of the caller, never an up-to-date unit
                begun = intervals.truncate(intervals.to_utc(iv.begin), iv.grain)
                if intervals.to_utc(lo) < begun:
                    raise IntervalError(
                        f"partition key '{bf.partition_key}' names a window before begin "
                        f"({iv.begin.isoformat()})"
                    )
                if intervals.to_utc(lo) >= now:
                    raise IntervalError(
                        f"partition key '{bf.partition_key}' names a window that has not "
                        f"started at the run's start ({now.isoformat()})"
                    )
            if bf is not None and bf.mark_done:  # the range as given, never rounded
                end = min(intervals.to_utc(hi), now)
                if intervals.to_utc(lo) < end:
                    intervals.record(self._state, key, lo, end, run_id=rt.run_id, clock=rt.clock)
                row["rows_written"] = 0
                return
            if bf is not None and bf.rerun == "all":  # restate: a killed run resumes as missing
                every = intervals.in_range(iv.begin, now, iv.grain, [], lo, hi)
                if every:
                    intervals.record(
                        self._state,
                        key,
                        every[0].start,
                        every[-1].end,
                        run_id=rt.run_id,
                        clock=rt.clock,
                        forget=True,
                    )
            ledger = intervals.load(self._state, key)
        except (IntervalError, ValueError) as exc:
            self._interval_fail(node, exc, str(exc))
        todo = (
            intervals.to_run(
                iv.begin, now, iv.grain, ledger, iv.lookback, full_refresh=rt.full_refresh
            )
            if bf is None
            else intervals.in_range(iv.begin, now, iv.grain, ledger, lo, hi)
        )
        row["is_incremental"] = bool(ledger) and not rt.full_refresh
        ready = self._gate(unit_id, node, todo, now, row, spec)
        through = {w.id: t for w, t in ready}
        todo = [w for w, _ in ready]
        totals: dict[str, int] = {}
        rows_read: dict[str, int | None] = {}
        row["rows_read"] = rows_read
        # A full refresh overwrites with its first window once per run. A retry of the run must
        # not overwrite again: an fs table keeps only its newest tokens, so the first window's
        # token can be gone while later windows are committed. Look for any of them, newest first.
        # ponytail: one token lookup per window on a first attempt; fine for runs of a few
        # hundred windows
        overwrite_first = rt.full_refresh and not any(
            self._replayed(target, f"{rt.run_id}:{node.name}:{w.id}") is not None
            for w in reversed(todo)
        )
        quality = _QualitySum()
        failed: list[tuple[str, _Fail]] = []
        try:
            for i, window in enumerate(todo):
                try:
                    self._interval_step(
                        unit_id,
                        node,
                        target,
                        attempt,
                        started,
                        row,
                        window,
                        i == 0 and overwrite_first,
                        entries,
                        totals,
                        quality,
                        through[window.id],
                        key,
                    )
                except _Fail as fail:
                    entries[-1]["failed"] = True
                    if bf is None or bf.on_failure == "stop":
                        raise
                    failed.append((window.id, fail))
        finally:
            quality.store(row)
        if failed:
            first = failed[0][1]
            ids = ", ".join(w for w, _ in failed)
            raise _Fail(
                first.code,
                first.phase,
                first.cause,
                f"{len(failed)} of {len(todo)} windows of model '{node.name}' failed: {ids}. "
                f"The first: {first.message}",
                first.hint,
            )
        if not todo:
            row["rows_written"] = 0
            if not row.get("held_back"):  # nothing was missing: still succeeded (ADR-0071)
                row["outcome"] = "up_to_date"
        self._data_tests(unit_id, node, attempt, row)

    def _gate(
        self,
        unit_id: str,
        node: PlanNode,
        todo: list[Window],
        now: datetime,
        row: dict[str, Any],
        spec: PartitionSpec,
    ) -> list[tuple[Window, datetime]]:
        """The completeness gate (ADR-0071), judged per window: a window is ready when every
        upstream interval model has processed it. Returns the ready windows, each with the time
        its data is complete up to. Held-back windows are listed in `held_back` and recorded
        nowhere, so a later run takes them. With no ready window the unit settles as skipped,
        upstream_incomplete."""
        plan = self._plan
        ups: list[partitions.Upstream] = []
        try:
            for uid in input_assets(plan, unit_id):
                up = plan.nodes.get(uid)
                cfg = None if up is None else up.config.incremental
                if up is None or cfg is None or cfg.interval is None:
                    continue
                if up.materialized != "incremental":
                    continue
                ups.append(
                    partitions.Upstream(
                        up.name,
                        cfg.interval.grain,
                        cfg.interval.begin,
                        intervals.load(self._state, self._key(up)),
                    )
                )
        except IntervalError as exc:
            self._interval_fail(node, exc, str(exc))
        ready: list[tuple[Window, datetime]] = []
        held: list[tuple[Window, partitions.Completeness]] = []
        for w in todo:
            c = partitions.completeness(w, now, ups)
            if c.satisfied:
                ready.append((w, c.through or min(w.end, now)))
            else:
                held.append((w, c))
        row["partition_keys"] = [spec.key(w.start) for w, _ in ready]
        if not held:
            return ready
        row["held_back"] = [spec.key(w.start) for w, _ in held]
        first = held[0][1]
        tail = "; move its begin or the upstream's" if first.unreachable else ""
        message = f"{len(held)} of {len(todo)} windows are not ready: {first.reason}{tail}"
        if self._rt.full_refresh:  # the table is rebuilt: the ledger must not claim these
            try:
                for w, _ in held:
                    intervals.record(
                        self._state,
                        self._key(node),
                        w.start,
                        w.end,
                        run_id=self._rt.run_id,
                        clock=self._rt.clock,
                        forget=True,
                    )
            except IntervalError as exc:
                self._interval_fail(node, exc, str(exc))
        if not ready:
            raise _Skip("upstream_incomplete", message, first.upstream)
        row["warnings"].append(f"upstream_incomplete: {message}")
        return ready

    def _interval_step(
        self,
        unit_id: str,
        node: PlanNode,
        target: TargetRef,
        attempt: int,
        started: datetime,
        row: dict[str, Any],
        window: Window,
        overwrite: bool,
        entries: list[dict[str, JsonValue]],
        totals: dict[str, int],
        quality: _QualitySum,
        through: datetime,
        key: StateKey,
    ) -> None:
        """One window: replay or run it, add its counts, then record it in the ledger."""
        rt = self._rt
        self._check()
        token = f"{rt.run_id}:{node.name}:{window.id}"
        inc = node.config.incremental
        assert inc is not None and inc.interval is not None
        entry: dict[str, JsonValue] = {
            "interval_id": window.id,
            "partition_key": inc.interval.partition_spec().key(window.start),
            "start": _iso(window.start),
            "end": _iso(window.end),
            "idempotency_token": token,
            "skipped": False,
            "rows_written": None,
        }
        entries.append(entry)
        result = self._replayed(target, token)
        if result is not None:
            self._written(node, target, "append", result, rt.clock.monotonic())
            entry["skipped"] = True
        else:
            row.update(expectations=[], rows_dropped=None, rows_quarantined=None)
            try:
                result = self._interval_window(
                    unit_id, node, target, attempt, started, row, window, token, overwrite
                )
            finally:  # a failing window's results are reported too
                quality.add(row)
        entry["rows_written"] = result.rows_written
        for name in ("rows_written", "rows_inserted", "rows_updated", "rows_deleted"):
            value = getattr(result, name)
            if value is not None:
                totals[name] = totals.get(name, 0) + value
        row.update(totals, target_version=result.target_version)
        try:  # the window is committed: never behind a cancel checkpoint
            intervals.record(
                self._state,
                key,
                window.start,
                through,
                run_id=rt.run_id,
                clock=rt.clock,
            )
        except IntervalError as exc:
            self._interval_fail(node, exc, f"{exc}; window {window.id} was written")

    def _interval_window(
        self,
        unit_id: str,
        node: PlanNode,
        target: TargetRef,
        attempt: int,
        started: datetime,
        row: dict[str, Any],
        window: Window,
        token: str,
        overwrite: bool,
    ) -> WriteResult:
        cfg = node.config.incremental
        assert cfg is not None and cfg.interval is not None
        column, grain = cfg.interval.event_time, cfg.interval.grain
        inc = _Inc(cfg.input, column, window=window)
        read: dict[str, int | None] = {}
        rel = self._compute(node, unit_id, attempt, started, {}, read, inc)
        total: dict[str, int | None] = row["rows_read"]
        for alias, n in read.items():
            total[alias] = None if n is None else (total.get(alias) or 0) + n
        rel, before_write, finish = self._quality(node, target, unit_id, rel, row, token=token)
        try:
            dtype = next((c.dtype for c in self._session.schema(rel) if c.name == column), None)
            if dtype is None:
                self._interval_fail(
                    node, KeyError(column), f"the output has no event_time column '{column}'"
                )
            try:
                start, end = intervals.bounds(dtype, column, window, grain)
            except IntervalError as exc:
                self._interval_fail(node, exc, str(exc))
            rel = self._contract(node, rel)
            return self._write(
                node,
                target,
                "overwrite" if overwrite else "append",
                rel,
                row,
                {"interval": window.id},
                before_write,
                token=token,
                replace_range=None if overwrite else ReplaceRange(column, start, end),
            )
        finally:
            if finish is not None:
                finish()

    def _window_input(self, node: PlanNode, rel: Relation, inc: _Inc, window: Window) -> Relation:
        cfg = node.config.incremental
        assert cfg is not None and cfg.interval is not None
        dtype = next((c.dtype for c in self._session.schema(rel) if c.name == inc.column), None)
        if dtype is None:
            self._interval_fail(
                node,
                KeyError(inc.column),
                f"event_time column '{inc.column}' is not in input '{inc.alias}'",
            )
        try:
            start, end = intervals.bounds(dtype, inc.column, window, cfg.interval.grain)
            rel = filter_between(self._session, rel, inc.column, start, end)
        except IntervalError as exc:
            self._interval_fail(node, exc, str(exc))
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            self._interval_fail(node, exc, f"cannot filter input '{inc.alias}' by '{inc.column}'")
        inc.batch = rel
        return rel

    # -- idempotency token and watermark ------------------------------------------------------

    def _replayed(self, target: TargetRef, token: str) -> WriteResult | None:
        if not self._engine.capabilities.idempotent_writes:
            return None
        return self._session.applied_token(target, token)

    def _finish_replay(self, node: PlanNode, replay: WriteResult, row: dict[str, Any]) -> None:
        """Rebuild the result row from the stored commit metadata and commit its watermark."""
        meta = replay.commit_meta
        row["schema_hash"] = meta.get("schema_hash")
        row["schema_changes"] = meta.get("schema_changes") or []
        stored_results = meta.get("expectations")
        row["expectations"] = [  # written before 0.9: every entry was a batch entry
            {"scope": "batch", **e} if isinstance(e, dict) else e
            for e in (stored_results if isinstance(stored_results, list) else [])
        ]
        row["rows_dropped"] = meta.get("rows_dropped")
        row["rows_quarantined"] = meta.get("rows_quarantined")
        warnings = meta.get("warnings")  # includes watermark_seeded
        row["warnings"] = list(warnings) if isinstance(warnings, list) else []
        stored = meta.get("watermark")
        if isinstance(stored, dict):
            st, after, column = incremental.from_meta(stored)
            self._note_incremental(st, after, row, warn=False)
            self._commit_watermark(node, st, after, column)

    def _key(self, node: PlanNode) -> StateKey:
        return StateKey(self._rt.project, self._rt.target, node.name)

    def _note_incremental(
        self, st: IncrementalState, after: Any, row: dict[str, Any], *, warn: bool = True
    ) -> None:
        row.update(
            is_incremental=st.is_incremental,
            watermark_before=incremental.encode(st.watermark),
            watermark_after=incremental.encode(after),
        )
        if st.seeded and warn:
            row["warnings"].append("watermark_seeded: target")

    def _commit_watermark(
        self, node: PlanNode, st: IncrementalState, after: Any, column: str
    ) -> None:
        """Step 11: the data is committed, so this never sits behind a cancel checkpoint."""
        rt = self._rt
        ok = incremental.commit(
            st, after, state=self._state, key=self._key(node), run_id=rt.run_id, clock=rt.clock
        )
        if not ok:
            message = f"the watermark of model '{node.name}' changed while the unit ran"
            self._fail(
                "PLM203",
                "write",
                WatermarkConflict(message),
                f"{message}; the data was already written",
                "another run on the same target is the likely cause; run again, "
                "or avoid --no-lock with concurrent runs",
            )
        if st.source == "state" and after is not None:
            self._bus.emit(
                StateWatermarkCommitted(
                    column=column,
                    dtype=st.dtype,
                    before=incremental.encode(st.watermark),
                    after=incremental.encode(after),
                    source=st.source,
                    seeded=st.seeded,
                ),
                unit_id=node.name,
                model=node.name,
            )

    # -- reading and the body -----------------------------------------------------------------

    def _compute(
        self,
        node: PlanNode,
        unit_id: str,
        attempt: int,
        started: datetime,
        local: dict[str, Relation],
        rows_read: dict[str, int | None] | None,
        inc: _Inc | None = None,
    ) -> Relation:
        """Read the node's inputs and run its body."""
        inputs: dict[str, Relation] = {}
        for alias, uid in node.inputs.items():
            inputs[alias] = self._input(alias, uid, node, unit_id, attempt, started, local)
            if inc is not None and alias == inc.alias:
                inputs[alias] = self._incremental_input(node, inputs[alias], inc, unit_id, attempt)
            if rows_read is not None:
                rows_read[alias] = (
                    None if inputs[alias].lazy else self._session.count(inputs[alias])
                )
        api = node.config.frame_api

        run_sql = sql_runner(
            self._session,
            inputs,
            node_dialect=node.config.sql_dialect,
            engine_dialect=self._engine.capabilities.sql_dialect,
            api=api,
        )
        ctx = self._context(
            node, unit_id, attempt, started, None if inc is None else inc.state, run_sql
        )
        if inc is not None and inc.window is not None:
            ctx = replace(ctx, is_incremental=True, interval=(inc.window.start, inc.window.end))
        framed: dict[str, Any] = {}

        def frame(alias: str) -> Any:
            """Repeated reads of one alias return the same frame."""
            if alias not in framed:
                framed[alias] = portable.to_frame_api(inputs[alias].native, api)
            return framed[alias]

        def unfiltered(alias: str) -> Relation:
            if inc is not None and alias == inc.alias:
                uid = node.inputs[alias]
                return self._input(alias, uid, node, unit_id, attempt, started, local)
            return inputs[alias]

        ctx = replace(
            ctx,
            _read=reader(frame, node.inputs, self._rt.project),
            _spark=self._spark_for(node, unfiltered),
        )
        reads = set(node.reads or ())
        failed = f"model '{node.name}' raised"
        try:
            out = self._call(node.body, ctx, {a: frame(a) for a in inputs if a not in reads})
        except UndeclaredReadError as exc:
            self._fail(
                "PLX123",
                "body",
                exc,
                f"model '{node.name}': {exc}",
                "read inputs with literal names in the model function, so compile finds them",
            )
        except SqlUnsupportedError as exc:
            self._fail(
                "PLX101",
                "body",
                exc,
                f"model '{node.name}' called ctx.sql, but engine '{self._engine.name}' has no SQL",
                "write the model with frames, or choose an engine with SQL",
            )
        except Exception as exc:  # noqa: BLE001 - the body is user code
            if portable.is_order_error(exc):
                self._fail(
                    "PLX122",
                    "body",
                    exc,
                    f"model '{node.name}' needs a row order a lazy frame does not have",
                    "add .over(order_by=...) to the expression, or sort first; see "
                    f"{DOCS_BASE_URL}guide/portable-models/",
                )
            self._fail("PLX101", "body", exc, failed)
        self._check()
        try:
            return self._session.relation(portable.from_frame_api(out))
        except TypeError as exc:
            self._fail(
                "PLX101",
                "body",
                exc,
                f"model '{node.name}' returned a value its engine cannot use",
                f"return the native frame of engine '{self._engine.name}'",
            )

    def _incremental_input(
        self, node: PlanNode, rel: Relation, inc: _Inc, unit_id: str, attempt: int
    ) -> Relation:
        """Step 2: resolve the watermark, then keep only the rows after it. An interval model
        keeps the rows of its window instead."""
        if inc.window is not None:
            return self._window_input(node, rel, inc, inc.window)
        rt = self._rt
        try:
            st = incremental.resolve(
                node,
                session=self._session,
                catalog=self._catalog,
                state=self._state,
                input_schema=self._session.schema(rel),
                full_refresh=rt.full_refresh,
                key=self._key(node),
            )
        except IncrementalError as exc:
            self._fail(
                "PLM205",
                "read",
                exc,
                f"cannot use the watermark of model '{node.name}': {exc}",
                "check incremental.column and incremental.lookback, or run with --full-refresh",
            )
        inc.state = st
        mode = node.config.incremental.on_cursor_value_missing if node.config.incremental else None
        keep_nulls = mode == "include"
        if mode in ("raise", "exclude"):
            rel = self._null_cursor(node, rel, inc, mode, unit_id, attempt)
        if st.is_incremental:
            try:
                if keep_nulls:
                    rel = filter_cursor(
                        self._session,
                        rel,
                        inc.column,
                        st.lower_bound,
                        inclusive=st.inclusive,
                        keep_nulls=True,
                    )
                else:  # every other mode: the 1.0 call, nulls dropped
                    rel = self._session.filter_since(
                        rel, inc.column, st.lower_bound, inclusive=st.inclusive
                    )
            except Exception as exc:  # noqa: BLE001 - engines raise their own errors
                self._fail(
                    "PLM205",
                    "read",
                    exc,
                    f"cannot filter input '{inc.alias}' of model '{node.name}' by '{inc.column}'",
                    "check that the column has the type the stored watermark was taken from",
                )
        # ponytail: the batch maximum scans a lazy input twice; persist it if that ever hurts
        inc.batch = rel
        return rel

    def _null_cursor(
        self, node: PlanNode, rel: Relation, inc: _Inc, mode: str, unit_id: str, attempt: int
    ) -> Relation:
        """`raise` fails on a null cursor; `exclude` drops those rows, counts and warns about
        them. The count scans the input once more (ADR-0027 amendment 1.3)."""
        try:
            n = count_nulls(self._session, rel, inc.column)
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            self._fail(
                "PLM205",
                "read",
                exc,
                f"cannot count null '{inc.column}' values of input '{inc.alias}' "
                f"of model '{node.name}'",
            )
        if n and mode == "raise":
            self._fail(
                "PLM210",
                "read",
                IncrementalError(f"{n} null values"),
                f"model '{node.name}': input '{inc.alias}' has {n} rows with a null "
                f"'{inc.column}' and on_cursor_value_missing is raise",
                "fix the data, or set on_cursor_value_missing to exclude or include",
            )
        if mode == "exclude":
            inc.nulls_excluded = n
            if n:
                self._bus.emit(
                    ModelLog(
                        message=f"excluded {n} rows with a null '{inc.column}'",
                        level="warning",
                        fields={"rows_null_cursor": n},
                    ),
                    unit_id=unit_id,
                    model=node.name,
                    attempt=attempt,
                )
                rel = filter_cursor(self._session, rel, inc.column, None, keep_nulls=False)
        return rel

    def _fail(
        self, code: str, phase: Phase, exc: Exception, message: str, hint: str | None = None
    ) -> NoReturn:
        raise _Fail(code, phase, exc, message, hint) from exc

    def _call(self, body: PythonBody, ctx: ModelContext, args: Mapping[str, Any]) -> Any:
        """Call the body with the input aliases by keyword. `ctx` goes first and positional when
        it is the first parameter and may be passed by position, or the function takes `*args`;
        by name when it is keyword-only or elsewhere; and
        it is left out when the function has no such parameter."""
        return call_model(self._loader.load(body.callable), ctx, args)

    def _spark_for(
        self, node: PlanNode, unfiltered: Callable[[str], Relation]
    ) -> Callable[[], Any]:
        """The `ModelContext._spark` callback: the engine's Spark handle, built on first use, whose
        names resolve as the compiler resolved them (ADR-0069 point 6)."""
        plan = self._plan
        models = [n.name for n in plan.nodes.values()]
        sources = [s.name for s in plan.sources.values()]
        built: list[Any] = []

        def alias(name: str) -> str | None:
            return spark_alias(name, node.inputs, models, sources, node.name)

        def resolve(name: str) -> ReadSpec | None:
            found = alias(name)
            if found is None:
                return None
            uid = node.inputs[found]
            if uid in plan.sources:
                return self._source_spec(plan.sources[uid])
            upstream = plan.nodes[uid]
            if upstream.materialized == "ephemeral":
                return ReadSpec("ephemeral")  # no Spark SQL name (PLC516)
            return self._read_spec(upstream)

        def read(name: str) -> Relation:
            found = alias(name)
            if found is None:
                raise UndeclaredReadError(f"'{name}' is not an input of the model")
            return unfiltered(found)

        def get() -> Any:
            if not built:
                handle = spark_handle(self._session, resolve, read)
                if handle is None:
                    raise AttributeError(
                        f"engine '{self._engine.name}' has no Spark session; ctx.spark needs "
                        "the spark engine"
                    )
                built.append(handle)
            return built[0]

        return get

    def _python_view(
        self, node: PlanNode, unit_id: str, attempt: int, started: datetime
    ) -> ViewQuery:
        """Call a Python view model in view mode: its inputs are placeholders and `ctx.sql`
        returns the query the catalog stores."""
        specs = self._view_inputs(node)

        def view_sql(query: str, dialect: str | None, extra: Mapping[str, Any] | None) -> Any:
            if extra:
                raise ViewModeError(
                    "passed inputs= to ctx.sql; a stored view reads only its inputs"
                )
            engine = self._engine.capabilities.sql_dialect
            return ViewQuery(translate(query, dialect or node.config.sql_dialect, engine), specs)

        def no_spark() -> Any:
            raise ViewModeError("used ctx.spark; a view names its inputs in ctx.sql only")

        ctx = replace(
            self._context(node, unit_id, attempt, started, run_sql=view_sql),
            _read=reader(ViewInput, node.inputs, self._rt.project),
            _spark=no_spark,
        )
        hint = "return ctx.sql(...) over the input aliases, or materialize the model as a table"
        reads = set(node.reads or ())
        try:
            out = self._call(
                node.body, ctx, {a: ViewInput(a) for a in node.inputs if a not in reads}
            )
        except UndeclaredReadError as exc:
            self._fail("PLX123", "body", exc, f"model '{node.name}': {exc}")
        except ViewModeError as exc:
            self._fail("PLX120", "body", exc, f"view model '{node.name}' {exc}", hint)
        except Exception as exc:  # noqa: BLE001 - the body is user code
            self._fail("PLX101", "body", exc, f"model '{node.name}' raised")
        if not isinstance(out, ViewQuery):
            what = type(out).__name__
            self._fail(
                "PLX120",
                "body",
                ViewModeError(f"returned {what}"),
                f"view model '{node.name}' returned {what}, not the result of ctx.sql(...)",
                hint,
            )
        return out

    def _context(
        self,
        node: PlanNode,
        unit_id: str,
        attempt: int,
        started: datetime,
        inc: IncrementalState | None = None,
        run_sql: Callable[[str, str | None, Mapping[str, Any] | None], Any] | None = None,
    ) -> ModelContext:
        rt = self._rt

        def emit_log(message: str, level: str, fields: Mapping[str, JsonValue]) -> None:
            level_name: Literal["debug", "info", "warning"] = (
                "debug" if level == "debug" else "warning" if level == "warning" else "info"
            )
            self._bus.emit(
                ModelLog(message=message, level=level_name, fields=dict(fields)),
                unit_id=unit_id,
                model=node.name,
                attempt=attempt,
            )

        return ModelContext(
            run_id=rt.run_id,
            invocation_id=rt.invocation_id,
            unit_id=unit_id,
            unique_id=node.unique_id,
            model=node.name,
            attempt=attempt,
            target=node.relation,
            materialized=node.materialized,
            vars=rt.vars,
            full_refresh=rt.full_refresh,
            engine=self._session,
            frame_api=node.config.frame_api,
            started_at=started,
            is_incremental=inc is not None and inc.is_incremental,
            watermark=None if inc is None or not inc.is_incremental else inc.watermark,
            lower_bound=None if inc is None or not inc.is_incremental else inc.lower_bound,
            emit_log=emit_log,
            _run_sql=run_sql,
        )

    def _input(
        self,
        alias: str,
        uid: str,
        node: PlanNode,
        unit_id: str,
        attempt: int,
        started: datetime,
        local: dict[str, Relation],
    ) -> Relation:
        plan = self._plan
        if uid in plan.sources:
            source = plan.sources[uid]
            return self._read(
                self._source_spec(source), alias, "source", source.name, node, unit_id, attempt
            )
        upstream = plan.nodes[uid]
        if upstream.materialized != "ephemeral":
            spec = self._read_spec(upstream)
            return self._read(
                spec,
                alias,
                "model",
                upstream.name,
                node,
                unit_id,
                attempt,
                deferred=upstream.unique_id in self._deferred,
            )
        if uid not in local:

            def compute() -> Relation:
                return self._compute(upstream, unit_id, attempt, started, local, None)

            local[uid] = (
                compute()
                if self._memo is None
                else self._memo.get(uid, compute, unit_id=unit_id, interrupted=self._stopped)
            )
        return local[uid]

    def _read(
        self,
        spec: ReadSpec,
        alias: str,
        kind: Literal["source", "model"],
        name: str,
        node: PlanNode,
        unit_id: str,
        attempt: int,
        *,
        deferred: bool = False,
    ) -> Relation:
        self._check()
        t0 = self._rt.clock.monotonic()
        relation = spec.table.relation_name if deferred and spec.table is not None else None
        try:
            rel = self._session.reader(spec.format).read(spec)
            rows = None if rel.lazy else self._session.count(rel)
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            hint = f"check that {kind} '{name}' exists and can be read"
            if deferred:
                hint = (
                    f"--defer reads model '{name}' from the reference relation '{relation}'; "
                    "check that it exists and that this target can read it, "
                    "or select the model to build it here."
                )
            self._fail(
                "PLM204",
                "read",
                exc,
                f"cannot read input '{alias}' of model '{node.name}'",
                hint,
            )
        self._bus.emit(
            ModelInputRead(
                alias=alias,
                kind=kind,
                name=name,
                rows=rows,
                duration_ms=max(0, int((self._rt.clock.monotonic() - t0) * 1000)),
                relation=relation,
                deferred=deferred,
            ),
            unit_id=unit_id,
            model=node.name,
            attempt=attempt,
        )
        return rel

    def _source_spec(self, source: PlanSource) -> ReadSpec:
        return source_read_spec(source, self._rt.project_dir)

    # -- quality ------------------------------------------------------------------------------

    def _quality(
        self,
        node: PlanNode,
        target: TargetRef,
        unit_id: str,
        rel: Relation,
        row: dict[str, Any],
        *,
        token: str | None = None,
    ) -> tuple[Relation, Callable[[], None] | None, Callable[[], None] | None]:
        """Steps 5, 6 and 8: count the output, drop rows, judge. Returns the rows to write and
        the quarantine write to run just before the table write, if rows were dropped, and a
        `finish` that emits the quality event once (after the quarantine commit, or on failure)."""
        specs = build_specs(node.config)
        if not specs:
            return rel, None, None
        session, cfg = self._session, node.config.quality
        cached = rel.lazy
        if cached:  # a lazy plan would run once per count
            rel = session.persist(rel)
        problems = check_columns(specs, session.schema(rel))
        if problems:
            self._fail(
                "PLQ302",
                "write",
                ValueError("; ".join(problems)),
                f"model '{node.name}': {problems[0]}",
                "check the column names in expectations against the model output",
            )
        rows = [s for s in specs if s.kind in ROW_CHECKS]
        aggs = [s for s in specs if s.kind not in ROW_CHECKS]
        quarantine = (
            QuarantineMeta(self._rt.run_id, self._rt.clock.now()) if cfg.quarantine else None
        )
        pending: Relation | None = None
        kept = rel
        try:
            if any(s.action == "drop" for s in rows):
                row_counts = session.evaluate(rel, rows)
                if row_counts.dropped:
                    dropped = session.apply_drops(rel, rows, quarantine=quarantine)
                    kept, pending = dropped.kept, dropped.quarantined
                agg_counts = session.evaluate(kept, aggs) if aggs else None
            else:  # nothing can drop: one call counts everything
                row_counts = session.evaluate(rel, list(specs))
                agg_counts = row_counts
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            self._quality_error(node, exc, rel, specs)
        history = self._history(node, unit_id, specs)
        report = judge(
            specs,
            row_counts,
            agg_counts,
            now=self._rt.clock.now(),
            max_drop_ratio=cfg.max_drop_ratio,
            cached=cached,
            history=history,
        )
        row.update(
            expectations=[self._mark_history(node, r.to_json(), history) for r in report.results],
            rows_dropped=report.rows_dropped,
            rows_quarantined=0,  # set once the quarantine write has committed
            warnings=[
                *row.get("warnings", []),
                *(f"expectation '{r.name}' ({r.kind}) failed" for r in report.warnings),
            ],
        )
        done = False

        def finish() -> None:
            nonlocal done
            if not done:
                done = True
                self._quality_event(node, unit_id, report, row["rows_quarantined"])

        if report.failures:
            finish()
            self._fail(
                "PLQ301",
                "write",
                ValueError(", ".join(report.failures)),
                f"model '{node.name}' failed expectation(s): {', '.join(report.failures)}",
                "fix the data, or relax on_violation or quality.max_drop_ratio",
            )
        if pending is None:
            finish()
            return kept, None, None
        quarantined = pending

        def write_quarantine() -> None:
            self._write_quarantine(node, target, quarantined, token)
            row["rows_quarantined"] = report.rows_dropped

        return kept, write_quarantine, finish

    def _config_hash(self, node: PlanNode) -> str:
        return (node.checksums or {}).get("config", node.checksum)

    def _history(
        self, node: PlanNode, unit_id: str, specs: Sequence[ExpectationSpec]
    ) -> dict[str, list[float]]:
        """Earlier values of the row_count checks that compare with history (ADR-0057)."""
        out: dict[str, list[float]] = {}
        for spec in specs:
            anomaly, change = spec.params.get("anomaly"), spec.params.get("change_vs_last")
            if spec.kind != "row_count" or (anomaly is None and change is None):
                continue
            limit = int(str(anomaly["window"])) if isinstance(anomaly, dict) else 1
            out[spec.name] = comparable_values(
                self._state,
                self._plan.metadata.project,
                self._plan.metadata.target,
                unit_id,
                spec.name,
                self._config_hash(node),
                current_run=self._rt.run_id,
                limit=max(limit, 1),
            )
        return out

    def _mark_history(
        self, node: PlanNode, entry: dict[str, JsonValue], history: Mapping[str, list[float]]
    ) -> dict[str, JsonValue]:
        """Tag a history-checked entry with the config hash it was measured under, and keep a
        backfill or full refresh out of later baselines."""
        if entry["name"] in history:
            entry["config_hash"] = self._config_hash(node)
            if self._rt.full_refresh or self._rt.backfill is not None:
                entry["baseline"] = False
        return entry

    def _data_tests(self, unit_id: str, node: PlanNode, attempt: int, row: dict[str, Any]) -> None:
        """After the write and the watermark commit: judge the data tests on the whole written
        table (ADR-0045). A `fail` is PLQ303; the data stays written."""
        if not self._run_data_tests or not node.data_tests:
            return
        session, project = self._session, self._plan.metadata.project
        specs = build_data_specs(node.data_tests)
        own = self._read_spec(node)
        try:
            rel = session.reader(own.format).read(own)
            if rel.lazy:  # a lazy plan would run once per count
                rel = session.persist(rel)
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            self._fail(
                "PLM204",
                "read",
                exc,
                f"cannot read model '{node.name}' to run its data tests",
                "check that the written relation exists and can be read",
            )
        problems = check_columns(specs, session.schema(rel))
        if problems:
            self._fail(
                "PLQ302",
                "write",
                ValueError("; ".join(problems)),
                f"model '{node.name}': {problems[0].replace('expectation', 'data test', 1)}",
                "check the column names in data_tests against the model output",
            )
        orphans: dict[str, int] = {}
        notes: list[str] = []
        for test in node.data_tests:
            if test.check.reconcile is not None:
                orphans[test.name] = self._reconcile(test, node, rel, unit_id, attempt, notes)
        for test in node.data_tests:
            check = test.check.relationships
            if check is None:
                continue
            spec: ReadSpec
            kind: Literal["source", "model"]
            if check.to.ref is not None:
                parent = self._plan.nodes[model_id(project, check.to.ref)]
                spec, kind, name = self._read_spec(parent), "model", parent.name
                deferred = parent.unique_id in self._deferred
            else:
                source = self._plan.sources[source_id(project, check.to.source or "")]
                spec, kind, name, deferred = self._source_spec(source), "source", source.name, False
            parent_rel = self._read(
                spec, test.name, kind, name, node, unit_id, attempt, deferred=deferred
            )
            try:
                orphans[test.name] = session.orphans(rel, check.column, parent_rel, check.field)
            except Exception as exc:  # noqa: BLE001 - engines raise their own errors
                self._quality_error(node, exc, rel, specs)
        others = [s for s in specs if s.kind not in ("relationships", "reconcile")]
        try:
            counts = (
                session.evaluate(rel, others)
                if others
                else QualityCounts(session.count(rel), {}, 0, {})
            )
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            self._quality_error(node, exc, rel, specs)
        counts = replace(counts, aggregates={**counts.aggregates, **orphans})
        report = judge(
            specs,
            counts,
            counts,
            now=self._rt.clock.now(),
            max_drop_ratio=None,
            cached=rel.lazy,
            scope="table",
        )
        # ADR-0056: only a test declared `blocking: false` says so in its entry; the scheduler
        # reads it to let the descendants run.
        open_tests = {t.name for t in node.data_tests if t.blocking is False}
        row["expectations"] = [
            *row["expectations"],
            *(
                {**r.to_json(), "blocking": False} if r.name in open_tests else r.to_json()
                for r in report.results
            ),
        ]
        row["warnings"] = [
            *row["warnings"],
            *(f"data test '{r.name}' ({r.kind}) failed" for r in report.warnings),
            *notes,
        ]
        if report.failures:
            names = listed(report.failures)
            self._fail(
                "PLQ303",
                "write",
                ValueError(names),
                f"model '{node.name}' failed data test(s): {names}",
                "the data stays written; fix the data or its parent, or set on_violation: warn",
            )

    def _reconcile(
        self,
        test: DataTestConfig,
        node: PlanNode,
        rel: Relation,
        unit_id: str,
        attempt: int,
        notes: list[str],
    ) -> int:
        """Differences between the model and its reconcile parent, as a count (ADR-0057). The
        note names counts only, never group values."""
        check = test.check.reconcile
        assert check is not None
        project = self._plan.metadata.project
        kind: Literal["source", "model"]
        if check.to.ref is not None:
            parent = self._plan.nodes[model_id(project, check.to.ref)]
            spec, kind, name = self._read_spec(parent), "model", parent.name
            deferred = parent.unique_id in self._deferred
        else:
            source = self._plan.sources[source_id(project, check.to.source or "")]
            spec, kind, name, deferred = self._source_spec(source), "source", source.name, False
        parent_rel = self._read(
            spec, test.name, kind, name, node, unit_id, attempt, deferred=deferred
        )
        theirs_by = check.parent_group_by or check.group_by
        theirs_measure = check.parent_measure or check.measure
        try:
            have = {c.name for c in self._session.schema(parent_rel)}
            absent = [c for c in (*theirs_by, theirs_measure) if c and c not in have]
            if absent and not (check.agg == "count" and absent == [theirs_measure]):
                raise ValueError(f"the parent lacks column(s): {', '.join(absent)}")
            mine = groups_from_rows(
                portable.group_aggregate(
                    rel.native,
                    check.group_by,
                    check.agg,
                    check.measure,
                    [(f.column, f.op, f.value) for f in check.where],
                )
            )
            theirs = groups_from_rows(
                portable.group_aggregate(
                    parent_rel.native,
                    theirs_by,
                    check.agg,
                    theirs_measure,
                    [(f.column, f.op, f.value) for f in check.parent_where],
                )
            )
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            self._fail(
                "PLQ302",
                "write",
                exc,
                f"model '{node.name}': data test '{test.name}' cannot reconcile with '{name}'",
                "check the group_by, measure and filter columns on both sides",
            )
        result = compare(mine, theirs, abs_tol=check.abs_tolerance, rel_tol=check.rel_tolerance)
        if result.failed:
            notes.append(f"data test '{test.name}' (reconcile) found {result.message()}")
        return result.failed

    def _quality_error(
        self, node: PlanNode, exc: Exception, rel: Relation, specs: tuple[ExpectationSpec, ...]
    ) -> NoReturn:
        """An engine failure while counting: PLQ302 when one expr is the cause, else PLX101."""
        for spec in specs:
            if spec.kind != "expr":
                continue
            try:
                self._session.evaluate(rel, [spec])
            except Exception:  # noqa: BLE001 - probing which expression the engine rejects
                self._fail(
                    "PLQ302",
                    "write",
                    exc,
                    f"expectation '{spec.name}' of model '{node.name}' cannot be evaluated",
                    "write the expr in the dialect of the engine",
                )
        self._fail(
            "PLX101",
            "write",
            exc,
            f"cannot evaluate expectations of model '{node.name}'",
            "this is probably a pipeloom or engine bug; report it with the traceback",
        )

    def _quality_event(
        self, node: PlanNode, unit_id: str, report: QualityReport, quarantined: int
    ) -> None:
        self._bus.emit(
            ModelQualityEvaluated(
                total_rows=report.total_rows,
                results=[r.to_json() for r in report.results],
                rows_dropped=report.rows_dropped,
                rows_quarantined=quarantined,
                drop_ratio=report.drop_ratio,
                cached=report.cached,
                failures=list(report.failures),
            ),
            unit_id=unit_id,
            model=node.name,
        )

    def _write_quarantine(
        self, node: PlanNode, target: TargetRef, rows: Relation, token: str | None = None
    ) -> None:
        """Append the dropped rows to `<model>__quarantine` under its own token. Its schema
        policy is append_new_columns, so a changed model output never blocks the quarantine."""
        qt = quarantine_target(target)
        policy = "append_new_columns"
        try:
            columns, diff, action = resolve_columns(
                policy,
                self._catalog.table_schema(qt),
                self._session.schema(rows),
                strategy="append",
                full_refresh=False,
            )
            if not diff.empty and action != "none":
                self._schema_changed(node, qt, policy, action, diff.to_json())
            token = quarantine_token(token or f"{self._rt.run_id}:{node.name}")
            self._catalog.ensure_namespace(qt.namespace)
            self._session.materializer("append").materialize(
                self._session.align(rows, columns),
                qt,
                WriteConfig("append", columns=columns, run_started_at=self._rt.run_started_at),
                token,
            )
        except SchemaRejected as exc:
            self._schema_changed(node, qt, policy, "rejected", exc.diff.to_json())
            self._fail(
                "PLM202",
                "write",
                exc,
                f"schema change rejected for quarantine table '{qt.relation_name}' "
                f"of model '{node.name}'",
                "a quarantine column changed type incompatibly; rename or drop the old "
                "quarantine table, or keep the model output types stable",
            )
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            self._fail(
                "PLM201",
                "write",
                exc,
                f"cannot write quarantine table '{qt.relation_name}' for model '{node.name}'",
                "check that the target can be written, then run again",
            )

    # -- writing ------------------------------------------------------------------------------

    def _contract(self, node: PlanNode, rel: Relation) -> Relation:
        """ADR-0044: the batch must match the declared columns before anything is written."""
        if node.columns is None:
            return rel
        declared = tuple(Column(c.name, c.dtype, c.nullable) for c in node.columns)
        try:
            return check_contract(self._session, rel, declared)
        except ContractViolation as exc:
            self._fail(
                "PLM208",
                "write",
                exc,
                f"model '{node.name}' violates its contract",
                "change the model body (cast or rename columns), or update its columns",
            )
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            # Through _fail, so the engine's is_transient opinion classifies it (as PLM201 on the
            # intermediate path, which wraps the check in its write).
            self._fail(
                "PLM201",
                "write",
                exc,
                f"cannot check the contract of model '{node.name}'",
                "check that the engine can read the model output, then run again",
            )

    def _write(
        self,
        node: PlanNode,
        target: TargetRef,
        strategy: str,
        rel: Relation,
        row: dict[str, Any],
        meta: Mapping[str, JsonValue],
        before_write: Callable[[], None] | None = None,
        *,
        token: str | None = None,
        replace_range: ReplaceRange | None = None,
    ) -> WriteResult:
        write = node.config.write
        token = token or f"{self._rt.run_id}:{node.name}"
        t0 = self._rt.clock.monotonic()
        try:
            batch = self._session.schema(rel)
            self._catalog.ensure_namespace(target.namespace)
            contract = contract_for(
                write.on_schema_change, write.schema_contract, self._rt.schema_contract == "freeze"
            )
            policy = "schema_contract" if write.schema_contract else write.on_schema_change
            existing = self._catalog.table_schema(target)
            scd2 = strategy == "scd2"
            if scd2:
                existing = _scd2_target(existing, batch, self._rt.full_refresh)
            keys = (*(write.unique_key or ()), *node.config.partition_by)
            columns, diff, action = resolve_columns(
                write.on_schema_change,
                existing,
                batch,
                strategy=strategy,
                full_refresh=self._rt.full_refresh,
                keys=(*keys, *(write.tracked_columns or ())) if scd2 else keys,
                contract=contract,
            )
            if not diff.empty and action != "none":
                row["schema_changes"] = changes_json(contract, diff, action)
                self._schema_changed(node, target, policy, action, diff.to_json())
            stored = (*columns, *SCD2_COLUMNS) if scd2 else columns
            row["schema_hash"] = schema_hash((c.name, c.dtype, c.nullable) for c in stored)
            tracked: tuple[str, ...] = ()
            if scd2:
                skip = {
                    *(write.unique_key or ()),
                    *([write.deletes.column] if write.deletes else []),
                }
                tracked = tuple(
                    write.tracked_columns
                    if write.tracked_columns is not None
                    else (c.name for c in columns if c.name not in skip)
                )
            same = [(c.name, c.dtype) for c in batch] == [(c.name, c.dtype) for c in columns]
            keep = same and action in ("none", "replaced")
            if not keep:
                rel = self._session.align(rel, columns)
            deletes = (
                None
                if write.deletes is None
                else DeleteSpec(write.deletes.column, write.deletes.value, write.deletes.mode)
            )
            cfg = WriteConfig(
                strategy,
                unique_key=tuple(write.unique_key or ()),
                partition_by=tuple(node.config.partition_by),
                update_condition=write.update_condition,
                deletes=deletes,
                columns=None if keep else columns,
                options=dict(write.options),
                run_started_at=self._rt.run_started_at,
                tracked_columns=tracked,
                full_refresh=self._rt.full_refresh,
                replace_range=replace_range,
            )
            self._check()
            if before_write is not None:
                before_write()  # step 8: quarantine rows, once the schema policy accepted
                self._check()
            # Stored with the token after the quarantine, so a replay reports what really ran.
            cfg = replace(cfg, commit_meta=_commit_meta(row, meta))
            result = self._session.materializer(strategy).materialize(rel, target, cfg, token)
        except _Fail:
            raise
        except SchemaRejected as exc:
            row["schema_changes"] = changes_json(exc.contract, exc.diff, "rejected", exc.entity)
            self._schema_changed(node, target, policy, "rejected", exc.diff.to_json())
            # A missing target rejected by new_table: fail is the model's own contract, not the flag.
            frozen = self._rt.schema_contract == "freeze" and exc.entity != "new_table"
            self._fail(
                "PLM202",
                "write",
                exc,
                f"schema change rejected for model '{node.name}' (--schema-contract freeze)"
                if frozen
                else f"schema change rejected for model '{node.name}' (schema_contract)"
                if policy == "schema_contract"
                else f"schema change rejected for model '{node.name}' (on_schema_change: {exc.policy})",
                "change the model, or run without --schema-contract freeze"
                if frozen
                else "change the model, or relax write.schema_contract"
                if policy == "schema_contract"
                else "change the model, or set write.on_schema_change to ignore, "
                "append_new_columns or sync_all_columns",
            )
        except WriteRefusedError as exc:
            self._fail(
                "PLM207",
                "write",
                exc,
                f"write refused for model '{node.name}': '{target.relation_name}' already has a "
                "later transaction version",
                "another run wrote this model later, or a host clock is behind; wait for the "
                "other run or check the clocks",
            )
        except WriteKeyError as exc:
            self._fail(
                "PLM206",
                "write",
                exc,
                f"invalid write key for model '{node.name}'",
                "check write.unique_key and partition_by, and that the batch has no duplicate key",
            )
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            self._fail(
                "PLM201",
                "write",
                exc,
                f"cannot write '{target.relation_name}' for model '{node.name}'",
                "check that the target can be written, then run again",
            )
        self._written(node, target, strategy, result, t0, stored)
        return result

    def _schema_changed(
        self,
        node: PlanNode,
        target: TargetRef,
        policy: str,
        action: Literal["applied", "ignored", "rejected", "replaced"],
        changes: list[dict[str, JsonValue]],
    ) -> None:
        self._bus.emit(
            ModelSchemaChanged(
                relation=target.relation_name, policy=policy, action=action, changes=changes
            ),
            unit_id=node.name,
            model=node.name,
        )

    def _view_inputs(self, node: PlanNode) -> dict[str, ReadSpec]:
        """The relation each input alias of a view is bound to."""
        inputs: dict[str, ReadSpec] = {}
        for alias, uid in node.inputs.items():
            if uid in self._plan.sources:
                inputs[alias] = self._source_spec(self._plan.sources[uid])
            else:
                inputs[alias] = self._read_spec(self._plan.nodes[uid])
        return inputs

    def _create_view(self, node: PlanNode, target: TargetRef, view: ViewQuery) -> WriteResult:
        t0 = self._rt.clock.monotonic()
        try:
            self._catalog.ensure_namespace(target.namespace)
            result = self._session.create_view(target, view.query, view.inputs)
        except Exception as exc:  # noqa: BLE001 - engines raise their own errors
            self._fail(
                "PLM201",
                "write",
                exc,
                f"cannot create view '{target.relation_name}' for model '{node.name}'",
                "check that the target can be written, then run again",
            )
        self._written(node, target, None, result, t0)
        return result

    def _written(
        self,
        node: PlanNode,
        target: TargetRef,
        strategy: str | None,
        result: WriteResult,
        t0: float,
        columns: Schema | None = None,
    ) -> None:
        self._bus.emit(
            ModelWritten(
                relation=target.relation_name,
                materialization=node.materialized,
                strategy=strategy,
                rows_written=result.rows_written,
                rows_inserted=result.rows_inserted,
                bytes_written=result.bytes_written,
                duration_ms=max(0, int((self._rt.clock.monotonic() - t0) * 1000)),
                skipped=result.skipped,
                columns=None
                if columns is None
                else [{"name": c.name, "dtype": c.dtype, "nullable": c.nullable} for c in columns],
            ),
            unit_id=node.name,
            model=node.name,
        )
