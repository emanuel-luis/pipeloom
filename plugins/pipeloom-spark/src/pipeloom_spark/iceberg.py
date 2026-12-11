"""Iceberg writes: append, overwrite, merge, replace_partitions and scd2 on a Spark catalog that
holds Iceberg tables (a REST catalog, Unity Catalog's Iceberg REST endpoint, Hadoop or any other
Iceberg catalog), under an idempotency token (ADR-0064).

The token rides in the snapshot summary (`snapshot-property.*` write options), so no session conf
is touched. A MERGE is plain SQL followed by an empty append that carries the token and the merge
counts, as for Delta. Metrics come from the snapshot summary.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import datetime
from typing import Any, Final

from pipeloom.diagnostics import JsonValue
from pipeloom.engine.errors import WriteKeyError
from pipeloom.engine.portable import scd2_time
from pipeloom.engine.types import (
    SCD2_COLUMNS,
    Relation,
    Schema,
    TargetRef,
    WriteConfig,
    WriteResult,
    diff_schemas,
)
from pipeloom_spark import errors, sqltext
from pipeloom_spark.catalog import schema_of
from pipeloom_spark.types import spark_ddl
from pipeloom_spark.write import (
    _SYSTEM,
    DeltaWriter,
    Host,
    _is_delete,
    _opened,
    merge_statement,
    scd2_counts_query,
    scd2_merge_statement,
)

_PREFIX: Final = "snapshot-property."
_TOKEN: Final = "pipeloom.token"
_META: Final = "pipeloom.meta"
_RESULT: Final = "pipeloom.result"
_FIELDS: Final = ("rows_written", "rows_inserted", "rows_updated", "rows_deleted", "bytes_written")
_UTC_TS: Final = "timestamp[us, UTC]"
_MERGE: Final = "spark.merge-into.num-target-rows-"
_RETYPE: Final = "__pipeloom_retype_"
_DEC: Final = re.compile(r"decimal\((\d+),(\d+)\)")


def _promotes(old: str, new: str) -> bool:
    """Type changes Iceberg makes in place: int to long, float to double, wider decimal."""
    if new == "int64":
        return old in ("int8", "int16", "int32")
    if new == "float64":
        return old == "float32"
    o, n = _DEC.fullmatch(old), _DEC.fullmatch(new)
    return bool(o and n and o.group(2) == n.group(2) and int(n.group(1)) >= int(o.group(1)))


def _int(summary: Mapping[str, str], key: str) -> int | None:
    try:
        return int(summary[key])
    except (KeyError, ValueError):
        return None


def result_of(snapshot_id: int, operation: str, summary: Mapping[str, str]) -> WriteResult:
    """The write result a snapshot stands for: the stored result when the writer kept one (merge,
    scd2), else the summary's added and deleted record counts."""
    stored = summary.get(_RESULT)
    if stored:
        body = json.loads(stored)
        return WriteResult(**{f: body.get(f) for f in _FIELDS}, target_version=snapshot_id)
    added = _int(summary, "added-records") or 0
    return WriteResult(
        rows_written=added,
        rows_inserted=added if operation == "append" else None,
        rows_deleted=_int(summary, "deleted-records"),
        bytes_written=_int(summary, "added-files-size") or 0,
        target_version=snapshot_id,
    )


def merge_result(summary: Mapping[str, str] | None) -> WriteResult:
    """The counts of a MERGE snapshot; a MERGE that changed nothing commits no snapshot."""
    if summary is None:
        return WriteResult(0, 0, 0, 0, 0)
    ins = _int(summary, _MERGE + "inserted") or 0
    upd = _int(summary, _MERGE + "updated") or 0
    return WriteResult(
        rows_written=ins + upd,
        rows_inserted=ins,
        rows_updated=upd,
        rows_deleted=_int(summary, _MERGE + "deleted") or 0,
        bytes_written=_int(summary, "added-files-size") or 0,
    )


class IcebergWriter:
    """The writer of an Iceberg catalog. Intermediates stay Delta tables at a path: they are
    scratch results of one run, not a target."""

    def __init__(self, host: Host, project: str, *, txn_guard: bool) -> None:
        self._host = host
        self._delta = DeltaWriter(host, project, txn_guard=txn_guard)

    @property
    def _spark(self) -> Any:
        return self._host.spark

    def intermediate(
        self, rel: Relation, location: str, model: str, token: str, started: datetime | None
    ) -> WriteResult:
        return self._delta.intermediate(rel, location, model, token, started)

    # -- snapshots ------------------------------------------------------------------------------

    def _snapshots(self, ident: str, where: str) -> list[Any]:
        text = (
            f"SELECT snapshot_id, operation, summary FROM {ident}.snapshots WHERE {where} "
            "ORDER BY committed_at DESC LIMIT 1"
        )
        try:
            return list(self._spark.sql(text).collect())
        except Exception as exc:
            if errors.condition(exc) in errors.MISSING:
                return []
            raise

    def _find(self, ident: str, token: str) -> Any | None:
        rows = self._snapshots(ident, f"summary['{_TOKEN}'] = {sqltext.literal(token, 'string')}")
        return rows[0] if rows else None

    def _current(self, ident: str) -> int | None:
        try:
            row = self._spark.sql(
                f"SELECT snapshot_id FROM {ident}.snapshots ORDER BY committed_at DESC LIMIT 1"
            ).first()
        except Exception as exc:
            if errors.condition(exc) in errors.MISSING:
                return None
            raise
        return None if row is None else int(row[0])

    def applied(self, ident: str, token: str) -> WriteResult | None:
        row = self._find(ident, token)
        if row is None:
            return None
        summary = dict(row["summary"])
        meta = json.loads(summary.get(_META, "{}"))
        base = result_of(int(row["snapshot_id"]), str(row["operation"]), summary)
        return replace(base, skipped=True, commit_meta=meta)

    # -- plumbing -------------------------------------------------------------------------------

    def _props(
        self, token: str, meta: Mapping[str, JsonValue], result: WriteResult | None
    ) -> dict[str, str]:
        props = {
            _PREFIX + _TOKEN: token,
            _PREFIX + _META: json.dumps(dict(meta), sort_keys=True, separators=(",", ":")),
        }
        if result is not None:
            body = {f: getattr(result, f) for f in _FIELDS}
            props[_PREFIX + _RESULT] = json.dumps(body, sort_keys=True, separators=(",", ":"))
        return props

    def _writer(self, frame: Any, target: TargetRef, props: Mapping[str, str]) -> Any:
        # select("*") resolves the plan: a ctx.sql frame refers to temp views that are already
        # dropped, which a V2 write would look up again
        writer = frame.select("*").writeTo(self._host.catalog.ident(target))
        for key, value in props.items():
            writer = writer.option(key, value)
        return writer

    def _commit(
        self,
        frame: Any,
        target: TargetRef,
        ident: str,
        cfg: WriteConfig,
        token: str,
        props: Mapping[str, str],
        write: Callable[[], None],
    ) -> WriteResult:
        """Run `write`; a write that changed nothing commits no snapshot, so the token gets an
        empty append of its own."""
        write()
        row = self._find(ident, token)
        if row is None:
            self._writer(frame.limit(0), target, props).append()
            row = self._find(ident, token)
        assert row is not None
        base = result_of(int(row["snapshot_id"]), str(row["operation"]), dict(row["summary"]))
        return replace(base, commit_meta=dict(cfg.commit_meta))

    def _create(self, frame: Any, target: TargetRef, cfg: WriteConfig) -> None:
        from pyspark.sql import functions as F

        writer = self._writer(frame.limit(0), target, {}).using("iceberg")
        if cfg.partition_by:
            writer = writer.partitionedBy(
                *(F.col(sqltext.quote_ident(c)) for c in cfg.partition_by)
            )
        writer.create()

    def _prepare(self, frame: Any, target: TargetRef, cfg: WriteConfig) -> Schema | None:
        """Create a missing table (empty, partitioned as asked) and return None; else bring an
        existing table to the wanted columns and return its schema before the change. Each change
        is its own commit; a copy-through retype interrupted by a crash is finished or undone first,
        so rerunning is safe."""
        existing = self._host.catalog.table_schema(target)
        if existing is None:
            self._create(frame, target, cfg)
            return None
        ident = self._host.catalog.ident(target)
        if self._recover_retype(ident, existing):
            existing = self._host.catalog.table_schema(target)
            assert existing is not None
        wanted = cfg.columns if cfg.columns is not None else schema_of(frame)
        q = sqltext.quote_ident
        for ch in diff_schemas(existing, wanted).changes:
            col = q(ch.column)
            if ch.kind == "added":
                assert ch.new is not None
                self._spark.sql(f"ALTER TABLE {ident} ADD COLUMN {col} {spark_ddl(ch.new)}")
            elif ch.kind == "removed":
                self._spark.sql(f"ALTER TABLE {ident} DROP COLUMN {col}")
            elif ch.old is not None and ch.new is not None and _promotes(ch.old, ch.new):
                assert ch.new is not None
                self._spark.sql(f"ALTER TABLE {ident} ALTER COLUMN {col} TYPE {spark_ddl(ch.new)}")
            else:  # any other change: copy through a new column
                assert ch.new is not None
                tmp = q(f"{_RETYPE}{ch.column}")
                ddl = spark_ddl(ch.new)
                self._spark.sql(f"ALTER TABLE {ident} ADD COLUMN {tmp} {ddl} AFTER {col}")
                self._spark.sql(f"UPDATE {ident} SET {tmp} = CAST({col} AS {ddl})")
                self._spark.sql(f"ALTER TABLE {ident} DROP COLUMN {col}")
                self._spark.sql(f"ALTER TABLE {ident} RENAME COLUMN {tmp} TO {col}")
        return existing

    def _recover_retype(self, ident: str, existing: Schema) -> bool:
        """Finish or undo a copy-through retype that a crash interrupted. The steps are ADD tmp,
        UPDATE, DROP col, RENAME tmp. With the column gone, the UPDATE is complete: rename. With
        both present the UPDATE may be partial: drop tmp, the diff redoes it."""
        names = {c.name for c in existing}
        done = False
        for name in sorted(n for n in names if n.startswith(_RETYPE)):
            col = name[len(_RETYPE) :]
            q = sqltext.quote_ident
            if col in names:
                self._spark.sql(f"ALTER TABLE {ident} DROP COLUMN {q(name)}")
            else:
                self._spark.sql(f"ALTER TABLE {ident} RENAME COLUMN {q(name)} TO {q(col)}")
            done = True
        return done

    # -- strategies -----------------------------------------------------------------------------

    def materialize(
        self, strategy: str, rel: Relation, target: TargetRef, cfg: WriteConfig, token: str
    ) -> WriteResult:
        ident = self._host.catalog.ident(target)
        prior = self.applied(ident, token)
        if prior is not None:
            return prior
        if strategy == "overwrite":
            return self._overwrite(rel.native, target, ident, cfg, token)
        if cfg.replace_range is not None:
            if strategy != "append":
                raise ValueError(f"replace_range needs the append strategy, not {strategy}")
            return self._replace_range(rel, target, ident, cfg, token)
        if strategy == "append":
            return self._append(rel.native, target, ident, cfg, token)
        if strategy == "replace_partitions":
            return self._replace_partitions(rel, target, ident, cfg, token)
        if strategy == "merge":
            return self._merge(rel, target, ident, cfg, token)
        if strategy == "scd2":
            return self._scd2(rel, target, ident, cfg, token)
        raise ValueError(f"spark engine does not support strategy '{strategy}'")

    def _overwrite(
        self,
        frame: Any,
        target: TargetRef,
        ident: str,
        cfg: WriteConfig,
        token: str,
        result: WriteResult | None = None,
    ) -> WriteResult:
        from pyspark.sql import functions as F

        props = self._props(token, cfg.commit_meta, result)

        def write() -> None:
            # one commit replaces data and schema, so a failing batch changes nothing
            writer = self._writer(frame, target, props).using("iceberg")
            if cfg.partition_by:
                writer = writer.partitionedBy(
                    *(F.col(sqltext.quote_ident(c)) for c in cfg.partition_by)
                )
            writer.createOrReplace()

        return self._commit(frame, target, ident, cfg, token, props, write)

    def _append(
        self,
        frame: Any,
        target: TargetRef,
        ident: str,
        cfg: WriteConfig,
        token: str,
        result: WriteResult | None = None,
    ) -> WriteResult:
        self._prepare(frame, target, cfg)
        props = self._props(token, cfg.commit_meta, result)
        return self._commit(
            frame,
            target,
            ident,
            cfg,
            token,
            props,
            lambda: self._writer(frame, target, props).append(),
        )

    def _replace_where(
        self,
        batch: Any,
        target: TargetRef,
        ident: str,
        cfg: WriteConfig,
        token: str,
        predicate: str | None,
        on: Sequence[str],
    ) -> WriteResult:
        """One commit: the target rows matching `predicate` go and the batch comes in. None
        replaces nothing: only the token commit.

        When `on`, the columns the predicate tests, are all identity partition columns of the
        table, the predicate selects whole files: `overwrite(predicate)` drops just those and
        writes the batch. Otherwise a MERGE with `ON false`: every target row is "not matched by
        source", that clause sees target columns only, and copy on write rewrites every data file
        of the table, matching or not."""
        from pyspark.sql import functions as F

        self._prepare(batch, target, cfg)
        if predicate is None:
            return self._token_commit(batch, target, ident, cfg, token, merge_result(None))
        if set(on) <= self._identity_columns(ident):
            props = self._props(token, cfg.commit_meta, None)
            try:
                return self._commit(
                    batch,
                    target,
                    ident,
                    cfg,
                    token,
                    props,
                    lambda: self._writer(batch, target, props).overwrite(F.expr(predicate)),
                )
            except Exception as exc:
                # The partitions table spans every spec the table had: after partition evolution
                # the filter can still split files of an older spec. Iceberg refuses that and
                # commits nothing, so the MERGE below takes over.
                if "some, but not all, rows match" not in str(exc):
                    raise
        before = self._current(ident)
        self._spark.sql(
            f"MERGE INTO {ident} AS target USING {{src}} AS source ON false\n"
            "WHEN NOT MATCHED THEN INSERT *\n"
            f"WHEN NOT MATCHED BY SOURCE AND coalesce({predicate}, false) THEN DELETE",
            src=batch,
        )
        return self._token_commit(batch, target, ident, cfg, token, self._merged(ident, before))

    def _identity_columns(self, ident: str) -> set[str]:
        """Columns the table is partitioned by with the identity transform (an identity field
        carries the column's own name in the partitions table)."""
        fields = self._spark.table(f"{ident}.partitions").schema.fieldNames()
        if "partition" not in fields:
            return set()
        return set(
            self._spark.table(f"{ident}.partitions").schema["partition"].dataType.fieldNames()
        )

    def _replace_partitions(
        self, rel: Relation, target: TargetRef, ident: str, cfg: WriteConfig, token: str
    ) -> WriteResult:
        if not cfg.partition_by:
            raise WriteKeyError("replace_partitions needs partition_by")
        batch = self._host.persist(rel).native
        self._delta._check_keys(batch, cfg.partition_by, "partition_by")
        types = {c.name: c.dtype for c in schema_of(batch)}
        tuples = self._delta._partition_values(batch, cfg.partition_by)
        predicate = (
            sqltext.partition_predicate(
                cfg.partition_by, tuples, [types[c] for c in cfg.partition_by]
            )
            if tuples
            else None
        )
        return self._replace_where(batch, target, ident, cfg, token, predicate, cfg.partition_by)

    def _replace_range(
        self, rel: Relation, target: TargetRef, ident: str, cfg: WriteConfig, token: str
    ) -> WriteResult:
        """One commit: the rows inside the window go and the batch comes in (ADR-0054)."""
        rng = cfg.replace_range
        assert rng is not None
        batch = self._host.persist(rel)
        try:
            frame = batch.native
            self._delta._check_keys(frame, (rng.column,), "replace_range")
            dtype = next(c.dtype for c in schema_of(frame) if c.name == rng.column)
            inside = sqltext.range_predicate(rng.column, dtype, rng.start, rng.end)
            if frame.where(f"NOT coalesce({inside}, false)").limit(1).count():
                raise WriteKeyError(
                    f"the batch has row(s) with '{rng.column}' outside the replace_range or null"
                )
            return self._replace_where(frame, target, ident, cfg, token, inside, (rng.column,))
        finally:
            self._host.release(batch.native)

    def _merge(
        self, rel: Relation, target: TargetRef, ident: str, cfg: WriteConfig, token: str
    ) -> WriteResult:
        keys = cfg.unique_key
        if not keys:
            raise WriteKeyError("merge needs a unique_key")
        d = self._delta
        batch = self._host.persist(rel).native
        d._check_keys(batch, keys, "unique_key")
        if cfg.deletes is not None:
            d._check_keys(batch, (cfg.deletes.column,), "deletes")
        d._reject_duplicates(batch, keys)
        dtypes = {c.name: c.dtype for c in schema_of(batch)}
        if self._host.catalog.table_schema(target) is None:
            # nothing to merge into: the first load appends, minus the deletes
            if cfg.deletes is not None and cfg.deletes.column in dtypes:
                lit = sqltext.literal(cfg.deletes.value, dtypes[cfg.deletes.column])
                col = sqltext.quote_ident(cfg.deletes.column)
                batch = batch.where(f"NOT coalesce({col} = {lit}, false)")
            return self._append(batch, target, ident, cfg, token)
        self._prepare(batch, target, cfg)
        soft = 0
        if cfg.deletes is not None and cfg.deletes.mode == "soft":
            soft = d._count_soft_deletes(batch, ident, keys, cfg, dtypes)
        dtype = None if cfg.deletes is None else dtypes.get(cfg.deletes.column)
        before = self._current(ident)
        self._spark.sql(merge_statement(ident, keys, cfg, dtype), src=batch)
        result = self._merged(ident, before)
        if soft:
            updated = max(0, (result.rows_updated or 0) - soft)
            result = replace(
                result, rows_updated=updated, rows_deleted=(result.rows_deleted or 0) + soft
            )
        return self._token_commit(batch, target, ident, cfg, token, result)

    def _merged(self, ident: str, before: int | None) -> WriteResult:
        """The counts of the snapshot the MERGE added on top of `before`."""
        parent = "NULL" if before is None else str(before)
        rows = self._snapshots(ident, f"parent_id <=> {parent}")
        return merge_result(None if not rows else dict(rows[0]["summary"]))

    def _token_commit(
        self,
        frame: Any,
        target: TargetRef,
        ident: str,
        cfg: WriteConfig,
        token: str,
        result: WriteResult,
    ) -> WriteResult:
        """After a MERGE: an empty append that carries the token and the counts."""
        props = self._props(token, cfg.commit_meta, result)
        self._writer(frame.limit(0), target, props).append()
        row = self._find(ident, token)
        assert row is not None
        return replace(
            result_of(int(row["snapshot_id"]), str(row["operation"]), dict(row["summary"])),
            commit_meta=dict(cfg.commit_meta),
        )

    def _scd2(
        self, rel: Relation, target: TargetRef, ident: str, cfg: WriteConfig, token: str
    ) -> WriteResult:
        """Close and open versions with one MERGE over a staged source (ADR-0008 amendment)."""
        keys = cfg.unique_key
        if not keys:
            raise WriteKeyError("scd2 needs a unique_key")
        d = self._delta
        batch = self._host.persist(rel).native
        clash = [c for c in batch.columns if c in _SYSTEM]
        if clash:
            raise WriteKeyError(f"the batch has scd2 system column(s) {', '.join(clash)}")
        d._check_keys(batch, keys, "unique_key")
        d._check_keys(batch, cfg.tracked_columns, "tracked_columns")
        if cfg.deletes is not None:
            if cfg.deletes.mode != "hard":
                raise ValueError("scd2 supports hard deletes only")
            d._check_keys(batch, (cfg.deletes.column,), "deletes")
        nulls = " OR ".join(f"{sqltext.quote_ident(k)} IS NULL" for k in keys)
        if batch.where(nulls).limit(1).count():
            raise WriteKeyError("the batch has a null unique_key")
        d._reject_duplicates(batch, keys)
        dtypes = {c.name: c.dtype for c in schema_of(batch)}
        ts = sqltext.literal(scd2_time(cfg), _UTC_TS)
        claim_cfg = replace(
            cfg, columns=None if cfg.columns is None else (*cfg.columns, *SCD2_COLUMNS)
        )
        exists = self._host.catalog.table_schema(target) is not None
        if cfg.full_refresh or not exists:  # a first load: every live row opens a version
            live = _opened(batch.where(f"NOT {_is_delete('', cfg, dtypes)}"), ts)
            n = int(live.count())
            counts = WriteResult(n, n, 0, 0, None)
            write = self._overwrite if exists else self._append
            return write(live, target, ident, claim_cfg, token, counts)
        full = _opened(batch, ts)
        self._prepare(full, target, claim_cfg)
        business = list(batch.columns)
        before = self._current(ident)
        self._spark.sql(scd2_merge_statement(ident, keys, business, cfg, dtypes, ts), src=batch)
        merged = self._merged(ident, before)
        row = self._spark.sql(scd2_counts_query(ident, keys, ts)).first()
        inserted, closed, deleted = int(row["inserted"]), int(row["closed"]), int(row["deleted"])
        result = replace(
            merged,
            rows_written=inserted + closed,
            rows_inserted=inserted,
            rows_updated=closed - deleted,
            rows_deleted=deleted,
        )
        return self._token_commit(full, target, ident, cfg, token, result)
