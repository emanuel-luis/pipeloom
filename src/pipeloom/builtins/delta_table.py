"""Delta table format for the filesystem catalog (ADR-0063).

A Delta table here is an `FsTable` whose commit log is a Delta log written through delta-rs
(the `deltalake` package, imported on first use). Part files are plain Parquet files in the table
directory; a commit registers them with add and remove actions, so Spark, DuckDB and polars read
the table as Delta. pipeloom's own state rides in each commit's `commitInfo` under the key
`pipeloom`: the idempotency token, its write result and the logical schema.

Differences from `FsTable`: files that a commit replaces stay on disk (older versions still
list them; `VACUUM` removes them), and `partition_by` is not mirrored into Delta partitioning.
"""

from __future__ import annotations

import json
import re
import shutil
import time
from collections.abc import Collection, Mapping, Sequence
from dataclasses import asdict, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal

from pipeloom.builtins.fs_table import (
    TOKEN_LOG_SIZE,
    FsCommit,
    FsFile,
    FsTable,
    TokenRecord,
    ViewDefinition,
)
from pipeloom.engine.errors import CommitConflict
from pipeloom.engine.types import Column, Schema, WriteResult

if TYPE_CHECKING:
    from deltalake import DeltaTable
    from deltalake import Schema as DeltaSchema
    from deltalake.transaction import AddAction

KEY: Final = "pipeloom"
"""The commitInfo key that holds pipeloom's token record."""
LOG_DIR: Final = "_delta_log"

_SIMPLE: Final = {
    "int8": "byte",
    "int16": "short",
    "int32": "integer",
    "int64": "long",
    "float32": "float",
    "float64": "double",
    "string": "string",
    "boolean": "boolean",
    "date": "date",
    "binary": "binary",
    "null": "string",
}
_BACK: Final = {v: k for k, v in _SIMPLE.items() if k != "null"}
_TIMESTAMP = re.compile(r"timestamp\[(?:ms|us|ns)(?:, [^\]]+)?\]")
_DECIMAL = re.compile(r"decimal\(\d+,\d+\)")


def delta_type(logical: str) -> str:
    """The Delta type of a logical type; ValueError for one Delta cannot hold."""
    if logical in _SIMPLE:
        return _SIMPLE[logical]
    if _DECIMAL.fullmatch(logical):
        return logical
    if _TIMESTAMP.fullmatch(logical):
        return "timestamp" if "," in logical else "timestamp_ntz"
    raise ValueError(f"Delta tables cannot hold a column of type '{logical}'")


def logical_type(delta: str) -> str:
    """A logical type for a Delta type, for a table pipeloom did not write."""
    if delta in _BACK:
        return _BACK[delta]
    if delta == "timestamp":
        return "timestamp[us, UTC]"
    if delta == "timestamp_ntz":
        return "timestamp[us]"
    if _DECIMAL.fullmatch(delta):
        return delta
    raise ValueError(f"pipeloom has no logical type for the Delta type '{delta}'")


def delta_schema(columns: Schema) -> DeltaSchema:
    from deltalake import Schema as DSchema

    fields = [
        {"name": c.name, "type": delta_type(c.dtype), "nullable": True, "metadata": {}}
        for c in columns
    ]
    return DSchema.from_json(json.dumps({"type": "struct", "fields": fields}))


def _import() -> Any:
    try:
        import deltalake
    except ImportError as exc:  # pragma: no cover - the extra is part of every test environment
        raise ImportError(
            "Delta tables need the 'deltalake' package: pip install 'pipeloom[delta]'"
        ) from exc
    return deltalake


class DeltaFsTable(FsTable):
    """One Delta table directory. Same interface and commit semantics as `FsTable`; the version
    is the Delta version plus one, so a table that does not exist is at 0 in both."""

    def _open(self) -> DeltaTable | None:
        if not (self.path / LOG_DIR).is_dir():
            return None
        dt: DeltaTable = _import().DeltaTable(self.path.as_posix())
        return dt

    def _records(self, dt: DeltaTable, limit: int) -> list[dict[str, Any]]:
        """pipeloom's commit records, oldest first."""
        out = [h[KEY] | {"version": h["version"]} for h in dt.history(limit) if KEY in h]
        out.reverse()
        return out

    def current(self) -> FsCommit | None:
        dt = self._open()
        if dt is None:
            return super().current()  # a view, or nothing
        records = self._records(dt, TOKEN_LOG_SIZE)
        fields = json.loads(dt.schema().to_json())["fields"]
        names = [f["name"] for f in fields]
        columns: Schema | None = None
        for rec in reversed(records):
            if "columns" in rec:
                kept = tuple(Column(**c) for c in rec["columns"])
                if [c.name for c in kept] == names:
                    columns = kept
                break
        if columns is None:
            columns = tuple(Column(f["name"], logical_type(f["type"])) for f in fields)
        adds = dt.get_add_actions(flatten=True)
        paths = [str(p) for p in adds.column("path").to_pylist()]
        counts = [None if n is None else int(n) for n in adds.column("num_records").to_pylist()]
        sizes = [None if n is None else int(n) for n in adds.column("size_bytes").to_pylist()]
        info = {p: FsFile(n, s, None) for p, n, s in zip(paths, counts, sizes, strict=True)}
        known = all(n is not None for n in counts)
        tokens = tuple(
            TokenRecord(r["token"], WriteResult(**r["result"]), r["committed_at"]) for r in records
        )
        last = dt.history(1)
        stamp = next(iter(last))["timestamp"] if last else 0
        return FsCommit(
            version=dt.version() + 1,
            kind="table",
            format="parquet",
            files=tuple(paths),
            columns=columns,
            rows=sum(n for n in counts if n is not None) if known else None,
            bytes=sum(s for s in sizes if s is not None),
            view=None,
            tokens=tokens,
            committed_at=str(stamp),
            file_info=info,
        )

    def applied(self, token: str) -> WriteResult | None:
        dt = self._open()
        if dt is None:
            return None
        for rec in reversed(self._records(dt, TOKEN_LOG_SIZE)):
            if rec["token"] == token:
                return WriteResult(**rec["result"])
        return None

    def commit(
        self,
        *,
        mode: Literal["append", "overwrite", "view"],
        files: Sequence[Path],
        columns: Schema,
        rows: int | None,
        token: str,
        result: WriteResult,
        view: ViewDefinition | None = None,
        file_info: Mapping[str, FsFile] | None = None,
        drop: Collection[str] = (),
        removed_rows: int | None = 0,
        partition_by: Sequence[str] = (),
        expected_version: int | None = None,
    ) -> FsCommit:
        if mode == "view":
            if self._open() is not None:
                raise ValueError(f"{self.path.name} is a Delta table; cannot make it a view")
            return super().commit(
                mode=mode, files=files, columns=columns, rows=rows, token=token, result=result,
                view=view, partition_by=partition_by, expected_version=expected_version,
            )  # fmt: skip
        if drop and mode != "append":
            raise ValueError("only an append commit can drop files")
        for f in files:
            if f.parent != self.path or not f.name.startswith("part-"):
                raise ValueError(f"{f} is not a part file of {self.path}")
        with self._locked():
            return self._delta_commit(
                mode, files, columns, rows, token, result, file_info or {}, set(drop),
                expected_version,
            )  # fmt: skip

    def _delta_commit(
        self,
        mode: Literal["append", "overwrite"],
        files: Sequence[Path],
        columns: Schema,
        rows: int | None,
        token: str,
        result: WriteResult,
        file_info: Mapping[str, FsFile],
        drop: set[str],
        expected_version: int | None,
    ) -> FsCommit:
        deltalake = _import()
        from deltalake.exceptions import CommitFailedError
        from deltalake.transaction import (
            AddAction,
            CommitProperties,
            RemoveAction,
            create_table_with_add_actions,
        )

        dt = self._open()
        have = 0 if dt is None else dt.version() + 1
        if expected_version is not None and expected_version != have:
            raise CommitConflict(
                f"{self.path.name} is at version {have}, the writer read version {expected_version}"
            )
        if dt is None and drop:
            raise ValueError("cannot drop files from a table that does not exist")
        now = int(time.time() * 1000)
        schema = delta_schema(columns)

        def add(path: Path, count: int | None) -> AddAction:
            stats = json.dumps({"numRecords": count}) if count is not None else "{}"
            return AddAction(path.name, path.stat().st_size, {}, now, True, stats)

        def rows_of(f: Path) -> int | None:
            given = file_info.get(f.name)
            if given is not None and given.rows is not None:
                return given.rows
            return rows if len(files) == 1 else None

        adds = [add(f, rows_of(f)) for f in files]
        if result.bytes_written is None:
            result = replace(result, bytes_written=sum(f.stat().st_size for f in files))
        result = replace(result, target_version=have + 1)
        record = {
            "token": token,
            "result": asdict(result),
            "committed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now / 1000)),
            "columns": [asdict(c) for c in columns],
        }
        props = CommitProperties(custom_metadata={KEY: record})
        try:
            if dt is None:
                create_table_with_add_actions(
                    self.path.as_posix(), schema, adds, commit_properties=props
                )
            else:
                same_schema = dt.schema().to_json() == schema.to_json()
                if mode == "append" and same_schema:
                    sizes = {a: (self.path / a).stat().st_size for a in drop}
                    removes = [RemoveAction(n, True, now, sizes[n], {}) for n in sorted(drop)]
                    dt.create_write_transaction(
                        [*adds, *removes], "append", schema, commit_properties=props
                    )
                elif mode == "append":
                    # A schema change rewrites the metadata, which only an overwrite can do: the
                    # files that stay are copied under new names and re-added (no data is read).
                    kept = [n for n in self._names(dt) if n not in drop]
                    copies = []
                    for name in kept:
                        copy = self.new_file("parquet")
                        shutil.copyfile(self.path / name, copy)
                        copies.append(add(copy, (file_info.get(name) or FsFile()).rows))
                    dt.create_write_transaction(
                        [*copies, *adds], "overwrite", schema, commit_properties=props
                    )
                else:
                    dt.create_write_transaction(
                        [*adds], "overwrite", schema, commit_properties=props
                    )
        except CommitFailedError as exc:
            raise CommitConflict(f"{self.path.name}: {exc}") from exc
        del deltalake
        current = self.current()
        assert current is not None
        return current

    def _names(self, dt: DeltaTable) -> list[str]:
        return [str(p) for p in dt.get_add_actions(flatten=True).column("path").to_pylist()]

    def _collect_garbage(self, keep: set[str]) -> None:
        """Replaced files stay: older Delta versions still list them."""
        return
