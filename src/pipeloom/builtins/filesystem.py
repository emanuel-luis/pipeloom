"""Filesystem catalog: tables are directories under a root, laid out `<root>/[<catalog>/]<schema>/<name>/`."""

from __future__ import annotations

from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Literal

from pydantic import Field

from pipeloom.builtins.delta_table import DeltaFsTable
from pipeloom.builtins.fs_table import FsTable
from pipeloom.config.types import ProjectPath
from pipeloom.engine.protocols import Catalog
from pipeloom.engine.types import CatalogCapabilities, Namespace, Schema, TargetRef
from pipeloom.platform import Clock, SystemClock
from pipeloom.plugins import API_VERSION, OptionsModel, PluginSpec


class FilesystemOptions(OptionsModel):
    root: ProjectPath = Field(".", validate_default=True)
    """Directory under which schemas and tables are laid out."""
    format: Literal["parquet", "csv", "ndjson", "delta"] = "parquet"
    """File format of the part files engines write. `delta` writes Parquet parts and a Delta log
    (needs the `deltalake` package, ADR-0063)."""


def _segment(value: str) -> str:
    if (
        not value
        or value in (".", "..")
        or ":" in value
        or any(ord(c) < 32 for c in value)
        or PurePosixPath(value).name != value
        or PureWindowsPath(value).name != value
    ):
        raise ValueError(f"{value!r} is not usable as a directory name")
    return value


class FilesystemCatalog:
    """A target's catalog, when it has one, is a leading directory: `<root>/<catalog>/<schema>/<name>/`."""

    def __init__(self, root: Path, *, format: str = "parquet", clock: Clock | None = None) -> None:
        self.root = root
        self.delta = format == "delta"
        self.format = "parquet" if self.delta else format
        self._clock = clock or SystemClock()

    def _dir(self, catalog: str | None, schema: str) -> Path:
        base = self.root if catalog is None else self.root / _segment(catalog)
        return base / _segment(schema)

    def table(self, target: TargetRef) -> FsTable:
        path = self._dir(target.catalog, target.schema) / _segment(target.name)
        if self.delta:
            return DeltaFsTable(path, clock=self._clock)
        return FsTable(path, clock=self._clock)

    def exists(self, target: TargetRef) -> bool:
        return self.table(target).current() is not None

    def ensure_namespace(self, ns: Namespace) -> None:
        self._dir(ns.catalog, ns.schema).mkdir(parents=True, exist_ok=True)

    def table_schema(self, target: TargetRef) -> Schema | None:
        commit = self.table(target).current()
        return None if commit is None else commit.columns

    def data_version(self, target: TargetRef) -> str | None:
        """The commit version and time (ADR-0058)."""
        commit = self.table(target).current()
        return None if commit is None else f"{commit.version}@{commit.committed_at}"


def _build(opts: Any) -> Catalog:
    return FilesystemCatalog(Path(opts.root), format=opts.format)


SPEC: PluginSpec[Catalog] = PluginSpec(
    "filesystem",
    "filesystem",
    "catalogs",
    API_VERSION,
    _build,
    FilesystemOptions,
    compatible_engines=frozenset({"polars", "pandas"}),
    capabilities=CatalogCapabilities(views=True),
    description="Tables as part files under a directory, committed atomically.",
)
