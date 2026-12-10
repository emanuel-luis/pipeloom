"""Configuration models for pipeloom.yml, properties files and `@model` arguments.

Every model is frozen and forbids unknown fields. Attribute docstrings become the descriptions
in the exported JSON Schema.
"""

from __future__ import annotations

import json
import keyword
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    SerializerFunctionWrapHandler,
    Tag,
    field_validator,
    model_serializer,
    model_validator,
)
from pydantic_core import PydanticCustomError

from pipeloom.config.partitions import DEFAULT_FORMATS, PartitionSpec
from pipeloom.config.types import Duration, Identifier, RelativePosixPath
from pipeloom.engine.types import LOGICAL_TYPE_PATTERN

Materialized = Literal["table", "incremental", "view", "ephemeral", "intermediate"]
Strategy = Literal["append", "overwrite", "replace_partitions", "merge", "scd2"]
OnSchemaChange = Literal["fail", "ignore", "append_new_columns", "sync_all_columns"]
ContractMode = Literal["evolve", "fail", "drop_value"]
OnViolation = Literal["warn", "drop", "fail"]
SOURCE_REF_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?$"


class _Model(BaseModel):
    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        use_attribute_docstrings=True,
        protected_namespaces=(),
    )


def _exactly_one(model: BaseModel, fields: tuple[str, ...]) -> None:
    given = [f for f in fields if getattr(model, f) is not None]
    if len(given) != 1:
        raise PydanticCustomError(
            "pipeloom_exclusive",
            "exactly one of {fields} is required",
            {"fields": ", ".join(fields)},
        )


class PluginBlock(BaseModel):
    """A plugin selection: `kind` plus the options of that plugin."""

    model_config = ConfigDict(
        frozen=True, extra="allow", use_attribute_docstrings=True, protected_namespaces=()
    )

    kind: str
    """Name of the plugin."""


class SinkBlock(PluginBlock):
    """An event sink."""

    failure_budget: int = 5
    """Consecutive failures before the sink is disabled."""
    buffered: bool = False
    """Run the sink on a background thread."""
    buffer_size: int = 10_000
    """Events held by a buffered sink before the oldest is dropped."""


class ArtifactsConfig(_Model):
    root: str | None = None
    """Directory or volume path where artifacts are written."""
    intermediate_ttl: Duration = 86400
    """How long the persisted results of `intermediate` models are kept after their run ended.
    0 deletes them when a run succeeds. Default 1d."""


class RuntimeSettings(_Model):
    """Settings a target may override."""

    engine: PluginBlock | None = None
    """Engine plugin."""
    catalog: PluginBlock | None = None
    """Catalog plugin."""
    naming: PluginBlock | None = None
    """Naming strategy plugin."""
    state: PluginBlock | None = None
    """State store plugin."""
    workers: int | None = Field(default=None, ge=1)
    """Maximum concurrent units."""
    boundary: Literal["process", "task"] | None = None
    """Whether units share a process or run as separate tasks."""
    cancel_grace: Duration | None = None
    """Time a stopped or timed-out unit gets to finish before it is killed. Default 30s."""
    artifacts: ArtifactsConfig | None = None
    """Where artifacts go."""
    deploy: PluginBlock | None = None
    """How an orchestrator deploys and runs the plan: a `renderers` plugin and its options."""


class TargetConfig(RuntimeSettings):
    """One deployment target."""

    sources: TargetSources | None = None
    """Source group overrides, deep-merged over the groups by name; an explicit null removes a
    key. A list of groups with `name`, or (deprecated) a mapping of group name to group."""


class SchemaContractConfig(_Model):
    """What a schema change does, per kind of change (ADR-0059). An entity left unset is `evolve`.

    `drop_value` discards the change and keeps the target's shape: the new column is dropped,
    or the batch column is cast to the target's type. Not for `new_table`, which has nothing to
    keep."""

    new_table: Literal["evolve", "fail"] | None = None
    """The target does not exist yet. `fail` rejects the first build."""
    new_column: ContractMode | None = None
    """The batch has a column the target lacks. `fail` also rejects a removed column."""
    type_change: Literal["evolve", "fail", "drop_value"] | None = None
    """A column has another type. `evolve` accepts only a lossless widening."""


class WriteConfig(_Model):
    strategy: Strategy | None = None
    """How rows reach the target."""
    unique_key: list[str] | None = None
    """Columns that identify a row (merge and scd2)."""
    update_condition: str | None = None
    """Extra condition for updating a matched row (merge)."""
    deletes: DeletesConfig | None = None
    """How deleted rows are recognised and applied."""
    on_schema_change: OnSchemaChange = "fail"
    """Policy when the output schema differs from the target. Deprecated since 1.6 (PLV050):
    use `schema_contract`, which wins when both are set."""
    schema_contract: SchemaContractConfig | None = None
    """Since 1.6 (ADR-0059): the mode per kind of schema change."""
    options: dict[str, Any] = Field(default_factory=dict)
    """Engine-specific write options."""
    table_properties: dict[str, str] = Field(default_factory=dict)
    """Properties set on the target table."""
    tracked_columns: list[str] | None = None
    """Columns whose change opens a new scd2 row; default all."""


class DeletesConfig(_Model):
    column: str
    """Column that marks a deleted row."""
    value: Any = True
    """Value of the column that means deleted."""
    mode: Literal["hard", "soft"] = "hard"
    """Remove the row, or keep it flagged."""


class IntervalConfig(_Model):
    """Interval incrementals (ADR-0054): the model runs one half-open UTC window at a time."""

    event_time: str = Field(min_length=1)
    """Column of the input and of the output that places a row in a window."""
    grain: Literal["hour", "day", "week", "month", "year"]
    """Window length. Windows start at the grain boundary in UTC; weeks start on Monday."""
    begin: datetime
    """ISO date or date-time; the first window is the one that holds it. Naive means UTC."""
    lookback: int = Field(default=0, ge=0)
    """Windows before the first missing one that run again."""
    partition_format: str | None = None
    """How a window is named as a partition key (ADR-0071): `%Y`, `%m`, `%d` and `%H` tokens and
    literal text. Unset uses the default of the grain, such as `%Y-%m-%d` for a day (since 1.5)."""

    def partition_spec(self) -> PartitionSpec:
        """The spec of this interval; ValueError when `partition_format` is invalid (PLP418)."""
        return PartitionSpec(self.grain, self.partition_format or DEFAULT_FORMATS[self.grain])

    @field_validator("begin")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


class IncrementalConfig(_Model):
    input: Identifier
    """Alias of the input that is filtered."""
    column: str | None = None
    """Column compared with the watermark."""
    lookback: Duration = 0
    """Reprocess this much before the watermark."""
    watermark_source: Literal["state", "target"] = "state"
    """Where the watermark is read from."""
    interval: IntervalConfig | None = None
    """Process the input in windows of event_time instead of after a watermark (since 1.3)."""
    on_cursor_value_missing: Literal["raise", "include", "exclude"] | None = None
    """Rows whose `column` is null: fail the unit, keep them in every batch, or drop and count
    them. Unset keeps the 1.0 behavior (the watermark filter drops them, unreported). Watermark
    models only (since 1.3)."""


class CheckConfig(_Model):
    not_null: list[str] | None = None
    accepted_values: AcceptedValuesCheck | None = None
    range: RangeCheck | None = None
    regex: RegexCheck | None = None
    unique: list[str] | None = None
    row_count: RowCountCheck | None = None
    freshness: FreshnessCheck | None = None

    @model_validator(mode="after")
    def _one_check(self) -> CheckConfig:
        _exactly_one(self, tuple(type(self).model_fields))
        return self


class AcceptedValuesCheck(_Model):
    column: str
    values: list[Any]


class RangeCheck(_Model):
    column: str
    min: float | None = None
    max: float | None = None


class RegexCheck(_Model):
    column: str
    pattern: str


class ChangeThreshold(_Model):
    """A comparison of a number against `value` (the shared Threshold of ADR-0057)."""

    op: Literal["<", "<=", ">", ">=", "==", "!="]
    value: float


class AnomalyConfig(_Model):
    """A z-score over the same check's values in comparable earlier runs (ADR-0057)."""

    window: int = Field(default=14, ge=2)
    """Comparable runs the baseline holds at most."""
    sigma: float = Field(default=3.0, gt=0)
    """The check fails when the score is above this in absolute value."""
    warmup: int = Field(default=7, ge=2)
    """Fewer baseline points than this give no verdict."""

    @model_validator(mode="after")
    def _warmup_within_window(self) -> AnomalyConfig:
        if self.warmup > self.window:
            raise ValueError("anomaly.warmup cannot exceed anomaly.window")
        return self


class RowCountCheck(_Model):
    min: int | None = None
    max: int | None = None
    change_vs_last: ChangeThreshold | None = None
    """Since 1.6: the absolute relative change from the last comparable run must pass this."""
    anomaly: AnomalyConfig | None = None
    """Since 1.6: the count must not be a z-score outlier of the comparable runs."""


class FreshnessCheck(_Model):
    column: str
    max_age: Duration


class ExpectationConfig(_Model):
    name: Identifier
    """Name shown in results."""
    check: CheckConfig | None = None
    """A portable check."""
    expr: str | None = None
    """An engine-dialect predicate."""
    on_violation: OnViolation = "fail"
    """What happens to rows or runs that violate it."""

    @model_validator(mode="after")
    def _check_or_expr(self) -> ExpectationConfig:
        _exactly_one(self, ("check", "expr"))
        return self


class QualityConfig(_Model):
    quarantine: bool = False
    """Write dropped rows to a quarantine table."""
    max_drop_ratio: float | None = Field(default=None, ge=0, le=1)
    """Fail the unit when more than this share of rows is dropped."""


class ModelSettings(_Model):
    """Settings a model may inherit from defaults."""

    materialized: Materialized | None = None
    """How the model is stored."""
    write: WriteConfig | None = None
    """Write behaviour."""
    incremental: IncrementalConfig | None = None
    """Incremental processing."""
    partition_by: list[str] | None = None
    """Partition columns."""
    cluster_by: list[str] | None = None
    """Clustering columns."""
    expectations: list[ExpectationConfig] | None = None
    """Data quality expectations."""
    quality: QualityConfig | None = None
    """Quarantine settings."""
    tags: list[str] | None = None
    """Tags used by selectors."""
    retries: int | None = Field(default=None, ge=0)
    """Retries after a failure."""
    retry_delay: Duration | None = None
    """Base delay between retries."""
    retry_on: Literal["transient", "any"] | None = None
    """Which failures are retried."""
    timeout: Duration | None = None
    """Time limit per attempt."""
    frame_api: Literal["native", "narwhals"] | None = None
    """Frame type passed to Python bodies."""
    schema_: str | None = Field(default=None, alias="schema")
    """Schema (namespace) of the target relation."""
    catalog: str | None = Field(default=None, min_length=1)
    """Catalog of the target relation; wins over the naming strategy's catalog."""
    sql_dialect: str | None = Field(default=None, min_length=1)
    """sqlglot dialect of the model's `ctx.sql` queries; translated when it differs from the
    engine's (needs the sqlglot extra)."""
    meta: dict[str, Any] | None = None
    """Free-form metadata."""

    @field_validator("sql_dialect")
    @classmethod
    def _known_dialect(cls, value: str | None) -> str | None:
        """A sqlglot dialect name when sqlglot is installed; any string otherwise (PLC513 then
        reports a translation it cannot do)."""
        if value is None:
            return value
        try:
            from sqlglot.dialects.dialect import Dialects
        except ImportError:
            return value
        known = sorted(d.value for d in Dialects if d.value)
        if value not in known:
            raise ValueError(f"unknown sql_dialect '{value}'; sqlglot knows {', '.join(known)}")
        return value


class ResolvedModelConfig(_Model):
    """ModelSettings with concrete defaults, after defaults cascade."""

    materialized: Materialized = "table"
    write: WriteConfig = Field(default_factory=WriteConfig)
    incremental: IncrementalConfig | None = None
    partition_by: list[str] = Field(default_factory=list)
    cluster_by: list[str] = Field(default_factory=list)
    expectations: list[ExpectationConfig] = Field(default_factory=list)
    quality: QualityConfig = Field(default_factory=QualityConfig)
    tags: list[str] = Field(default_factory=list)
    retries: int = Field(default=0, ge=0)
    retry_delay: Duration = 1
    retry_on: Literal["transient", "any"] = "transient"
    timeout: Duration | None = None
    frame_api: Literal["native", "narwhals"] = "native"
    schema_: str | None = Field(default=None, alias="schema")
    catalog: str | None = Field(default=None, min_length=1)
    """Catalog of the target relation; wins over the naming strategy's catalog."""
    sql_dialect: str | None = None
    """Kept out of the checksum and the manifest while None, so older plans keep their hash."""
    meta: dict[str, Any] = Field(default_factory=dict)
    description: str | None = Field(default=None, exclude=True)
    """What the model holds. Excluded from dumps, so it stays out of checksums and the manifest."""


class FolderSettings(ModelSettings):
    """One folder of the `models:` tree in pipeloom.yml: settings written as `+key`, and
    sub-folders written as plain keys."""

    model_config = ConfigDict(alias_generator=lambda name: "+" + name)
    schema_: str | None = Field(default=None, alias="+schema")
    """Schema (namespace) of the target relation."""
    folders: dict[str, FolderSettings] = Field(default_factory=dict, alias="folders")
    """Sub-folders by name. YAML writes them as plain keys; validation gathers them here."""

    @model_validator(mode="before")
    @classmethod
    def _gather_folders(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        out = {k: v for k, v in data.items() if str(k).startswith("+")}
        folders = {k: v for k, v in data.items() if not str(k).startswith("+")}
        return {**out, "folders": folders} if folders else out


class InputConfig(_Model):
    ref: Identifier | None = None
    """Name of another model."""
    source: str | None = Field(default=None, pattern=SOURCE_REF_PATTERN)
    """Name of a declared source, or `group.table` for a table of a source group."""

    @model_validator(mode="after")
    def _ref_or_source(self) -> InputConfig:
        _exactly_one(self, ("ref", "source"))
        return self


def _unique_columns(value: list[ColumnConfig] | None) -> list[ColumnConfig] | None:
    names = [c.name for c in value or ()]
    dupes = sorted({n for n in names if names.count(n) > 1})
    if dupes:
        raise ValueError(f"duplicate column name(s) {', '.join(dupes)}")
    return value


class ColumnConfig(_Model):
    """One column of a model contract."""

    name: str = Field(min_length=1)
    """Column name, case-sensitive."""
    dtype: str = Field(pattern=LOGICAL_TYPE_PATTERN)
    """Logical type, for example int64, string, decimal(18,2) or timestamp[us, UTC]."""
    nullable: bool = True
    """False makes a null in the column a contract violation."""
    description: str | None = Field(default=None, exclude=True)
    """What the column holds. Not part of the checksum or the plan hash."""
    sensitive: bool = Field(default=False, exclude=True)
    """True masks the column's values in samples (`pipeloom diff --samples`). Not in checksums."""


def _ref_or_source(value: Any) -> Any:
    """`ref()` and `source()` return authoring's Ref and SourceRef, which import this module,
    so they are matched by type name here instead of imported."""
    kind = type(value).__name__
    if kind == "Ref" and isinstance(getattr(value, "name", None), str):
        return {"ref": value.name}
    if kind == "SourceRef" and hasattr(value, "group") and hasattr(value, "table"):
        return {"source": f"{value.group}.{value.table}"}
    return value


class RelationshipsCheck(_Model):
    """Every non-null `column` value of the model must exist in `field` of `to`."""

    column: str
    """Column of the model that holds the key."""
    to: InputConfig
    """The parent: another model (ref) or a source."""
    field: str
    """Column of the parent the key must match."""

    @field_validator("to", mode="before")
    @classmethod
    def _typed_to(cls, value: Any) -> Any:
        return _ref_or_source(value)


class ReconcileFilter(_Model):
    column: str
    op: Literal["<", "<=", ">", ">=", "==", "!="] = "=="
    value: Any


class ReconcileCheck(_Model):
    """Since 1.6 (ADR-0057): the model's `agg` of `measure` per `group_by` group must equal the
    parent's, within a tolerance. A group on only one side is a difference."""

    to: InputConfig
    """The other side: another model (ref) or a source."""
    group_by: list[str] = Field(min_length=1)
    """Group columns of the model."""
    parent_group_by: list[str] | None = None
    """Group columns of the parent, parallel to group_by; unset means the same names."""
    agg: Literal["sum", "count", "min", "max", "mean"] = "sum"
    measure: str | None = None
    """Column of the model that agg reads; not used by count, which counts rows."""
    parent_measure: str | None = None
    """Column of the parent that agg reads; unset means measure."""
    where: list[ReconcileFilter] = Field(default_factory=list)
    """Filters on the model side (all must hold)."""
    parent_where: list[ReconcileFilter] = Field(default_factory=list)
    """Filters on the parent side."""
    abs_tolerance: float = Field(default=0.0, ge=0)
    """A group matches when the difference is at most this."""
    rel_tolerance: float = Field(default=0.0, ge=0)
    """Or when the difference is at most this share of the parent's absolute value."""

    @field_validator("to", mode="before")
    @classmethod
    def _typed_to(cls, value: Any) -> Any:
        return _ref_or_source(value)

    @model_validator(mode="after")
    def _shape(self) -> ReconcileCheck:
        if self.agg != "count" and self.measure is None:
            raise PydanticCustomError(
                "pipeloom_required", "measure is required unless agg is count"
            )
        if self.parent_group_by is not None and len(self.parent_group_by) != len(self.group_by):
            raise PydanticCustomError(
                "pipeloom_length", "parent_group_by must have as many columns as group_by"
            )
        return self


class DataCheckConfig(_Model):
    not_null: list[str] | None = None
    unique: list[str] | None = None
    relationships: RelationshipsCheck | None = None
    reconcile: ReconcileCheck | None = None
    """Since 1.6; absent from dumps while unset, so earlier checksums and plan hashes hold."""

    @model_serializer(mode="wrap")
    def _drop_unset(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out: dict[str, Any] = handler(self)
        if out.get("reconcile") is None:
            out.pop("reconcile", None)
        return out

    def parent(self) -> InputConfig | None:
        """The other relation this check reads, when it has one."""
        other = self.relationships or self.reconcile
        return None if other is None else other.to

    @model_validator(mode="after")
    def _one_check(self) -> DataCheckConfig:
        _exactly_one(self, tuple(type(self).model_fields))
        return self


class DataTestConfig(_Model):
    """A check run against the whole written table after the write (ADR-0045)."""

    name: Identifier
    """Name shown in results."""
    check: DataCheckConfig
    """The check."""
    on_violation: Literal["warn", "fail"] = "fail"
    """warn records the count; fail fails the unit with PLQ303 (the data stays written)."""
    blocking: bool | None = None
    """Since 1.3 (ADR-0056): with `on_violation: fail`, whether a failure skips the model's
    descendants. Unset means true. false still fails the unit and the run, but the descendants
    run."""

    @model_serializer(mode="wrap")
    def _drop_unset(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        """`blocking` is absent while unset, so 1.0 checksums and plan hashes hold."""
        out: dict[str, Any] = handler(self)
        if out.get("blocking") is None:
            out.pop("blocking", None)
        return out


class GivenConfig(_Model):
    """Rows for a unit test: inline or from a CSV file."""

    rows: list[dict[str, Any]] | None = None
    """The rows, one mapping per row."""
    csv: RelativePosixPath | None = None
    """A CSV file with a header, relative to the project dir; an empty field is null."""
    columns: list[ColumnConfig] | None = None
    """Logical types of the columns; others are taken from the upstream contract or inferred."""

    @model_validator(mode="after")
    def _rows_or_csv(self) -> GivenConfig:
        _exactly_one(self, ("rows", "csv"))
        return self


class UnitTestConfig(_Model):
    """A unit test: the model body run on given input rows, compared with expected rows."""

    name: Identifier
    """Name of the case, unique per model."""
    given: dict[Identifier, GivenConfig] = Field(default_factory=dict)
    """Rows for every input alias of the model."""
    expect: GivenConfig
    """Expected output rows; only their columns are compared, in any order."""


class ModelConfig(ModelSettings):
    """One resolved model entry, built from a `@model` function (never read from YAML)."""

    name: Identifier
    """Unique model name."""
    description: str | None = None
    """What the model holds."""
    python: str = Field(pattern=r"^[A-Za-z_][\w.]*:[A-Za-z_]\w*$")
    """Python body as `module:function`."""
    inputs: dict[Identifier, InputConfig] = Field(default_factory=dict)
    """Local aliases bound to refs or sources."""
    columns: list[ColumnConfig] | None = None
    """Model contract: the exact output columns, checked before every write (PLM208)."""
    data_tests: list[DataTestConfig] | None = None
    """Checks `pipeloom build` runs against the written table (ADR-0045)."""

    @field_validator("columns")
    @classmethod
    def _unique_columns(cls, value: list[ColumnConfig] | None) -> list[ColumnConfig] | None:
        return _unique_columns(value)

    @field_validator("inputs")
    @classmethod
    def _alias_names(cls, value: dict[str, InputConfig]) -> dict[str, InputConfig]:
        for alias in value:
            if alias == "ctx" or keyword.iskeyword(alias):
                raise ValueError(f"'{alias}' cannot be an input alias")
        return value


class DecoratorArgs(ModelSettings):
    """The arguments of `@model`, as plain data (ADR-0050 point 1)."""

    name: Identifier | None = None
    description: str | None = None
    inputs: dict[Identifier, InputConfig | Identifier] = Field(default_factory=dict)
    columns: list[ColumnConfig] | None = None
    data_tests: list[DataTestConfig] | None = None

    @field_validator("name")
    @classmethod
    def _not_ctx(cls, value: str | None) -> str | None:
        if value == "ctx":
            raise ValueError("'ctx' is reserved for the model context")
        return value

    @field_validator("meta")
    @classmethod
    def _json_meta(cls, value: dict[str, Any] | None) -> dict[str, Any] | None:
        """In YAML every value is JSON; a Python value may not be (ADR-0050 point 10)."""
        try:
            json.dumps(value, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"meta values must be JSON: {exc}") from None
        return value

    @field_validator("columns")
    @classmethod
    def _unique_columns(cls, value: list[ColumnConfig] | None) -> list[ColumnConfig] | None:
        return _unique_columns(value)

    @field_validator("inputs")
    @classmethod
    def _alias_names(cls, value: dict[str, InputConfig | str]) -> dict[str, InputConfig | str]:
        for alias in value:
            if alias == "ctx" or keyword.iskeyword(alias):
                raise ValueError(f"'{alias}' cannot be an input alias")
        return value


class SourceConfig(_Model):
    name: Identifier
    """Unique source name."""
    description: str | None = None
    """What the source holds."""
    format: str | None = None
    """File or table format."""
    location: str | None = None
    """Path or URI of the data."""
    table: str | None = None
    """Table name in the catalog."""
    options: dict[str, Any] = Field(default_factory=dict)
    """Reader options."""
    tags: list[str] = Field(default_factory=list)
    """Tags used by selectors."""
    meta: dict[str, Any] = Field(default_factory=dict)
    """Free-form metadata."""
    freshness: FreshnessCheck | None = None
    """Since 1.6: read by `pipeloom sources freshness` (ADR-0057)."""

    @model_validator(mode="after")
    def _location_or_table(self) -> SourceConfig:
        _exactly_one(self, ("location", "table"))
        return self


class SourceTableConfig(_Model):
    """One table of a source group (mapping form). Keys it leaves out come from the group."""

    description: str | None = None
    """What the table holds."""
    location: str | None = None
    """Path joined to the group location."""
    table: str | None = None
    """Table name, qualified by the group schema. Without location or table, the key is used."""
    schema_: str | None = Field(default=None, alias="schema")
    """Schema that qualifies the table name; replaces the group schema."""
    format: str | None = None
    """File or table format; replaces the group format."""
    options: dict[str, Any] | None = None
    """Reader options, merged over the group options."""
    tags: list[str] | None = None
    """Tags added to the group tags."""
    meta: dict[str, Any] | None = None
    """Free-form metadata, merged over the group meta."""
    freshness: FreshnessCheck | None = None
    """Since 1.6: the newest value of `column` must be younger than `max_age` (ADR-0057)."""
    enabled: bool = True
    """false leaves the table out (since 1.4). In a target block it applies to that target only;
    the merged value wins, so a target may set true again."""

    @model_validator(mode="after")
    def _not_both(self) -> SourceTableConfig:
        if self.location is not None and self.table is not None:
            raise PydanticCustomError(
                "pipeloom_exclusive", "at most one of location, table is allowed"
            )
        return self


class SourceTable(SourceTableConfig):
    """One table of a source group. Keys it leaves out come from the group."""

    name: Identifier
    """Table name, unique in its group."""


class _SourceGroupKeys(_Model):
    """The keys a source group has in both forms (ADR-0070)."""

    enabled: bool = True
    """false leaves the group and all its tables out (since 1.4). In a target block it applies to
    that target only; the merged value wins, so a target may set true again."""
    description: str | None = None
    """What the group holds."""
    format: str | None = None
    """File or table format of its tables."""
    location: str | None = None
    """Base path or URI that table locations are joined to."""
    schema_: str | None = Field(default=None, alias="schema")
    """Schema that qualifies table names."""
    options: dict[str, Any] = Field(default_factory=dict)
    """Reader options."""
    tags: list[str] = Field(default_factory=list)
    """Tags used by selectors."""
    meta: dict[str, Any] = Field(default_factory=dict)
    """Free-form metadata."""


class SourceGroupConfig(_SourceGroupKeys):
    """A group of source tables that share a format, a location or a schema (mapping form)."""

    tables: dict[Identifier, SourceTableConfig | None] = Field(default_factory=dict)
    """Tables by name. An empty entry reads the table named by its key."""


class SourceGroup(_SourceGroupKeys):
    """A group of source tables that share a format, a location or a schema."""

    name: Identifier
    """Group name, unique in the project."""
    tables: list[SourceTable] = Field(default_factory=list)
    """The tables. A table with neither location nor table reads the table named by `name`."""


class _Named(BaseModel):
    model_config = ConfigDict(frozen=True, extra="allow", use_attribute_docstrings=True)

    name: Identifier
    """Name of the group or table it overrides or adds."""


class SourceTableOverride(_Named):
    """Keys of one table, deep-merged over the table of the same name."""


class SourceGroupOverride(_Named):
    """Keys of one group, deep-merged over the group of the same name."""

    tables: list[SourceTableOverride] = Field(default_factory=list)
    """Table overrides by name."""


def _source_form(value: Any) -> str:
    """Tag of a `sources` block: its Python type picks the branch (ADR-0070 point 4)."""
    return "list" if isinstance(value, list) else "mapping"


SOURCE_FORMS = ("list", "mapping")
"""Tags of the two `sources` forms; pydantic puts them in error locations."""

ProjectSources = Annotated[
    Annotated[list[SourceGroup], Tag("list")]
    | Annotated[dict[Identifier, SourceGroupConfig], Tag("mapping")],
    Discriminator(_source_form),
]
TargetSources = Annotated[
    Annotated[list[SourceGroupOverride], Tag("list")]
    | Annotated[dict[Identifier, dict[str, Any]], Tag("mapping")],
    Discriminator(_source_form),
]


class PropertiesEntry(_Model):
    """A properties entry: the description, settings and contract of a model defined elsewhere."""

    name: Identifier
    """Name of the model it describes."""
    description: str | None = None
    """What the model holds."""
    config: ModelSettings | None = None
    """Model settings, below the model's own and above the `models:` tree."""
    columns: list[ColumnConfig] | None = None
    """Model contract, used when the model declares none itself."""
    data_tests: list[DataTestConfig] | None = None
    """Checks run against the written table, used when the model sets none itself (ADR-0045)."""
    unit_tests: list[UnitTestConfig] | None = None
    """Cases `pipeloom test` runs on given rows, keyed by input alias (ADR-0045)."""

    @field_validator("columns")
    @classmethod
    def _unique_columns(cls, value: list[ColumnConfig] | None) -> list[ColumnConfig] | None:
        return _unique_columns(value)


class PropertiesFile(_Model):
    """A properties file: any `*.yml` or `*.yaml` under model_paths."""

    models: list[PropertiesEntry] = Field(default_factory=list)
    """Properties entries, one per model."""


class EventsConfig(_Model):
    sinks: list[SinkBlock] = Field(default_factory=list)
    """Event sinks."""


class ProjectConfig(RuntimeSettings):
    """The pipeloom.yml file."""

    config_version: Literal[1]
    """Schema version of this file."""
    name: Identifier
    """Project name."""
    model_paths: list[RelativePosixPath] = Field(default_factory=lambda: ["models"])
    """Directories that hold model files."""
    python_paths: list[RelativePosixPath] = Field(default_factory=lambda: ["."])
    """Directories added to sys.path when models run."""
    model_packages: list[Annotated[str, Field(pattern=r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)*$")]] = Field(
        default_factory=list
    )
    """Installed packages whose modules hold models, by dotted name."""
    vars: dict[str, Any] = Field(default_factory=dict)
    """Variables for ${var:name}."""
    models: FolderSettings = Field(default_factory=FolderSettings)
    """Model settings by folder: `+key` settings apply to every model below that folder, and
    plain keys name sub-folders of model_paths. Root `+key` settings are project defaults."""
    sources: ProjectSources = Field(default_factory=list)
    """Source groups: a list of groups with `name`, or (deprecated) a mapping of group name to
    group."""
    targets: dict[Identifier, TargetConfig] = Field(min_length=1)
    """Deployment targets."""
    default_target: Identifier | None = None
    """Target used when none is selected."""
    ephemeral_fanout_warn: int = 3
    """Warn when an ephemeral model feeds more units than this."""
    events: EventsConfig = Field(default_factory=EventsConfig)
    """Event sinks."""
