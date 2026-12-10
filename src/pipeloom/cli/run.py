"""The run command: validate, plan and run the selected models."""

from __future__ import annotations

import json
import os
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final, Literal, cast

import click

from pipeloom.api import Project, ProjectOptions
from pipeloom.cli._drive import drive
from pipeloom.cli._events import Invocation
from pipeloom.cli._options import (
    log_format_option,
    manifest_vars,
    orchestrator_id_option,
    plugin_option,
    project_options,
    select_options,
    state_option,
    target_option,
)
from pipeloom.cli._select import reference_state
from pipeloom.config.types import parse_duration
from pipeloom.diagnostics import Report
from pipeloom.graph.selectors import Selection
from pipeloom.plan.manifest import read_manifest
from pipeloom.runtime.intervals import Backfill
from pipeloom.runtime.run import RunOptions

_HASH = re.compile(r"^[0-9a-fA-F]{64}$")
_RUN_ID = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


def _plan_hash(ctx: click.Context, param: click.Parameter, value: str | None) -> str | None:
    if value is not None and not _HASH.match(value):
        raise click.BadParameter("must be 64 hexadecimal characters", ctx=ctx, param=param)
    return None if value is None else value.lower()


def _grace(ctx: click.Context, param: click.Parameter, value: str | None) -> int | None:
    if value is None:
        return None
    try:
        seconds = parse_duration(value)
    except ValueError as err:
        raise click.BadParameter(str(err), ctx=ctx, param=param) from err
    if not isinstance(seconds, int):  # parse_duration lets other types through
        raise click.BadParameter(f"'{value}' is not a duration", ctx=ctx, param=param)
    return seconds


def _run_id(ctx: click.Context, param: click.Parameter, value: str | None) -> str | None:
    if value is not None and not _RUN_ID.match(value):
        raise click.BadParameter(
            "use 1 to 64 letters, digits, dots, underscores or hyphens", ctx=ctx, param=param
        )
    return value


def _started_at(ctx: click.Context, param: click.Parameter, value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as err:
        raise click.BadParameter(
            f"'{value}' is not an ISO 8601 timestamp", ctx=ctx, param=param
        ) from err
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise click.BadParameter(
            f"'{value}' has no UTC offset; write it as 2026-11-04T09:30:00Z or with +HH:MM",
            ctx=ctx,
            param=param,
        )
    return parsed


def _backfill_spec(
    ctx: click.Context, param: click.Parameter, value: str | None
) -> Backfill | None:
    if value is None:
        return None
    try:
        return Backfill.from_json(json.loads(value))
    except (ValueError, KeyError, TypeError) as err:
        raise click.BadParameter(str(err), ctx=ctx, param=param) from err


_NO_RANGE: Final = datetime(1970, 1, 1, tzinfo=UTC)


@click.command()
@project_options
@target_option
@plugin_option
@select_options
@state_option
@click.option(
    "--defer",
    is_flag=True,
    help="Read the parents this run does not select from the relations of the --state "
    "manifest instead of this target's, so a dev run of one model reads the production tables. "
    "Needs --state. Refused for unit invocations and the task boundary (PLX111).",
)
@log_format_option
@click.option(
    "--manifest",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="Run the plan of this manifest instead of compiling the project.",
)
@click.option(
    "--expect-plan-hash",
    callback=_plan_hash,
    default=None,
    metavar="HEX",
    help="Stop with PLX103 unless the plan hash is this sha256.",
)
@click.option(
    "--run-id",
    callback=_run_id,
    default=None,
    help="Name of the run. Reusing it continues that run. Default: a timestamp and a suffix.",
)
@click.option(
    "--full-refresh",
    is_flag=False,
    flag_value="true",
    type=click.BOOL,
    default=False,
    show_default=True,
    help="Rebuild append tables from scratch. Takes an optional true or false.",
)
@click.option(
    "--schema-contract",
    type=click.Choice(["freeze"]),
    default=None,
    help="freeze: fail on a new column, a removed column or a type change, whatever the models "
    "set (ADR-0059). A first build of a table is still allowed. For CI.",
)
@click.option(
    "--run-started-at",
    envvar="PIPELOOM_RUN_STARTED_AT",
    callback=_started_at,
    default=None,
    metavar="ISO8601",
    help="Start time of the run, with a UTC offset (for example the start of the orchestrator "
    "job). Engines use it to make writes idempotent. Needs --run-id. A reused run id keeps "
    "the start it recorded.",
)
@orchestrator_id_option
@click.option("--fail-fast", is_flag=True, help="After the first failure, start no more units.")
@click.option("--no-lock", is_flag=True, help="Do not take the run lock.")
@click.option(
    "--workers",
    envvar="PIPELOOM_WORKERS",
    type=click.IntRange(min=1),
    default=None,
    help="Units to run at once. Default: the target's setting, else min(4, CPUs).",
)
@click.option(
    "--boundary",
    type=click.Choice(["process", "task"]),
    default=None,
    help="process runs units on threads here; task runs each in its own process. "
    "Default: the target's boundary.",
)
@click.option("--warn-error", is_flag=True, help="Exit 1 on warnings too.")
@click.option(
    "--cancel-grace",
    callback=_grace,
    default=None,
    metavar="DURATION",
    help="After a stop request (Ctrl+C, SIGTERM) or a timeout, how long running units may "
    "finish before they are killed, as 30s, 2m or 30. Default: the setting, else 30s.",
)
@click.option(
    "--data-tests",
    type=click.BOOL,
    default=False,
    hidden=True,
    help="Run data tests after each write; pipeloom build sets it for its child processes.",
)
@click.option(
    "--partition-key",
    default=None,
    metavar="KEY",
    help="Run the interval models of the selection over the one window this partition key names "
    "under each model's own partition spec (ADR-0071), as pipeloom backfill does for a range: "
    "windows the ledger holds are not run again. Models without incremental.interval run as in "
    "a normal run. Not with --full-refresh. A key that names no window of a selected model is "
    "PLX133.",
)
@click.option(
    "--skip-unchanged",
    is_flag=True,
    help="Skip a model whose code, config, upstream fingerprints and input data versions are "
    "those of its last successful run and whose table is still there (skip reason up_to_date). "
    "A model whose inputs report no data version, an interval model, a backfill and a full "
    "refresh always run (ADR-0058).",
)
@click.option(
    "--backfill",
    callback=_backfill_spec,
    default=None,
    hidden=True,
    help="The range of pipeloom backfill as JSON; set for its child processes.",
)
def run(
    project_dir: Path,
    vars_: dict[str, Any],
    target: str | None,
    plugins: tuple[str, ...],
    select: tuple[str, ...],
    exclude: tuple[str, ...],
    state: Path | None,
    defer: bool,
    log_format: str,
    manifest: Path | None,
    expect_plan_hash: str | None,
    run_id: str | None,
    run_started_at: datetime | None,
    orchestrator_ids: dict[str, str],
    full_refresh: bool,
    fail_fast: bool,
    no_lock: bool,
    workers: int | None,
    boundary: str | None,
    warn_error: bool,
    cancel_grace: int | None,
    schema_contract: str | None = None,
    data_tests: bool = False,
    backfill: Backfill | None = None,
    partition_key: str | None = None,
    skip_unchanged: bool = False,
) -> None:
    """Run the selected models. Exit codes: 0 ok, 1 a unit or a check failed, 2 bad usage, 130 stopped.

    The first Ctrl+C or SIGTERM stops starting units and gives running ones `--cancel-grace`
    to finish; a second one kills them at once; a third raises KeyboardInterrupt.

    `-s unit:NAME` runs one unit without a lock or run results, and never retries it; the
    process executor uses it.
    """
    if run_started_at is not None and run_id is None:
        raise click.UsageError("--run-started-at needs --run-id")
    if defer and state is None:
        raise click.UsageError("--defer needs --state")
    if partition_key is not None:
        if backfill is not None:
            raise click.UsageError("--partition-key and --backfill exclude each other")
        if full_refresh:
            raise click.UsageError("--partition-key cannot be a full refresh")
        backfill = Backfill(_NO_RANGE, _NO_RANGE, partition_key=partition_key)
    chosen = cast("Literal['process', 'task'] | None", boundary)
    plan = read_manifest(manifest, Report()) if manifest is not None else None
    if plan is not None and chosen is not None and plan.metadata.boundary != chosen:
        raise click.UsageError(
            f"--boundary {chosen} differs from the manifest's boundary "
            f"{plan.metadata.boundary}; compile again to change it"
        )
    opts = ProjectOptions(
        project_dir=project_dir,
        target=target,
        vars=manifest_vars(plan, vars_),
        plugins=plugins,
        boundary=chosen,
        env=os.environ,
    )
    name = click.get_current_context().command.name or "run"  # build and backfill reuse this
    building = name == "build"
    inv = Invocation(name, log_format)
    project = Project(opts, invocation_id=inv.invocation_id)
    bound = project.bind().value
    ref = (  # the unit tests of a build select with --state before any run starts
        reference_state(inv, project_dir, state, bound.loaded.config.name, bound)
        if building and bound is not None
        else None
    )
    run_opts = RunOptions(
        selection=Selection(select, exclude, ref),
        manifest=manifest,
        expect_plan_hash=expect_plan_hash,
        run_id=run_id,
        run_started_at=run_started_at,
        orchestrator_ids=orchestrator_ids,
        full_refresh=full_refresh,
        fail_fast=fail_fast,
        lock=not no_lock,
        workers=workers,
        boundary=chosen,
        warn_error=warn_error,
        cancel_grace=cancel_grace,
        state=state,
        defer=defer,
        data_tests=data_tests,
        schema_contract=cast("Literal['freeze'] | None", schema_contract),
        backfill=backfill,
        skip_unchanged=skip_unchanged,
    )
    call = project.build if building else project.run
    drive(inv, project, bound, orchestrator_ids, lambda bus, ctl: call(run_opts, bus, ctl))
