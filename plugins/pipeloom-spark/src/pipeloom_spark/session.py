"""Opening Spark sessions. The engine never sets conf on a session it did not build."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from typing import Any, Literal

from pipeloom_spark.spec import SparkEngineOptions

Mode = Literal["local", "connect", "active"]

DELTA_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}


ICEBERG_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
ICEBERG_CATALOG = "org.apache.iceberg.spark.SparkCatalog"
ICEBERG_RUNTIMES = ("4.0", "4.1")
"""Spark lines with an `iceberg-spark-runtime` jar (Iceberg 1.12)."""


def iceberg_package(version: str) -> str:
    """Maven coordinates of the Iceberg runtime for the installed pyspark."""
    import pyspark

    line = ".".join(str(pyspark.__version__).split(".")[:2])
    if line not in ICEBERG_RUNTIMES:
        raise ValueError(
            f"Iceberg has no runtime jar for Spark {line}; use Spark {' or '.join(ICEBERG_RUNTIMES)}"
        )
    return f"org.apache.iceberg:iceberg-spark-runtime-{line}_2.13:{version}"


@dataclass
class SessionHandle:
    spark: Any
    mode: Mode
    owned: bool
    """True when this engine built the session; only then does it stop it."""


def active_session() -> Any | None:
    """The session of this thread (`getActiveSession()`), else the default session another thread
    built (`SparkSession.active()`), or None when there is none (or no pyspark)."""
    try:
        from pyspark.sql import SparkSession
    except Exception:  # noqa: BLE001 - no pyspark
        return None
    try:
        found = SparkSession.getActiveSession()
    except Exception:  # noqa: BLE001 - a runtime without it: try the default session
        found = None
    if found is not None:
        return found
    try:
        return SparkSession.active()
    except Exception:  # noqa: BLE001 - no default session (or a runtime without active())
        return None


def resolve_mode(opts: SparkEngineOptions, env: Mapping[str, str]) -> Mode:
    """`auto` picks active (Databricks runtime or an existing session), then connect (a remote
    URL in the options or SPARK_REMOTE), then local."""
    if opts.mode != "auto":
        return opts.mode
    if env.get("DATABRICKS_RUNTIME_VERSION") or active_session() is not None:
        return "active"
    if opts.remote or env.get("SPARK_REMOTE"):
        return "connect"
    return "local"


def _build(opts: SparkEngineOptions, mode: Mode, env: Mapping[str, str]) -> Any:
    from pyspark.sql import SparkSession

    if active_session() is not None:
        raise RuntimeError(
            "a Spark session already exists in this process; set mode: active to use it"
        )
    conf = dict(opts.conf)
    builder = SparkSession.builder.appName(opts.app_name)
    url = ""
    if mode == "connect":
        url = opts.remote or env.get("SPARK_REMOTE", "")
        if not url:
            raise ValueError("mode connect needs `remote` or the SPARK_REMOTE variable")
    local = mode == "local" or url.startswith("local")
    packages: list[str] = []
    base: dict[str, str] = {}
    if local and opts.delta:
        base.update(DELTA_CONF)
    if local and opts.iceberg is not None:
        base["spark.sql.extensions"] = ",".join(
            filter(None, [base.get("spark.sql.extensions"), ICEBERG_EXTENSIONS])
        )
        for name, props in opts.iceberg.catalogs.items():
            base[f"spark.sql.catalog.{name}"] = ICEBERG_CATALOG
            base.update({f"spark.sql.catalog.{name}.{k}": v for k, v in props.items()})
        packages.append(iceberg_package(opts.iceberg.version))
    conf = {**base, **conf}
    for key, value in conf.items():
        builder = builder.config(key, value)
    if local and opts.delta:
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(builder, extra_packages=packages)
    elif packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))
    builder = builder.remote(url) if mode == "connect" else builder.master(opts.master)
    return builder.getOrCreate()


@contextmanager
def _open(opts: SparkEngineOptions, env: Mapping[str, str]) -> Iterator[SessionHandle]:
    mode = resolve_mode(opts, env)
    if mode == "active":
        if opts.conf:
            raise ValueError("`conf` cannot be set with mode active: that session is not ours")
        spark = active_session()
        if spark is None and env.get("DATABRICKS_RUNTIME_VERSION"):
            # A wheel task starts without an active session. The runtime owns the context, so
            # this attaches to it: no conf, and it is never stopped here.
            from pyspark.sql import SparkSession

            spark = SparkSession.builder.getOrCreate()
        if spark is None:
            raise RuntimeError("mode active needs a Spark session, and none is active")
        yield SessionHandle(spark, "active", False)
        return
    spark = _build(opts, mode, env)
    try:
        yield SessionHandle(spark, mode, True)
    finally:
        spark.stop()


def open_session(
    opts: SparkEngineOptions, env: Mapping[str, str]
) -> AbstractContextManager[SessionHandle]:
    """Open a session for one invocation. Only a session built here is stopped on exit."""
    return _open(opts, env)
