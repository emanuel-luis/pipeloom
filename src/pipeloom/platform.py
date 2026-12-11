"""Platform seams: clock and identity, so tests can replace both."""

from __future__ import annotations

import getpass
import os
import re
import socket
import sys
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol, TypeVar

T = TypeVar("T")
REPLACE_RETRIES = 10
REPLACE_BACKOFF = 0.05


def retry_permission(fn: Callable[[], T]) -> T:
    """Windows refuses to replace or open a file another process has open; try again."""
    for attempt in range(REPLACE_RETRIES):
        try:
            return fn()
        except PermissionError:
            if sys.platform != "win32" or attempt == REPLACE_RETRIES - 1:
                raise
            time.sleep(REPLACE_BACKOFF)
    raise AssertionError("unreachable")


def write_atomic(path: Path, content: bytes) -> None:
    """Write `content` to a unique temp file next to `path`, then replace it: readers see the
    old or the new file, never a partial one, and concurrent writers never share a temp name."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
    tmp.write_bytes(content)
    try:
        retry_permission(lambda: os.replace(tmp, path))
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


class Clock(Protocol):
    def now(self) -> datetime: ...

    def monotonic(self) -> float: ...


class SystemClock:
    def now(self) -> datetime:
        """Timezone-aware UTC now."""
        return datetime.now(UTC)

    def monotonic(self) -> float:
        return time.monotonic()


# A location kept as written: an absolute path (/x, /Volumes/...), a Windows drive (C:) or a URI
# with a scheme of two letters or more (s3://, file:/x, dbfs:/Volumes/...).
_ABSOLUTE_LOCATION = re.compile(r"/|[A-Za-z]:|[A-Za-z][A-Za-z0-9+.-]+:")


def is_absolute_location(location: str) -> bool:
    """True when a source location must not be joined to a base directory or location."""
    return _ABSOLUTE_LOCATION.match(location) is not None


_ORCHESTRATOR_KEY = re.compile(r"[a-z][a-z0-9_]{0,63}")


def check_orchestrator_id(key: str, value: str) -> None:
    """Raise ValueError unless `key` is `[a-z][a-z0-9_]{0,63}` and `value` 1 to 256 printable
    characters."""
    if not _ORCHESTRATOR_KEY.fullmatch(key):
        raise ValueError(f"orchestrator id key '{key}' must match [a-z][a-z0-9_]{{0,63}}")
    if not 1 <= len(value) <= 256 or not value.isprintable():
        raise ValueError(f"orchestrator id '{key}' needs 1 to 256 printable characters")


@dataclass(frozen=True)
class Identity:
    user: str
    host: str
    orchestrator: str | None = None
    orchestrator_ids: Mapping[str, str] = field(default_factory=dict)


class IdentityProvider(Protocol):
    def identity(self) -> Identity: ...


class LocalIdentity:
    """Identity of the local process: PIPELOOM_USER, else the OS user."""

    def __init__(self, env: Mapping[str, str] | None = None) -> None:
        self._env = os.environ if env is None else env

    def identity(self) -> Identity:
        user = self._env.get("PIPELOOM_USER") or getpass.getuser()
        return Identity(user=user, host=socket.gethostname())
