"""Unit fingerprints for `build --skip-unchanged` (ADR-0058).

A unit's stamp is kept in the state store as a watermark of its own, under the key
`<unit>#fingerprint`, so every executor and state store plugin sees it without a new protocol.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Final

from pipeloom.engine.protocols import Catalog, VersionedCatalog
from pipeloom.engine.types import TargetRef
from pipeloom.plan.manifest import canonical_json
from pipeloom.plan.model import Plan, PlanSource
from pipeloom.state.types import StateKey, StateStore, Watermark

SUFFIX: Final = "#fingerprint"
DIRTY: Final = "dirty"


def data_version(catalog: Catalog, target: TargetRef) -> str | None:
    """The catalog's data version of `target`, None when it cannot tell (ADR-0058)."""
    if not isinstance(catalog, VersionedCatalog):
        return None
    return catalog.data_version(target)


@dataclass(frozen=True)
class Stamp:
    fingerprint: str
    own: str | None
    """The data version of the unit's own target right after its write."""


def _local_digest(path: Path) -> str | None:
    if not path.exists():
        return None
    files = [path] if path.is_file() else sorted(p for p in path.rglob("*") if p.is_file())
    parts = []
    for f in files:
        st = f.stat()
        parts.append(
            [f.relative_to(path).as_posix() if path.is_dir() else "", st.st_size, st.st_mtime_ns]
        )
    return hashlib.sha256(json.dumps(parts).encode()).hexdigest()


class Fingerprints:
    def __init__(
        self,
        *,
        plan: Plan,
        catalog: Catalog,
        state: StateStore,
        project: str,
        target: str,
        project_dir: Path,
        vars: Mapping[str, Any],
        engine: str,
        run_id: str,
        now: Callable[[], datetime],
        to_ref: Callable[[str], TargetRef],
        deferred: frozenset[str],
    ) -> None:
        self._plan = plan
        self._catalog = catalog
        self._state = state
        self._project = project
        self._target = target
        self._dir = project_dir
        self._vars = dict(vars)
        self._engine = engine
        self._run_id = run_id
        self._now = now
        self._to_ref = to_ref
        self._deferred = deferred

    def _key(self, unit_id: str) -> StateKey:
        return StateKey(self._project, self._target, unit_id + SUFFIX)

    def stored(self, unit_id: str) -> Stamp | None:
        wm = self._state.get_watermark(self._key(unit_id))
        if wm is None or wm.value == DIRTY:
            return None
        try:
            doc = json.loads(wm.value)
            return Stamp(doc["fp"], doc.get("own"))
        except (ValueError, KeyError, TypeError):
            return None

    def _put(self, unit_id: str, text: str) -> None:
        key = self._key(unit_id)
        cur = self._state.get_watermark(key)
        self._state.cas_watermark(key, cur, Watermark(text, "string", self._run_id, self._now()))

    def mark_dirty(self, unit_id: str) -> None:
        """Called before a unit runs: a failed write must not leave the old stamp valid."""
        self._put(unit_id, DIRTY)

    def remember(self, unit_id: str, fingerprint: str) -> None:
        node = self._plan.nodes[self._plan.units[unit_id].nodes[-1]]
        own = None if node.relation is None else data_version(self._catalog, node.relation)
        self._put(unit_id, json.dumps({"fp": fingerprint, "own": own}))

    def own_version(self, unit_id: str) -> tuple[bool, str | None]:
        """(target exists, its data version)."""
        node = self._plan.nodes[self._plan.units[unit_id].nodes[-1]]
        if node.relation is None:
            return False, None
        return self._catalog.exists(node.relation), data_version(self._catalog, node.relation)

    def _source(self, source: PlanSource) -> str | None:
        if source.table is not None:
            return data_version(self._catalog, self._to_ref(source.table))
        location = source.location or ""
        if "://" in location:
            return None
        path = Path(location)
        return _local_digest(path if path.is_absolute() else self._dir / path)

    def compute(self, unit_id: str) -> tuple[str | None, str | None]:
        """(fingerprint, None), or (None, the reason the unit cannot be fingerprinted)."""
        plan = self._plan
        unit = plan.units[unit_id]
        parts: list[Any] = [self._engine, self._vars]
        for uid in unit.nodes:
            node = plan.nodes[uid]
            parts.append(
                [node.checksum, None if node.relation is None else node.relation.relation_name]
            )
            for alias, src_id in sorted(node.inputs.items()):
                source = plan.sources.get(src_id)
                if source is None:
                    continue  # a model: covered by the parents below
                version = self._source(source)
                if version is None:
                    return None, f"source '{source.name}' reports no data version"
                parts.append(
                    [alias, canonical_json(source.model_dump(mode="json")).decode(), version]
                )
        for parent in sorted(unit.parents):
            if parent in self._deferred:
                return None, f"parent '{parent}' is deferred"
            stamp = self.stored(parent)
            if stamp is None:
                return None, f"parent '{parent}' has no fingerprint"
            pnode = plan.nodes[plan.units[parent].nodes[-1]]
            version = (
                None if pnode.relation is None else data_version(self._catalog, pnode.relation)
            )
            parts.append([parent, stamp.fingerprint, version])
        return hashlib.sha256(canonical_json(parts)).hexdigest(), None
