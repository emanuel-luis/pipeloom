"""Column lineage of a model's literal SQL (ADR-0060).

`analyse` reads one query with sqlglot and answers, per output column, which input columns feed it
directly, plus the input columns that shape which rows come out (filter, join, group, window: the
indirect pass). Anything it cannot resolve marks the column, and the query, incomplete: it never
raises for SQL it cannot read. `model_lineage` maps table names to the model's inputs.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from pipeloom.plan.manifest import canonical_json
from pipeloom.platform import write_atomic

CACHE_FILE = Path(".pipeloom", "cache", "lineage.json")
"""Per project, next to the discovery cache. Keyed by SQL, dialect and schema hash."""
_CACHE_VERSION = 1

Schema = Mapping[str, Sequence[str]]
"""Input alias to its column names, from the contract of an input model (else absent)."""


def _fail(reason: str) -> dict[str, Any]:
    return {
        "complete": False,
        "indirect_complete": True,
        "columns": {},
        "indirect": [],
        "reason": reason,
    }


def analyse(sql: str, dialect: str | None, schema: Schema) -> dict[str, Any]:
    """Lineage of one query by table name: `{complete, columns: {name: {complete, sources: [[table,
    column]], reason?}}, indirect: [[table, column, kind]], reason?}`. Needs sqlglot."""
    from sqlglot import exp, parse_one
    from sqlglot.errors import SqlglotError
    from sqlglot.optimizer.qualify import qualify
    from sqlglot.optimizer.scope import build_scope

    mapping: dict[str, object] = {
        t: {c: "unknown" for c in cols} for t, cols in schema.items() if cols
    }
    try:
        tree = qualify(
            parse_one(sql, read=dialect),
            schema=mapping or None,
            dialect=dialect,
            validate_qualify_columns=False,
        )
        root: Any = build_scope(tree)
    except (SqlglotError, ValueError, KeyError, RecursionError) as exc:
        return _fail(f"sqlglot cannot read the SQL: {type(exc).__name__}")
    if root is None:
        return _fail("the SQL is not a query")

    memo: dict[tuple[int, int], tuple[frozenset[tuple[str, str, str]], tuple[str, ...]]] = {}

    def table_name(t: exp.Table) -> str:
        return ".".join(p for p in (t.catalog, t.db, t.name) if p)

    def kind_of(node: Any, sel: Any) -> str | None:
        """How a node of the select shapes it: direct, filter, join, group, window or None."""
        prev, cur = node, node.parent
        while cur is not None and cur is not sel:
            if isinstance(cur, exp.Window) and prev is not cur.this:
                return "window"
            if isinstance(cur, exp.Where | exp.Having | exp.Qualify):
                return "filter"
            if isinstance(cur, exp.Join):
                return "join" if prev is cur.args.get("on") else None
            if isinstance(cur, exp.Group):
                return "group"
            prev, cur = cur, cur.parent
        return "direct" if prev.arg_key == "expressions" else None

    def resolve(scope: Any, col: exp.Column) -> tuple[set[tuple[str, str, str]], list[str]]:
        if col.is_star:
            t = col.table
            src = scope.sources.get(t) if t else None
            if isinstance(src, exp.Table):
                return {(table_name(src), "*", "IDENTITY")}, [
                    f"'{table_name(src)}.*' needs the input's columns"
                ]
            return set(), ["a star needs the input's columns"]
        name = col.table
        if not name and len(scope.sources) == 1:  # one source: the column can only be its own
            name = next(iter(scope.sources))
        if not name:
            return set(), [f"column '{col.name}' has no table; declare the input columns"]
        src = scope.sources.get(name)
        outer = scope.parent
        while src is None and outer is not None:  # a correlated subquery reads its outer query
            scope, src, outer = outer, outer.sources.get(name), outer.parent
        if isinstance(src, exp.Table):
            return {(table_name(src), col.name, "IDENTITY")}, []
        if isinstance(getattr(src, "expression", None), exp.Query):  # not UNNEST or a function
            names = src.expression.named_selects
            if col.name not in names:
                return set(), [f"column '{col.name}' is not in '{name}'"]
            return leaves(src, names.index(col.name))
        return set(), [f"'{name}' is an unsupported source (a table function or UNNEST)"]

    def own(scope: Any, node: Any) -> tuple[list[exp.Column], list[Any]]:
        """The columns and the subqueries of this scope inside `node`."""
        ids = {id(c) for c in scope.columns}
        cols = [c for c in node.find_all(exp.Column) if id(c) in ids]
        subs = [s for s in scope.subquery_scopes if _within(s.expression, node)]
        return cols, subs

    def _within(node: Any, outer: Any) -> bool:
        cur: Any | None = node
        while cur is not None:
            if cur is outer:
                return True
            cur = cur.parent
        return False

    def leaves(scope: Any, idx: int) -> tuple[set[tuple[str, str, str]], list[str]]:
        key = (id(scope), idx)
        if key in memo:
            got = memo[key]
            return set(got[0]), list(got[1])
        found: set[tuple[str, str, str]] = set()
        why: list[str] = []
        memo[key] = (frozenset(), ())  # a cycle cannot happen in SQL; the guard is cheap
        if branches := _branches(scope):
            for branch in branches:
                f, w = leaves(branch, idx)
                found |= f
                why += w
        else:
            sel = scope.expression
            exprs = sel.expressions if isinstance(sel, exp.Select) else []
            if idx >= len(exprs):
                why.append("the query has no such column")
            else:
                e = exprs[idx]
                sub = _subtype(e)
                cols, subs = own(scope, e)
                for c in cols:
                    if kind_of(c, sel) == "direct":
                        f, w = resolve(scope, c)
                        found |= {(t, k, _mx(x, sub)) for t, k, x in f}
                        why += w
                for s in subs:
                    if kind_of(s.expression, sel) == "direct":
                        for j in range(len(s.expression.named_selects)):
                            f, w = leaves(s, j)
                            found |= {(t, k, _mx(x, sub)) for t, k, x in f}
                            why += w
                if isinstance(e, exp.Star):
                    found |= {
                        (table_name(t), "*", "IDENTITY")
                        for t in scope.sources.values()
                        if isinstance(t, exp.Table)
                    }
                if e.is_star:
                    why.append("a star needs the input's columns")
        memo[key] = (frozenset(found), tuple(dict.fromkeys(why)))
        return found, list(dict.fromkeys(why))

    columns: dict[str, dict[str, Any]] = {}
    top = root.expression
    for i, name in enumerate(top.named_selects):
        found, why = leaves(root, i)
        entry: dict[str, Any] = {"complete": not why, "sources": sorted(map(list, found))}
        if why:
            entry["reason"] = why[0]
        columns.setdefault(name, entry)

    indirect: set[tuple[str, str, str]] = set()
    notes: list[str] = []
    for scope in root.traverse():
        sel = scope.expression
        if not isinstance(sel, exp.Select):
            continue
        for c in scope.columns:
            kind = kind_of(c, sel)
            if kind not in (None, "direct"):
                f, w = resolve(scope, c)
                indirect |= {(t, col, str(kind)) for t, col, _ in f}
                notes += w
        for s in scope.subquery_scopes:
            kind = kind_of(s.expression, sel)
            if kind not in (None, "direct"):
                for j in range(len(s.expression.named_selects)):
                    f, w = leaves(s, j)
                    indirect |= {(t, col, str(kind)) for t, col, _ in f}
                    notes += w
        for join in sel.args.get("joins") or []:  # USING (k) joins on k of both sides
            for ident in join.args.get("using") or []:
                for src in scope.sources.values():
                    if isinstance(src, exp.Table):
                        indirect.add((table_name(src), ident.name, "join"))
    out: dict[str, Any] = {
        "complete": all(c["complete"] for c in columns.values()) and not notes,
        "columns": columns,
        "indirect": sorted(map(list, indirect)),
        "indirect_complete": not notes,
    }
    first = next((c["reason"] for c in columns.values() if "reason" in c), None) or (
        notes[0] if notes else None
    )
    if first:
        out["reason"] = first
    return out


_RANK = {"IDENTITY": 0, "TRANSFORMATION": 1, "AGGREGATION": 2}
_INDIRECT = {"filter": "FILTER", "join": "JOIN", "group": "GROUP_BY", "window": "WINDOW"}


def _mx(a: str, b: str) -> str:
    return a if _RANK[a] >= _RANK[b] else b


def _subtype(e: Any) -> str:
    """OpenLineage direct subtype of a select expression: a bare column, an aggregate, or
    anything else."""
    from sqlglot import exp

    inner = e.this if isinstance(e, exp.Alias) else e
    if isinstance(inner, exp.Column):
        return "IDENTITY"
    if any(a.find_ancestor(exp.Window) is None for a in inner.find_all(exp.AggFunc)):
        return "AGGREGATION"
    return "TRANSFORMATION"


def _branches(scope: Any) -> list[Any]:
    return list(  # renamed between sqlglot 26 and 30
        getattr(scope, "set_operation_scopes", None) or getattr(scope, "union_scopes", None) or []
    )


def schema_hash(schema: Schema) -> str:
    return hashlib.sha256(canonical_json({k: list(v) for k, v in schema.items()})).hexdigest()


class LineageCache:
    """`analyse` results on disk, keyed by SQL, dialect and schema hash; dropped when sqlglot's
    version changes. `path=None` keeps it in memory. Any OS error or corrupt file is ignored."""

    def __init__(self, path: Path | None) -> None:
        self.path = path
        self._version = _sqlglot_version()
        self._entries: dict[str, Any] = {}
        self._used: set[str] = set()
        self._dirty = False
        if path is None:
            return
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if data.get("version") == _CACHE_VERSION and data.get("sqlglot") == self._version:
                self._entries = dict(data["entries"])
        except (OSError, ValueError, KeyError, AttributeError, TypeError):
            self._entries = {}

    def get(self, sql: str, dialect: str | None, schema: Schema) -> dict[str, Any]:
        key = hashlib.sha256(canonical_json([sql, dialect, schema_hash(schema)])).hexdigest()
        self._used.add(key)
        if key not in self._entries:
            self._entries[key] = analyse(sql, dialect, schema)
            self._dirty = True
        value: dict[str, Any] = self._entries[key]
        return value

    def save(self) -> None:
        """Keeps only the entries this compile used, so the file does not grow with every edit."""
        if self.path is None or not (self._dirty or len(self._entries) > len(self._used)):
            return
        self._entries = {k: v for k, v in self._entries.items() if k in self._used}
        doc = {"version": _CACHE_VERSION, "sqlglot": self._version, "entries": self._entries}
        try:
            write_atomic(self.path, json.dumps(doc, sort_keys=True).encode("utf-8"))
        except OSError:
            pass


def _sqlglot_version() -> str:
    try:
        import sqlglot

        return str(getattr(sqlglot, "__version__", ""))
    except ImportError:
        return ""


def _norm(name: str) -> str:
    return name.casefold()


def whole(reason: str) -> dict[str, Any]:
    """A query that gave no columns: one incomplete entry named `*` holds the reason."""
    return {"*": {"complete": False, "inputs": [], "reason": reason}}


def model_lineage(
    queries: Sequence[tuple[str, str | None]],
    returned: bool,
    inputs: Mapping[str, str],
    schema: Schema,
    default_dialect: str | None,
    cache: LineageCache,
) -> dict[str, Any] | None:
    """The `column_lineage` of a model node: output column to `{complete, inputs: [{input, node?,
    column, kind, subtype}]}` (`node` is the input's unique id; a table that is no input has none;
    DIRECT subtypes are IDENTITY, TRANSFORMATION, AGGREGATION and INDIRECT ones FILTER, JOIN,
    GROUP_BY, WINDOW, as in OpenLineage; indirect inputs are listed on every column). Only a function that returns its one literal query is
    analysed (`returned`); any other model with a literal query is marked incomplete. None when
    sqlglot is missing or the model has no literal query."""
    if _sqlglot_version() == "" or not queries:
        return None
    dialect = queries[0][1] or default_dialect
    if not returned:
        return whole("the model does not return a single literal ctx.sql query")
    raw = cache.get(queries[0][0], dialect, schema)
    by_alias = {_norm(a): uid for a, uid in inputs.items()}

    def src(table: str, column: str, kind: str, subtype: str) -> dict[str, str]:
        node = by_alias.get(_norm(table))
        base = {"input": table, "column": column, "kind": kind, "subtype": subtype}
        return base if node is None else {**base, "node": node}

    indirect = [src(t, c, "INDIRECT", _INDIRECT[k]) for t, c, k in raw["indirect"]]
    if not raw["columns"]:
        return whole(raw.get("reason") or "no output column found")
    columns = raw["columns"]
    return {
        name: {
            "complete": c["complete"] and raw["indirect_complete"],
            "inputs": [src(t, col, "DIRECT", sub) for t, col, sub in c["sources"]] + indirect,
            **({"reason": c["reason"]} if c.get("reason") else {}),
        }
        for name, c in columns.items()
    }
