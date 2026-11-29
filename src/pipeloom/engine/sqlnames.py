"""Table names in Spark SQL: find them at compile time, rewrite them at run time (ADR-0069).

`ctx.spark.sql` queries declare inputs by the tables they name. The compiler finds the names
with `table_names` and the Spark handle replaces them with physical names with `rewrite`, so
both see the same names. sqlglot is imported lazily: the core keeps it optional.

sqlglot only finds the table references and their positions. `rewrite` splices the physical names
into the original text, so everything else stays byte for byte: layout, comments, hints, time
travel, samples, pivots, options and `${var}` substitutions.

A name is a table reference in a query, as written, parts joined with dots. A reference to a CTE
in scope, a table-valued function, a subquery alias, a name inside an optimizer hint and a
`{name}` DataFrame format field are not names. A statement that is not a query (SET, CACHE, DDL,
DML) has no names and is never changed.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

DIALECT = "spark"
_FIELD = re.compile(r"(?<!\$)\{([A-Za-z_]\w*)\}")


class SqlNamesError(Exception):
    """sqlglot cannot parse the query (PLK607 at compile time)."""


def _parse(query: str) -> tuple[Any, set[str]]:
    """The query's one statement when it is a query, else None; and the format fields. A field
    `{name}` is parsed as the identifier `_name_`, of the same length, so positions hold."""
    from sqlglot import exp, parse
    from sqlglot.errors import SqlglotError

    fields: set[str] = set()

    def hide(m: re.Match[str]) -> str:
        fields.add(f"_{m.group(1)}_")
        return f"_{m.group(1)}_"

    text = _FIELD.sub(hide, query)
    try:
        statements = [s for s in parse(text, read=DIALECT) if s is not None]
    except SqlglotError as exc:
        raise SqlNamesError(str(exc).splitlines()[0]) from exc
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        return None, fields
    return statements[0], fields


def _tables(tree: Any, fields: set[str]) -> list[Any]:
    """Table references that are names: not a CTE in scope, not a function, not a field, not
    inside an optimizer hint."""
    from sqlglot import exp

    out: list[Any] = []
    for table in tree.find_all(exp.Table):
        if not isinstance(table.this, exp.Identifier) or table.name in fields:
            continue
        if table.find_ancestor(exp.Hint) is not None:
            continue
        if not table.db and _cte_in_scope(table):
            continue
        out.append(table)
    return out


def _cte_in_scope(table: Any) -> bool:
    """A one-part name that a WITH clause of an enclosing query defines before the point of use:
    inside CTE i only CTEs 0..i-1 of that WITH are in scope, so `with orders as (select * from
    orders)` reads the table `orders`; in the query body every CTE is."""
    from sqlglot import exp

    name = table.name.lower()
    child: Any = table
    node: Any = table.parent
    while node is not None:
        args = node.args if isinstance(node, exp.Query) else {}
        with_ = args.get("with_") or args.get("with")
        if isinstance(with_, exp.With):
            ctes = list(with_.expressions)
            inside = next((i for i, c in enumerate(ctes) if child is c), None)
            if child is with_:
                inside = next((i for i, c in enumerate(ctes) if _contains(c, table)), len(ctes))
            visible = ctes if inside is None else ctes[:inside]
            if any(c.alias.lower() == name for c in visible):
                return True
        child, node = node, node.parent
    return False


def _contains(node: Any, target: Any) -> bool:
    return any(n is target for n in node.walk())


def _dotted(table: Any) -> str:
    return ".".join(p for p in (table.catalog, table.db, table.name) if p)


def table_names(query: str) -> list[str]:
    """The table names of `query`, in order, each once. Raises ImportError without sqlglot and
    SqlNamesError when sqlglot cannot parse it."""
    tree, fields = _parse(query)
    if tree is None:
        return []
    return list(dict.fromkeys(_dotted(t) for t in _tables(tree, fields)))


def _span(table: Any) -> tuple[int, int]:
    """Start and end (exclusive) of the written name: its catalog, schema and table parts."""
    parts = [p for p in (table.args.get("catalog"), table.args.get("db"), table.this) if p]
    starts = [p.meta["start"] for p in parts if "start" in p.meta]
    ends = [p.meta["end"] for p in parts if "end" in p.meta]
    if not starts or not ends:
        raise SqlNamesError(f"no position for table '{_dotted(table)}'")
    return min(starts), max(ends) + 1


def _clause_end(table: Any, text: str, name_end: int) -> int:
    """Where an alias goes after the name: past a temporal clause (VERSION or TIMESTAMP AS OF)
    and a TABLESAMPLE, which Spark places before the alias."""
    from sqlglot import TokenType
    from sqlglot.dialects.dialect import Dialect

    last = -1
    for key in ("version", "sample"):
        clause = table.args.get(key)
        if clause is not None:
            last = max([last, *(n.meta["end"] for n in clause.walk() if "end" in n.meta)])
    if last < 0:
        return name_end
    end, depth = name_end, 0
    for token in Dialect.get_or_raise(DIALECT).tokenize(text):
        if token.start < name_end:
            continue
        if token.start > last and depth == 0:
            break
        if token.token_type == TokenType.L_PAREN:
            depth += 1
        elif token.token_type == TokenType.R_PAREN:
            depth -= 1
        end = token.end + 1
    return end


def rewrite(query: str, physical: Callable[[str], str | None]) -> str:
    """`query` with each table name that `physical` maps replaced by its physical name, for
    example ``delta.`/w/orders```. Only the name is replaced; a reference without an alias gets
    `AS <written name>` so qualified column references still resolve. Everything else is kept
    byte for byte, and a query with nothing to replace comes back unchanged."""
    tree, fields = _parse(query)
    if tree is None:
        return query
    edits: list[tuple[int, int, str]] = []
    for table in _tables(tree, fields):
        target = physical(_dotted(table))
        if target is None:
            continue
        start, end = _span(table)
        edits.append((start, end, target))
        if table.args.get("alias") is None:
            at = _clause_end(table, query, end)
            edits.append((at, at, f" AS {query[table.this.meta['start'] : end]}"))
    out = query
    for start, end, text in sorted(edits, key=lambda e: (e[0], e[1]), reverse=True):
        out = out[:start] + text + out[end:]
    return out
