"""Table names in Spark SQL: find them at compile time, rewrite them at run time (ADR-0069).

`ctx.spark.sql` queries declare inputs by the tables they name. The compiler finds the names
with `table_names` and the Spark handle replaces them with physical names with `rewrite`, so
both see the same names. sqlglot is imported lazily: the core keeps it optional.

A name is a table reference in a query, as written, parts joined with dots. A reference to a CTE
in scope, a table-valued function, a subquery alias and a `{name}` DataFrame format field are not
names. A statement that is not a query (SET, CACHE, DDL, DML) has no names and is never changed.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from sqlglot import exp

DIALECT = "spark"
_FIELD = re.compile(r"\{([A-Za-z_]\w*)\}")
_SENTINEL = "__pipeloom_field_{}__"


class SqlNamesError(Exception):
    """sqlglot cannot parse the query (PLK607 at compile time)."""


def _parse(query: str) -> tuple[Any, dict[str, str]]:
    """The query's one statement when it is a query, else None; and the format fields, which
    stand in the text as sentinel identifiers."""
    from sqlglot import exp, parse
    from sqlglot.errors import SqlglotError

    fields: dict[str, str] = {}

    def hide(m: re.Match[str]) -> str:
        key = _SENTINEL.format(len(fields))
        fields[key] = m.group(0)
        return key

    text = _FIELD.sub(hide, query)
    try:
        statements = [s for s in parse(text, read=DIALECT) if s is not None]
    except SqlglotError as exc:
        raise SqlNamesError(str(exc).splitlines()[0]) from exc
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        return None, fields
    return statements[0], fields


def _tables(tree: Any, fields: dict[str, str]) -> list[exp.Table]:
    """Table references that are names: not a CTE in scope, not a function, not a field."""
    from sqlglot import exp

    out: list[exp.Table] = []
    for table in tree.find_all(exp.Table):
        if not isinstance(table.this, exp.Identifier) or table.name in fields:
            continue
        if not table.db and _cte_in_scope(table):
            continue
        out.append(table)
    return out


def _cte_in_scope(table: exp.Table) -> bool:
    """A one-part name that a WITH clause of an enclosing query defines."""
    from sqlglot import exp

    name = table.name.lower()
    node: Any = table
    while node is not None:
        args = node.args if isinstance(node, exp.Query) else {}
        with_ = args.get("with_") or args.get("with")
        if isinstance(with_, exp.With) and any(c.alias.lower() == name for c in with_.expressions):
            return True
        node = node.parent
    return False


def _dotted(table: exp.Table) -> str:
    return ".".join(p for p in (table.catalog, table.db, table.name) if p)


def table_names(query: str) -> list[str]:
    """The table names of `query`, in order, each once. Raises ImportError without sqlglot and
    SqlNamesError when sqlglot cannot parse it."""
    tree, fields = _parse(query)
    if tree is None:
        return []
    return list(dict.fromkeys(_dotted(t) for t in _tables(tree, fields)))


def rewrite(query: str, physical: Callable[[str], str | None]) -> str:
    """`query` with each table name that `physical` maps replaced by its physical name, for
    example ``delta.`/w/orders``` or ```main`.`s`.`orders```. A replaced table without an
    alias keeps its written name as alias. A query with nothing to replace comes back byte for
    byte; parameter markers and format fields are kept."""
    from sqlglot import exp, parse_one

    tree, fields = _parse(query)
    if tree is None:
        return query
    replaced = False
    for table in _tables(tree, fields):
        target = physical(_dotted(table))
        if target is None:
            continue
        new = parse_one(f"SELECT * FROM {target}", read=DIALECT).find(exp.Table)
        assert new is not None
        alias: Any = table.args.get("alias") or exp.TableAlias(this=exp.to_identifier(table.name))
        new.set("alias", alias)
        table.replace(new)
        replaced = True
    if not replaced:
        return query
    text: str = tree.sql(dialect=DIALECT)
    for key, original in fields.items():
        text = text.replace(key, original)
    return text
