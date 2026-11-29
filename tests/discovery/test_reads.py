"""Static discovery of reads in a model's body (ADR-0069 point 2)."""

from __future__ import annotations

from pathlib import Path

from pipeloom.discovery import discover
from pipeloom.discovery.ast_resolver import parse_file

STATIC = b"""
from pipeloom import model, source


@model
def m(ctx, a):
    sp = ctx.spark
    x = ctx.read("orders")
    y = ctx.read(source("tpch", "nation"))
    f = lambda: ctx.read("customer")
    sp.table("lineitem")
    ctx.spark.sql("select * from region", args={"k": 1})
    name = "z"
    ctx.read(name)
    ctx.read(f"{name}")
    return x


@model
def no_ctx(a):
    return a.read("ignored")
"""


def test_static_model_records_reads_in_source_order() -> None:
    parsed = parse_file(STATIC, "models/m.py")
    assert parsed.kind == "static"
    m, no_ctx = parsed.models
    found = [(r.kind, r.args, r.line) for r in m.reads]
    assert found == [
        ("spark", (), 7),
        ("read", ("orders",), 8),
        ("source", ("tpch", "nation"), 9),
        ("read", ("customer",), 10),
        ("table", ("lineitem",), 11),
        ("sql", ("select * from region",), 12),
        ("invalid", ("ctx.read needs a string literal, or source() with string literals",), 14),
        ("invalid", ("ctx.read needs a string literal, or source() with string literals",), 15),
    ]
    assert no_ctx.reads == ()


def test_factory_models_find_their_def_after_import(tmp_path: Path) -> None:
    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "f.py").write_text(
        "from pipeloom import model, ref\n\n\n"
        "def make(name, upstream):\n"
        "    @model(name=name, inputs={'src': ref(upstream)})\n"
        "    def body(ctx):\n"
        "        return ctx.read('src')\n\n"
        "    return body\n\n\n"
        "a = make('a', 'b')\n",
        encoding="utf-8",
    )
    for _ in range(2):  # cold, then from the cache (schema 2)
        result = discover(tmp_path, ["models"], use_cache=True)
        (model,) = result.models
        assert model.dynamic and [(r.kind, r.args) for r in model.reads] == [("read", ("src",))]
