"""The `models:` tree, properties files, source groups and setting origins."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pytest

from pipeloom.api import Project, ProjectOptions
from pipeloom.config.resolve import ResolvedProject, resolve_project
from pipeloom.diagnostics import Report
from pipeloom.validate.references import check_references

Factory = Callable[[Mapping[str, Any]], Path]
BASE = "config_version: 1\nname: shop\ntargets:\n  dev:\n    engine: {kind: memory}\n"

# Highest precedence first: (name, origin layer, file that sets it).
LAYERS = [
    ("decorator", "decorator", "models/a/b/m.py"),
    ("properties", "properties", "models/a/props.yml"),
    ("folder_b", "folder", "pipeloom.yml"),
    ("folder_a", "folder", "pipeloom.yml"),
    ("root", "project", "pipeloom.yml"),
]
TREE = {"folder_b", "folder_a", "root"}


def py(*names: str, decorator: str = "@model") -> str:
    """A module of decorated models without inputs, all with the same decorator."""
    defs = "".join(f"\n\n{decorator}\ndef {n}():\n    return None\n" for n in names)
    return "from pipeloom import model, source\n" + defs


def _settings(layer: str, indent: int, on: set[str]) -> str:
    if layer not in on:
        return ""
    pad, plus = " " * indent, "+" if layer in TREE else ""
    return (
        f"{pad}{plus}write: {{options: {{winner: {layer}, {layer}: 1}}}}\n"
        f"{pad}{plus}partition_by: [{layer}]\n"
        f"{pad}{plus}tags: [{layer}]\n"
    )


def layered_files(on: set[str]) -> dict[str, str]:
    tree = _settings("root", 2, on) + "  a:\n" + _settings("folder_a", 4, on)
    tree += ("    b:\n" + _settings("folder_b", 6, on)) if "folder_b" in on else "    b: {}\n"
    decorator = (
        "@model(\n"
        '    write={"options": {"winner": "decorator", "decorator": 1}},\n'
        '    partition_by=["decorator"],\n'
        '    tags=["decorator"],\n'
        ")"
        if "decorator" in on
        else "@model"
    )
    return {
        "pipeloom.yml": BASE + "models:\n" + tree,
        "models/a/props.yml": "models:\n  - name: m\n    config:\n"
        + (_settings("properties", 6, on) or "      retries: 0\n"),
        "models/a/b/m.py": py("m", decorator=decorator),
    }


def resolve(factory: Factory, files: Mapping[str, str], **kw: Any) -> ResolvedProject:
    root = factory(files)
    outcome = Project(ProjectOptions(project_dir=root, env={}, **kw)).resolve()
    assert outcome.value is not None, outcome.diagnostics
    return outcome.value.project


def line_of(files: Mapping[str, str], file: str, *needles: str) -> int:
    lines = enumerate(files[file].splitlines(), 1)
    return next(i for i, ln in lines if all(n in ln for n in needles))


@pytest.mark.parametrize("top", range(len(LAYERS)), ids=[n for n, _, _ in LAYERS])
def test_each_layer_wins_over_the_ones_below(project_factory: Factory, top: int) -> None:
    on = {name for name, _, _ in LAYERS[top:]}
    files = layered_files(on)
    p = resolve(project_factory, files)
    m = p.models["model.shop.m"]
    winner, layer, file = LAYERS[top]
    below = [name for name, _, _ in reversed(LAYERS[top:])]
    assert m.config.write.options == {"winner": winner, **dict.fromkeys(below, 1)}  # deep merge
    assert m.config.partition_by == [winner]  # lists replace
    assert m.config.tags == below  # ordered union, lowest layer first
    origin = m.origins["partition_by"]
    assert (origin.layer, origin.location.file) == (layer, file)
    assert origin.location.line == line_of(files, file, "partition_by", winner)
    assert p.locate_model(m, "partition_by") == origin.location


def test_explicit_null_in_the_tree_removes_a_lower_setting(project_factory: Factory) -> None:
    files = {
        "pipeloom.yml": BASE + "models:\n  +timeout: 60\n  +retries: 2\n  a:\n    +timeout: null\n",
        "models/a/m.py": py("m"),
        "models/n.py": py("n"),
    }
    p = resolve(project_factory, files)
    m, n = p.models["model.shop.m"], p.models["model.shop.n"]
    assert (m.config.timeout, m.config.retries) == (None, 2)
    assert (n.config.timeout, n.config.retries) == (60, 2)
    assert m.origins["timeout"].layer == "folder"
    assert n.origins["timeout"].layer == "project"
    assert m.origins["retries"].location.json_pointer == "/models/+retries"


def test_nearer_folders_win_and_stop_where_the_tree_ends(project_factory: Factory) -> None:
    files = {
        "pipeloom.yml": BASE
        + "models:\n  +retries: 3\n  a:\n    +retries: 4\n    +timeout: 6\n    b:\n"
        + "      +timeout: 8\n",
        "models/a/b/m.py": py("m"),
        "models/a/c/k.py": py("k"),
        "models/n.py": py("n"),
    }
    p = resolve(project_factory, files)
    m, k, n = (p.models[f"model.shop.{x}"] for x in "mkn")
    assert (m.config.retries, m.origins["retries"].layer) == (4, "folder")
    assert (m.config.timeout, m.origins["timeout"].location.json_pointer) == (
        8,
        "/models/a/b/+timeout",
    )
    assert (k.config.timeout, k.config.retries) == (6, 4)  # no `c` entry: `a` applies
    assert (n.config.retries, n.origins["retries"].layer) == (3, "project")


def test_a_folder_key_beats_the_root_tree_key(project_factory: Factory) -> None:
    files = {
        "pipeloom.yml": BASE
        + "models:\n  +materialized: table\n  staging:\n    +materialized: view\n",
        "models/staging/s.py": py("s"),
        "models/m.py": py("m"),
    }
    p = resolve(project_factory, files)
    assert p.models["model.shop.s"].config.materialized == "view"
    assert p.models["model.shop.m"].config.materialized == "table"


def test_properties_description_and_columns(project_factory: Factory) -> None:
    files = {
        "pipeloom.yml": BASE,
        "models/m.py": py("m")
        + py(
            "n",
            decorator='@model(description="own", columns=[{"name": "id", "dtype": "int64"}])',
        ).split("\n", 1)[1],
        "models/_properties.yml": (
            "models:\n"
            "  - name: m\n    description: From properties.\n"
            "    columns:\n      - name: id\n        dtype: int32\n"
            "  - name: n\n    description: loses\n"
            "    columns:\n      - name: other\n        dtype: string\n"
        ),
    }
    p = resolve(project_factory, files)
    m, n = p.models["model.shop.m"], p.models["model.shop.n"]
    assert m.config.description == "From properties."
    assert "description" not in m.config.model_dump()  # out of checksums and the manifest
    assert [(c.name, c.dtype) for c in m.entry.columns or ()] == [("id", "int32")]
    assert m.origins["columns"].layer == "properties"
    assert m.origins["columns"].location.file == "models/_properties.yml"
    assert "columns" not in m.own_fields
    assert n.config.description == "own"  # the decorator wins
    assert [c.name for c in n.entry.columns or ()] == ["id"]  # its columns replace whole
    assert n.origins["columns"].layer == "decorator"


def test_properties_data_tests_and_unit_tests(project_factory: Factory) -> None:
    """ADR-0045: properties data_tests apply unless the model sets its own (list replace);
    unit_tests are read from properties and keep their properties location."""
    files = {
        "pipeloom.yml": BASE,
        "models/m.yml": (
            "models:\n  - name: m\n    sql: select 1 as id\n"
            "  - name: n\n    sql: select 1 as id\n"
            "    data_tests:\n      - name: own\n        check:\n          not_null: [id]\n"
        ),
        "models/_properties.yml": (
            "models:\n"
            "  - name: m\n"
            "    data_tests:\n      - name: t\n        check:\n          unique: [id]\n"
            "    unit_tests:\n      - name: u\n        expect:\n          rows:\n"
            "            - id: 1\n"
            "  - name: n\n"
            "    data_tests:\n      - name: loses\n        check:\n          unique: [id]\n"
        ),
    }
    p = resolve(project_factory, files)
    m, n = p.models["model.shop.m"], p.models["model.shop.n"]
    assert [t.name for t in m.entry.data_tests or ()] == ["t"]
    assert m.origins["data_tests"].layer == "properties"
    loc = p.locate_data_test(m, 0)
    assert (loc.file, loc.json_pointer) == ("models/_properties.yml", "/models/0/data_tests/0")
    assert [t.name for t in n.entry.data_tests or ()] == ["own"]
    assert n.origins["data_tests"].layer == "decorator"
    assert p.locate_data_test(n, 0).file == n.site.file
    (case,) = p.unit_tests
    assert (case.model, case.name, case.file, case.pointer) == (
        "m",
        "u",
        "models/_properties.yml",
        "/models/0/unit_tests/0",
    )


def test_decorator_data_tests_win_over_properties(project_factory: Factory) -> None:
    """ADR-0050: the decorator's data_tests replace the properties list and are located on
    the decorator; a model without its own keeps the properties list and location."""
    files = {
        "pipeloom.yml": BASE + "python_paths: [models]\n",
        "models/py_models.py": (
            "from pipeloom import DataTest, model\n"
            "\n"
            "\n"
            "@model(\n"
            '    data_tests=[DataTest(name="own", check={"not_null": ["id"]})],\n'
            ")\n"
            "def m():\n"
            '    return [{"id": 1}]\n'
            "\n"
            "\n"
            "@model\n"
            "def n():\n"
            '    return [{"id": 1}]\n'
        ),
        "models/_properties.yml": (
            "models:\n"
            "  - name: m\n"
            "    data_tests:\n      - name: loses\n        check:\n          unique: [id]\n"
            "    unit_tests:\n      - name: u\n        expect:\n          rows:\n"
            "            - id: 1\n"
            "  - name: n\n"
            "    data_tests:\n      - name: t\n        check:\n          unique: [id]\n"
        ),
    }
    p = resolve(project_factory, files)
    m, n = p.models["model.shop.m"], p.models["model.shop.n"]
    assert [t.name for t in m.entry.data_tests or ()] == ["own"]
    origin = m.origins["data_tests"]
    assert origin.layer == "decorator"
    assert (origin.location.file, origin.location.line) == ("models/py_models.py", 5)
    loc = p.locate_data_test(m, 0, "/check")
    assert (loc.file, loc.line, loc.json_pointer) == (
        "models/py_models.py",
        5,
        "/@model/data_tests/0/check",
    )
    assert [t.name for t in n.entry.data_tests or ()] == ["t"]
    assert n.origins["data_tests"].layer == "properties"
    loc = p.locate_data_test(n, 0)
    assert (loc.file, loc.json_pointer) == ("models/_properties.yml", "/models/1/data_tests/0")
    assert [(c.model, c.name, c.file) for c in p.unit_tests] == [
        ("m", "u", "models/_properties.yml")
    ]


def _rel_models(to: str, style: str) -> str:
    """A model `c` whose relationships test points `to`, in a static, dynamic or mapping file."""
    test = f'DataTest(name="t", check={{"relationships": {{"column": "id", "to": {to}, "field": "id"}}}})'
    if style == "dynamic":  # a module-level name is not a literal: the file must be imported
        head, arg = f"TESTS = [{test}]\n\n\n", "TESTS"
    else:
        head, arg = "", f"[{test}]"
    return (
        "from pipeloom import DataTest, model, ref, source\n\n\n"
        f"{head}@model(data_tests={arg})\ndef c():\n    return [{{'id': 1}}]\n"
    )


@pytest.mark.parametrize(
    "typed, mapping",
    [('ref("p")', '{"ref": "p"}'), ('source("g", "t")', '{"source": "g.t"}')],
)
def test_relationships_to_takes_ref_and_source(
    project_factory: Factory, typed: str, mapping: str
) -> None:
    """ref() and source() in `to` resolve, statically and by import, like the mapping form."""
    dumps = []
    for style, to in (("static", typed), ("dynamic", typed), ("mapping", mapping)):
        files = {
            "pipeloom.yml": BASE
            + "python_paths: [models]\n"
            + "sources:\n  g:\n    format: parquet\n    location: data/\n    tables:\n      t: {}\n",
            "models/m.py": _rel_models(to, style)
            + "\n\n@model\ndef p():\n    return [{'id': 1}]\n",
        }
        p = resolve(project_factory, files)
        tests = p.models["model.shop.c"].entry.data_tests or []
        dumps.append([t.model_dump(mode="json") for t in tests])
    assert dumps[0] == dumps[1] == dumps[2]
    assert dumps[0][0]["check"]["relationships"]["to"] in (
        {"ref": "p", "source": None},
        {"ref": None, "source": "g.t"},
    )


def test_relationships_to_with_a_wrong_type_is_a_located_error(project_factory: Factory) -> None:
    files = {
        "pipeloom.yml": BASE + "python_paths: [models]\n",
        "models/m.py": _rel_models("5", "static"),
    }
    outcome = Project(ProjectOptions(project_dir=project_factory(files), env={})).resolve()
    assert outcome.diagnostics and all(d.code.startswith("PLS") for d in outcome.diagnostics)
    assert "to" in outcome.diagnostics[0].message


def test_properties_cannot_set_inputs(project_factory: Factory) -> None:
    root = project_factory(
        {
            "pipeloom.yml": BASE,
            "models/p.yml": "models:\n  - name: m\n    inputs:\n      a:\n        ref: x\n",
        }
    )
    outcome = Project(ProjectOptions(project_dir=root, env={})).load()
    assert [d.code for d in outcome.diagnostics] == ["PLS101"]


def test_unknown_tree_key_is_pls101_with_a_hint(project_factory: Factory) -> None:
    root = project_factory({"pipeloom.yml": BASE + "models:\n  +materalized: view\n"})
    outcome = Project(ProjectOptions(project_dir=root, env={})).load()
    (d,) = outcome.diagnostics
    assert (d.code, d.hint) == ("PLS101", "did you mean '+materialized'?")
    assert d.location is not None and d.location.line == 7


PLR209_FILES = {
    "pipeloom.yml": BASE,
    "models/m.py": py("m"),
    "models/a.yml": "models:\n  - name: m\n  - name: x\n",
    "models/b.yml": "models:\n  - name: m\n",
}


def test_plr209_and_its_suppression(project_factory: Factory) -> None:
    root = project_factory(PLR209_FILES)
    outcome = Project(ProjectOptions(project_dir=root, env={})).resolve()
    found = [(d.code, d.location.file if d.location else None) for d in outcome.diagnostics]
    assert found == [("PLR209", "models/a.yml"), ("PLR209", "models/b.yml")]
    bound = Project(ProjectOptions(project_dir=root, env={})).bind().value
    assert bound is not None
    report = Report()
    check_references(resolve_project(bound), report, models_incomplete=True)
    assert report.sorted() == ()


SOURCES = (
    BASE.replace("targets:\n  dev:", "default_target: dev\ntargets:\n  dev:")
    + "  prod:\n    engine: {kind: memory}\n"
    "    sources:\n      tpch:\n        format: table\n        location: null\n"
    "        schema: samples.tpch\n        tables:\n"
    "          customer:\n            location: null\n          orders:\n            location: null\n"
    "sources:\n  tpch:\n    format: parquet\n    location: data/tpch/\n    options: {a: 1}\n"
    "    tags: [raw]\n    tables:\n      customer:\n        location: customer.parquet\n"
    "        options: {b: 2}\n      orders:\n        location: orders.parquet\n"
    "      nation:\n        tags: [small]\n"
)
SOURCE_MODEL = (
    'from pipeloom import model, source\n\n\n@model(inputs={"o": source("tpch", "orders")})\n'
    "def m(o):\n    return o\n"
)


@pytest.mark.parametrize("target", ["dev", "prod"])
def test_source_groups_and_target_overrides(project_factory: Factory, target: str) -> None:
    p = resolve(
        project_factory,
        {"pipeloom.yml": SOURCES, "models/m.py": SOURCE_MODEL},
        target=target,
    )
    assert list(p.sources) == [
        "source.shop.tpch.customer",
        "source.shop.tpch.orders",
        "source.shop.tpch.nation",
    ]
    customer = p.sources["source.shop.tpch.customer"].config
    nation = p.sources["source.shop.tpch.nation"].config
    assert p.models["model.shop.m"].inputs["o"].unique_id == "source.shop.tpch.orders"
    assert p.models["model.shop.m"].inputs["o"].name == "tpch.orders"
    assert nation.tags == ["raw", "small"]
    assert customer.options == {"a": 1, "b": 2}
    if target == "dev":
        assert (customer.format, customer.location) == ("parquet", "data/tpch/customer.parquet")
        assert customer.table is None
        assert (nation.location, nation.table) == (None, "nation")  # the key, no schema
    else:
        assert (customer.format, customer.location) == ("table", None)
        assert customer.table == "samples.tpch.customer"
        assert (nation.location, nation.table) == (None, "samples.tpch.nation")
    loc = p.locate("pipeloom.yml", p.sources["source.shop.tpch.nation"].pointer)
    assert loc.line == line_of({"p": SOURCES}, "p", "tags: [small]")


@pytest.mark.parametrize(
    "location",
    [
        "D:/data/orders.parquet",
        "C:\\\\data\\\\x.parquet",
        "/Volumes/main/ops/orders.parquet",
        "dbfs:/Volumes/main/ops/orders.parquet",
        "file:/x/orders.parquet",
        "s3://bucket/orders.parquet",
    ],
)
def test_absolute_table_location_ignores_the_group_location(
    project_factory: Factory, location: str
) -> None:
    text = SOURCES.replace("location: orders.parquet", f'location: "{location}"')
    p = resolve(project_factory, {"pipeloom.yml": text, "models/m.py": SOURCE_MODEL})
    assert p.sources["source.shop.tpch.orders"].config.location == location.replace("\\\\", "\\")


def test_source_table_with_both_location_and_table_is_pls108(project_factory: Factory) -> None:
    text = SOURCES.replace("tags: [small]", "location: n.parquet\n        table: nation")
    root = project_factory({"pipeloom.yml": text})
    outcome = Project(ProjectOptions(project_dir=root, env={})).load()
    (d,) = outcome.diagnostics
    assert d.code == "PLS108" and d.location is not None
    assert d.location.json_pointer == "/sources/tpch/tables/nation"


def test_target_override_leaving_both_is_pls108(project_factory: Factory) -> None:
    text = SOURCES.replace(
        "          orders:\n            location: null\n",
        "          orders:\n            table: o\n",
    )
    root = project_factory({"pipeloom.yml": text, "models/m.py": SOURCE_MODEL})
    outcome = Project(ProjectOptions(project_dir=root, env={}, target="prod")).bind()
    assert outcome.value is None
    found = [
        (d.code, d.location.json_pointer if d.location else None)
        for d in outcome.diagnostics
        if d.code != "PLV001"  # SOURCES keeps the deprecated mapping form on purpose
    ]
    assert found == [("PLS108", "/targets/prod/sources/tpch/tables/orders")]
