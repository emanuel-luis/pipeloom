"""Both forms of `sources` compile to the same plan (ADR-0070 point 5).

Every example project, every fixture project and the PLV001 case project is compiled as written
and again with each `sources` block rewritten in the other form. The stable manifests must have
identical bytes, so source ids, plan hashes, 1.0 checksums and split checksums all match.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pytest
import yaml

from pipeloom.api import Project, ProjectOptions
from pipeloom.plan.manifest import manifest_bytes
from tests.conftest import make_project

ROOT = Path(__file__).resolve().parents[2]
PROJECTS = sorted(
    p.parent
    for base in (ROOT / "examples", ROOT / "tests" / "fixtures")
    if base.is_dir()
    for p in base.glob("*/pipeloom.yml")
)
CASE = ROOT / "tests" / "cases" / "PLV001.yml"


def _to_mapping(block: list[dict[str, Any]], target: bool) -> dict[str, Any]:
    """In a target block an empty entry is `{}` (merge nothing): a null there removes the table."""
    out: dict[str, Any] = {}
    for group in block:
        g = {k: v for k, v in group.items() if k != "name"}
        if "tables" in g:
            g["tables"] = {
                t["name"]: ({k: v for k, v in t.items() if k != "name"} or ({} if target else None))
                for t in g["tables"]
            }
        out[group["name"]] = g
    return out


def _to_list(block: dict[str, Any], target: bool) -> list[dict[str, Any]]:
    """A null table in a target block removes the table: `enabled: false` in the list form."""
    out: list[dict[str, Any]] = []
    for name, group in block.items():
        g: dict[str, Any] = {"name": name, **(group or {})}
        if isinstance(g.get("tables"), dict):
            g["tables"] = [
                {"name": t, **(v if v is not None else ({"enabled": False} if target else {}))}
                for t, v in g["tables"].items()
            ]
        out.append(g)
    return out


def _flip(block: Any, target: bool = False) -> Any:
    return _to_mapping(block, target) if isinstance(block, list) else _to_list(block, target)


def other_form(text: str) -> str:
    """pipeloom.yml with every `sources` block in the other form."""
    data = yaml.safe_load(text)
    if "sources" in data:
        data["sources"] = _flip(data["sources"])
    for target in (data.get("targets") or {}).values():
        if isinstance(target, dict) and target.get("sources") is not None:
            target["sources"] = _flip(target["sources"], target=True)
    return yaml.safe_dump(data, sort_keys=False)


def manifests(root: Path) -> dict[str, bytes]:
    """The stable manifest of every target that compiles; a target that cannot (a plugin or a
    secret this machine lacks) gives its error codes instead, which must match too."""
    targets = yaml.safe_load((root / "pipeloom.yml").read_text(encoding="utf-8"))["targets"]
    out: dict[str, bytes] = {}
    for target in targets:
        outcome = Project(ProjectOptions(project_dir=root, target=target, env={})).compile()
        if outcome.value is None:
            codes = sorted(d.code for d in outcome.diagnostics if d.code != "PLV001")
            out[target] = ("errors " + " ".join(codes)).encode()
        else:
            out[target] = manifest_bytes(outcome.value, stable=True)
    return out


def _compare(written: Path, tmp_path: Path) -> None:
    flipped = tmp_path / "flipped"
    shutil.copytree(written, flipped, ignore=shutil.ignore_patterns("target", ".pipeloom"))
    project_file = flipped / "pipeloom.yml"
    project_file.write_text(
        other_form(project_file.read_text(encoding="utf-8")), encoding="utf-8", newline="\n"
    )
    first, second = manifests(written), manifests(flipped)
    assert any(not m.startswith(b"errors") for m in first.values()), first
    assert first == second


@pytest.mark.parametrize("project", PROJECTS, ids=lambda p: f"{p.parent.name}/{p.name}")
def test_project_compiles_the_same_in_both_forms(project: Path, tmp_path: Path) -> None:
    written = tmp_path / "written"
    shutil.copytree(project, written, ignore=shutil.ignore_patterns("target", ".pipeloom"))
    _compare(written, tmp_path)


def test_mapping_case_compiles_the_same_as_a_list(tmp_path: Path) -> None:
    files = yaml.safe_load(CASE.read_text(encoding="utf-8"))["files"]
    written = make_project(tmp_path / "written", files, convert=False)
    assert isinstance(yaml.safe_load(files["pipeloom.yml"])["sources"], dict)
    _compare(written, tmp_path)


def test_enabled_drops_sources_per_target(tmp_path: Path) -> None:
    root = ROOT / "tests" / "fixtures" / "sources_enabled"
    found = {}
    for target in ("dev", "prod"):
        outcome = Project(ProjectOptions(project_dir=root, target=target, env={})).compile()
        assert outcome.value is not None, outcome.diagnostics
        found[target] = sorted(s.name for s in outcome.value.sources.values())
    assert found == {
        "dev": ["archive.orders_2020", "raw.customers", "raw.orders"],
        "prod": ["raw.orders"],
    }


OVERRIDE = """\
config_version: 1
name: shop
sources:
  - name: raw
    format: memory
    location: raw
    tables:
      - name: customers
      - name: orders
        location: o
targets:
  dev:
    engine: {kind: memory}
    catalog: {kind: memory}
    sources:
      - name: raw
        tables:
          - name: orders
            %s
"""


@pytest.mark.parametrize(
    ("line", "code", "pointer"),
    [
        ("table: x", "PLS108", "/targets/dev/sources/0/tables/0"),
        ("locaton: y", "PLS101", "/targets/dev/sources/0/tables/0/locaton"),
    ],
)
def test_list_override_errors_point_at_the_entry(
    tmp_path: Path, line: str, code: str, pointer: str
) -> None:
    root = make_project(tmp_path, {"pipeloom.yml": OVERRIDE % line}, convert=False)
    outcome = Project(ProjectOptions(project_dir=root, env={})).bind()
    found = [
        (d.code, d.location.json_pointer if d.location else None)
        for d in outcome.diagnostics
        if d.code.startswith("PLS")
    ]
    assert found == [(code, pointer)]
