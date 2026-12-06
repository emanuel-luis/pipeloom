"""What the server knows about one project, and what a cursor position points at.

No LSP types here: the functions take text and positions and return plain data.
"""

from __future__ import annotations

import ast
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from pipeloom.api import Project, ProjectOptions
from pipeloom.authoring import Ref
from pipeloom.diagnostics import Diagnostic
from pipeloom.discovery.model import DiscoveredModel

PROJECT_FILE = "pipeloom.yml"


@dataclass(frozen=True)
class Index:
    """One validation of a project: its diagnostics and the models discovery found."""

    project_dir: Path
    diagnostics: tuple[Diagnostic, ...] = ()
    models: dict[str, DiscoveredModel] = field(default_factory=dict)


def find_project_dir(path: str) -> Path | None:
    """The nearest folder above `path` that holds pipeloom.yml."""
    for parent in Path(path).parents:
        if (parent / PROJECT_FILE).is_file():
            return parent
    return None


def build_index(project_dir: Path, target: str | None = None) -> Index:
    project = Project(ProjectOptions(project_dir=project_dir, target=target, env=os.environ))
    outcome = project.validate()
    models: dict[str, DiscoveredModel] = {}
    if project.discovery is not None:
        for m in project.discovery.discover().models:
            models.setdefault(m.name, m)
    return Index(project_dir, outcome.diagnostics, models)


@dataclass(frozen=True)
class Target:
    """A name in a model file that points at a model: a parameter or the argument of `ref`."""

    param: str | None
    """The parameter name; None for `ref("...")`."""
    function: str | None
    """The function that declares the parameter."""
    name: str
    """The parameter name, or the string inside `ref`."""


def target_at(source: str, line: int, col: int) -> Target | None:
    """What the 0-based position points at in `source`; None when it is neither a parameter
    nor a `ref` argument, or the file does not parse."""
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return None
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            args = node.args
            for a in (*args.posonlyargs, *args.args, *args.kwonlyargs):
                if a.lineno - 1 == line and a.col_offset <= col <= a.col_offset + len(a.arg):
                    return Target(a.arg, node.name, a.arg)
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "ref"
            and node.args
            and isinstance(c := node.args[0], ast.Constant)
            and isinstance(c.value, str)
            and c.lineno - 1 == line
            and c.end_lineno == c.lineno
            and c.col_offset <= col <= (c.end_col_offset or 0)
        ):
            # ponytail: ast offsets are UTF-8 bytes, LSP columns UTF-16; equal for ASCII source
            return Target(None, None, c.value)
    return None


def resolve(index: Index, target: Target, rel_file: str) -> DiscoveredModel | None:
    """The model a target names. A parameter follows the decorator's `inputs` first."""
    name = target.name
    if target.param is not None:
        owner = next(
            (m for m in index.models.values() if m.file == rel_file and m.attr == target.function),
            None,
        )
        if owner is None:
            return None
        inputs = owner.kwargs.get("inputs")
        bound = inputs.get(target.param) if isinstance(inputs, dict) else None
        if isinstance(bound, Ref):
            name = bound.name
        elif bound is not None:
            return None  # a source, not a model
    return index.models.get(name)


def describe(model: DiscoveredModel) -> str:
    """Markdown for a hover."""
    lines = [f"**{model.name}**"]
    if isinstance(desc := model.kwargs.get("description"), str):
        lines.append(desc)
    facts = []
    if isinstance(mat := model.kwargs.get("materialized"), str):
        facts.append(f"materialized: {mat}")
    tags = model.kwargs.get("tags")
    if isinstance(tags, list | tuple) and tags:
        facts.append("tags: " + ", ".join(str(t) for t in tags))
    facts.append(f"{model.file}:{model.line}")
    lines.append(" | ".join(facts))
    return "\n\n".join(lines)


_REF_PREFIX = re.compile(r"""\bref\(\s*["'][\w.]*$""")
_DEF_PREFIX = re.compile(r"""^\s*(?:async\s+)?def\s+\w+\([^)]*$""")


def wants_model_names(line_prefix: str) -> bool:
    """True inside `ref("...` or in the parameter list of a `def` on one line."""
    return bool(_REF_PREFIX.search(line_prefix) or _DEF_PREFIX.match(line_prefix))
