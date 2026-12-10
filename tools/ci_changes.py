"""Decide which CI jobs a change can affect.

Reads the changed paths (one per line) on stdin and prints `key=value` lines for
`$GITHUB_OUTPUT`. `--all` skips the diff and turns everything on: push to main, tags, schedule,
manual runs, or a diff that could not be computed. An empty diff and any path no rule knows also
turn everything on, so a gap in the rules costs time, never coverage.

Outputs: `all`, `tests` (pytest paths for the test matrix when `all` is false, may be empty) and
one flag per path-filtered job: `spark`, `duckdb`, `airflow`, `dagster`, `databricks`,
`polars_floor`, `perf`, `demo`. The rules are documented in CONTRIBUTING.md.
"""

from __future__ import annotations

import re
import sys
from collections.abc import Iterable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# Everything runs: the core, the shared test setup, the lock, the tooling and the workflow itself.
EVERYTHING_PREFIXES = ("src/", "tests/", "tools/", "scripts/")
EVERYTHING_FILES = {
    "pyproject.toml",
    "uv.lock",
    "Makefile",
    ".python-version",
    ".pre-commit-config.yaml",
    ".editorconfig",
    ".gitattributes",
    ".github/workflows/ci.yml",
}
# Prose, the docs site and repository metadata: only the tests that read those files.
DOC_PREFIXES = ("docs/", "overrides/", "changelog.d/", ".github/")
DOC_FILES = {"mkdocs.yml", "LICENSE", "NOTICE"}
DOC_TESTS = (
    "tests/docs",
    "tests/test_docs_hooks.py",
    "tests/test_yaml_style.py",
    "tests/test_agent_files.py",
)
# The example projects: the tests that open them, found by scanning the test files.
EXAMPLES_TESTS = ("tests/examples",)
EXAMPLES_REF = re.compile(r"""examples[/"']""")
# Tests that open the docs tree (test_gallery reads docs/examples/index.md).
DOCS_REF = re.compile(r"""docs/|/ ["']docs["']""")
# The reference engine: most core tests and every engine suite run on it.
EVERYTHING_PLUGINS = {"polars"}
JOB_PLUGINS = {
    "spark": "spark",
    "duckdb": "duckdb",
    "airflow": "airflow",
    "dagster": "dagster",
    "databricks": "databricks",
    "polars_floor": "polars",
}


def _plugins(root: Path) -> list[str]:
    return sorted(p.name.removeprefix("pipeloom-") for p in (root / "plugins").glob("pipeloom-*"))


def _read(files: Iterable[Path]) -> str:
    return "\n".join(f.read_text(encoding="utf-8", errors="replace") for f in files)


def _depends(root: Path, plugins: list[str]) -> dict[str, set[str]]:
    """Plugin -> the plugins its sources or tests import, or its pyproject names."""
    deps: dict[str, set[str]] = {}
    for q in plugins:
        base = root / "plugins" / f"pipeloom-{q}"
        text = _read(
            [*base.glob("src/**/*.py"), *base.glob("tests/**/*.py"), base / "pyproject.toml"]
        )
        deps[q] = {p for p in plugins if p != q and re.search(rf"\bpipeloom[_-]{p}\b", text)}
    return deps


def _all_on(plugins_flags: Iterable[str]) -> dict[str, str]:
    out = {"all": "true", "tests": ""}
    out.update({flag: "true" for flag in (*plugins_flags, "perf", "demo")})
    return out


def classify(paths: Iterable[str], root: Path = ROOT) -> dict[str, str]:
    paths = [p.strip().replace("\\", "/") for p in paths if p.strip()]
    if not paths:
        return _all_on(JOB_PLUGINS)
    plugins = _plugins(root)
    changed: set[str] = set()
    tests: set[str] = set()
    examples = docs = False
    for p in paths:
        m = re.match(r"plugins/pipeloom-([^/]+)/", p)
        if p in EVERYTHING_FILES or p.startswith(EVERYTHING_PREFIXES):
            return _all_on(JOB_PLUGINS)
        if m and m[1] in plugins and m[1] not in EVERYTHING_PLUGINS:
            changed.add(m[1])
        elif p.startswith("examples/"):
            examples = True
        elif p.startswith(DOC_PREFIXES) or p in DOC_FILES or ("/" not in p and p.endswith(".md")):
            tests.update(DOC_TESTS)
            docs = True
        else:  # polars, a plugin the tree does not list, or a path no rule knows
            return _all_on(JOB_PLUGINS)
    # A plugin that imports a changed one is affected too (spark -> databricks -> airflow).
    deps = _depends(root, plugins)
    affected = set(changed)
    while grown := {q for q in plugins if deps[q] & affected} - affected:
        affected |= grown
    test_files = sorted([*(root / "tests").rglob("*.py"), *root.glob("plugins/*/tests/**/*.py")])
    if docs:
        tests.update(
            f.relative_to(root).as_posix() for f in test_files if DOCS_REF.search(_read([f]))
        )
    if examples:
        tests.update(DOC_TESTS)
        tests.update(EXAMPLES_TESTS)
        tests.update(
            f.relative_to(root).as_posix() for f in test_files if EXAMPLES_REF.search(_read([f]))
        )
    for q in affected:
        tests.add(f"plugins/pipeloom-{q}/tests")
    if affected:
        # Module, distribution or engine kind ("duckdb"): extra matches only cost a test run.
        pattern = re.compile(r"\b(?:pipeloom[_-])?(" + "|".join(sorted(affected)) + r")\b")
        tests.update(
            f.relative_to(root).as_posix()
            for f in (root / "tests").rglob("*.py")
            if pattern.search(_read([f]))
        )
    out = {"all": "false", "tests": " ".join(sorted(tests))}
    out.update({flag: str(plug in affected).lower() for flag, plug in JOB_PLUGINS.items()})
    out["perf"] = "false"
    out["demo"] = str("duckdb" in affected).lower()
    return out


def main(argv: list[str]) -> int:
    out = _all_on(JOB_PLUGINS) if "--all" in argv else classify(sys.stdin)
    for key, value in out.items():
        print(f"{key}={value}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
