"""`--skip-unchanged` (ADR-0058)."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from pipeloom.builtins.filesystem import FilesystemCatalog
from pipeloom.cli import main
from pipeloom.engine.protocols import VersionedCatalog
from pipeloom.engine.types import TargetRef
from pipeloom.runtime.executors.process import ChildCommand
from pipeloom.testing.memory import MemoryCatalog
from tests.conftest import make_project

MODEL = """\
from pipeloom import model


@model
def {name}(ctx{arg}):
    return ctx.sql("select {n} as id{frm}")  # {tag}
"""


def _project(
    tmp_path: Path, tag: str = "v1", extra: dict[str, str] | None = None, helper: str = "1"
) -> Path:
    store = (tmp_path / "store").as_posix()
    yml = (
        "config_version: 1\nname: shop\ndefault_target: dev\ntargets:\n  dev:\n"
        f"    engine: {{kind: memory, root: '{store}'}}\n"
        f"    catalog: {{kind: memory, root: '{store}'}}\n"
    )
    files = {"pipeloom.yml": yml, "helpers.py": f"VALUE = {helper}\n", **(extra or {})}
    for name, arg, frm, n in (
        ("a", "", "", 1),
        ("b", ", a", " from a", 2),
        ("c", ", b", " from b", 3),
    ):
        files[f"models/{name}.py"] = MODEL.format(
            name=name, arg=arg, frm=frm, n=n, tag=tag if name == "b" else "x"
        )
    return make_project(tmp_path, files)


def _run(root: Path, *args: str, cmd: str = "build") -> Any:
    return CliRunner().invoke(
        main,
        [cmd, "--project-dir", str(root), "--log-format", "json", *args],
        env={"PIPELOOM_TARGET": ""},
    )


def _status(root: Path, run_id: str) -> dict[str, tuple[str, str | None]]:
    path = root / "target" / "runs" / run_id / "run_results.json"
    doc = json.loads(path.read_text(encoding="utf-8"))
    return {r["unit_id"]: (r["status"], r["skip_reason"]) for r in doc["results"]}


RAN = ("succeeded", None)
SKIPPED = ("skipped", "up_to_date")


def test_second_identical_build_runs_zero_units(tmp_path: Path) -> None:
    root = _project(tmp_path)
    assert _run(root, "--skip-unchanged", "--run-id", "r1").exit_code == 0
    assert _status(root, "r1") == {"a": RAN, "b": RAN, "c": RAN}
    result = _run(root, "--skip-unchanged", "--run-id", "r2")
    assert result.exit_code == 0, result.output
    assert _status(root, "r2") == {"a": SKIPPED, "b": SKIPPED, "c": SKIPPED}


def test_a_changed_model_reruns_it_and_its_descendants(tmp_path: Path) -> None:
    root = _project(tmp_path)
    assert _run(root, "--skip-unchanged", "--run-id", "r1").exit_code == 0
    _project(tmp_path, tag="v2")
    result = _run(root, "--skip-unchanged", "--run-id", "r2")
    assert result.exit_code == 0, result.output
    assert _status(root, "r2") == {"a": SKIPPED, "b": RAN, "c": RAN}


def test_a_changed_target_reruns_only_that_unit(tmp_path: Path) -> None:
    root = _project(tmp_path)
    assert _run(root, "--skip-unchanged", "--run-id", "r1").exit_code == 0
    next((tmp_path / "store").glob("*.a.json")).unlink()  # an external change to the table of a
    assert _run(root, "--skip-unchanged", "--run-id", "r2").exit_code == 0
    # a is rebuilt with the same rows: the content version is back, so its children hold.
    assert _status(root, "r2") == {"a": RAN, "b": SKIPPED, "c": SKIPPED}


def test_without_the_flag_every_unit_runs(tmp_path: Path) -> None:
    root = _project(tmp_path)
    assert _run(root, "--skip-unchanged", "--run-id", "r1").exit_code == 0
    assert _run(root, "--run-id", "r2").exit_code == 0
    assert _status(root, "r2") == {"a": RAN, "b": RAN, "c": RAN}
    assert _run(root, "--skip-unchanged", "--full-refresh", "--run-id", "r3").exit_code == 0
    assert _status(root, "r3") == {"a": RAN, "b": RAN, "c": RAN}


def test_the_flag_on_run_and_in_the_child_command(tmp_path: Path) -> None:
    root = _project(tmp_path)
    assert _run(root, "--skip-unchanged", "--run-id", "r1", cmd="run").exit_code == 0
    assert _run(root, "--skip-unchanged", "--run-id", "r2", cmd="run").exit_code == 0
    assert _status(root, "r2")["c"] == SKIPPED
    child = ChildCommand(
        project_dir=root,
        target="dev",
        manifest=root / "m.json",
        run_id="r",
        plan_hash="0" * 64,
        full_refresh=False,
        vars=None,
        plugins=(),
        skip_unchanged=True,
    )
    assert "--skip-unchanged" in child.argv("a")
    assert "--skip-unchanged" in _run(root, "--help").output


def test_builtin_catalogs_report_data_versions(tmp_path: Path) -> None:
    ref = TargetRef(None, "s", "t")
    mem = MemoryCatalog()
    fs = FilesystemCatalog(tmp_path)
    assert isinstance(mem, VersionedCatalog) and isinstance(fs, VersionedCatalog)
    assert mem.data_version(ref) is None and fs.data_version(ref) is None
    mem.store[ref.relation_name] = ({"id": 1},)
    first = mem.data_version(ref)
    assert first is not None and first == mem.data_version(ref)
    mem.store[ref.relation_name] = ({"id": 2},)
    assert mem.data_version(ref) != first


def test_a_catalog_without_data_versions_never_skips(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The class the registry builds from, as the suite may have reloaded the module.
    monkeypatch.delattr(sys.modules["pipeloom.testing.memory"].MemoryCatalog, "data_version")
    root = _project(tmp_path)
    first = _run(root, "--skip-unchanged", "--run-id", "r1")
    assert first.exit_code == 0, first.output
    assert _run(root, "--skip-unchanged", "--run-id", "r2").exit_code == 0
    assert _status(root, "r2") == {"a": RAN, "b": RAN, "c": RAN}


def test_a_plain_run_invalidates_the_stamp(tmp_path: Path) -> None:
    root = _project(tmp_path)
    assert _run(root, "--skip-unchanged", "--run-id", "r1").exit_code == 0
    assert _run(root, "--vars", "{x: 1}", "--run-id", "r2").exit_code == 0
    assert _run(root, "--skip-unchanged", "--run-id", "r3").exit_code == 0
    assert _status(root, "r3") == {"a": RAN, "b": RAN, "c": RAN}


TESTS = """\
models:
  - name: b
    data_tests:
      - name: id_unique
        check:
          unique:
            - id
"""


def test_an_untested_stamp_does_not_skip_a_tested_run(tmp_path: Path) -> None:
    root = _project(tmp_path, extra={"models/props.yml": TESTS})
    assert _run(root, "--skip-unchanged", "--run-id", "r1", cmd="run").exit_code == 0
    assert _run(root, "--skip-unchanged", "--run-id", "r2").exit_code == 0
    assert _status(root, "r2")["b"] == RAN  # the data tests had not run for the stamp
    assert _run(root, "--skip-unchanged", "--run-id", "r3").exit_code == 0
    assert _status(root, "r3")["b"] == SKIPPED


def test_an_edited_helper_module_reruns_everything(tmp_path: Path) -> None:
    root = _project(tmp_path)
    assert _run(root, "--skip-unchanged", "--run-id", "r1").exit_code == 0
    _project(tmp_path, helper="2")  # same models, another helpers.py
    assert _run(root, "--skip-unchanged", "--run-id", "r2").exit_code == 0
    assert _status(root, "r2") == {"a": RAN, "b": RAN, "c": RAN}


RELS = """\
models:
  - name: d
    data_tests:
      - name: id_in_b
        check:
          relationships:
            column: id
            to:
              ref: b
            field: id
"""


def test_a_relationships_target_reruns_the_test(tmp_path: Path) -> None:
    extra = {
        "models/d.py": MODEL.format(name="d", arg="", frm="", n=2, tag="x"),
        "models/props.yml": RELS,
    }
    root = _project(tmp_path, extra=extra)
    assert _run(root, "--skip-unchanged", "--run-id", "r1").exit_code == 0
    assert _run(root, "--skip-unchanged", "--run-id", "r2").exit_code == 0
    assert _status(root, "r2")["d"] == SKIPPED
    _project(tmp_path, tag="v2", extra=extra)  # b changes; d does not read it
    assert _run(root, "--skip-unchanged", "--run-id", "r3").exit_code == 0
    assert _status(root, "r3")["d"] == RAN


def test_python_files_prunes_skipped_and_dot_dirs(tmp_path: Path) -> None:
    from pipeloom.runtime.fingerprint import _python_files

    for rel in (
        "a.py",
        "pkg/b.py",
        ".venv/lib/c.py",
        "x/site-packages/d.py",
        "x/.git/e.py",
        "n.txt",
    ):
        f = tmp_path / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text("", encoding="utf-8")
    assert sorted(p.relative_to(tmp_path).as_posix() for p in _python_files(tmp_path)) == [
        "a.py",
        "pkg/b.py",
    ]
