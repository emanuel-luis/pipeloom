from __future__ import annotations

import json
import subprocess
import sys
import webbrowser
from pathlib import Path

import pytest
from click.testing import CliRunner

from pipeloom.cli import main
from pipeloom_ui.server import UiServer

RUN = "20261206T000000Z-abc123"
RUN2 = "20261207T000000Z-def456"


def test_export_writes_static_site(artifacts: Path, tmp_path: Path) -> None:
    out = tmp_path / "site"
    r = CliRunner().invoke(main, ["ui", "--artifacts", str(artifacts), "export", str(out)])
    assert r.exit_code == 0, r.output
    data = (out / "data.js").read_text(encoding="utf-8")
    assert data.startswith("window.PIPELOOM_DATA = ")
    doc = json.loads(data.removeprefix("window.PIPELOOM_DATA = ").rstrip(";\n"))
    assert f"api/run/{RUN}/graph" in doc
    assert 'src="data.js"' in (out / "index.html").read_text(encoding="utf-8")
    again = CliRunner().invoke(main, ["ui", "--artifacts", str(artifacts), "export", str(out)])
    assert again.exit_code == 2


def test_export_drops_row_values_by_default(artifacts: Path, tmp_path: Path) -> None:
    out = tmp_path / "site"
    r = CliRunner().invoke(main, ["ui", "--artifacts", str(artifacts), "export", str(out)])
    assert r.exit_code == 0, r.output
    data = (out / "data.js").read_text(encoding="utf-8")
    assert "PLX001" in data
    for secret in ("WM-BEFORE", "WM-AFTER", "ERROR-TEXT", "EVENT-DATA"):
        assert secret not in data


def test_export_include_values_keeps_them(artifacts: Path, tmp_path: Path) -> None:
    out = tmp_path / "site"
    args = ["ui", "--artifacts", str(artifacts), "export", "--include-values", str(out)]
    r = CliRunner().invoke(main, args)
    assert r.exit_code == 0, r.output
    data = (out / "data.js").read_text(encoding="utf-8")
    for secret in ("WM-BEFORE", "WM-AFTER", "ERROR-TEXT", "EVENT-DATA"):
        assert secret in data


def test_serve_port_and_open(artifacts: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    opened: list[str] = []
    monkeypatch.setattr(UiServer, "serve_forever", lambda self: None)
    monkeypatch.setattr(webbrowser, "open", lambda url: opened.append(url))
    r = CliRunner().invoke(main, ["ui", "--artifacts", str(artifacts), "--port", "0", "--open"])
    assert r.exit_code == 0, r.output
    url = r.output.strip()
    assert url.startswith("http://127.0.0.1:") and url.endswith("/") and opened == [url]


def test_missing_artifacts_is_usage_error(tmp_path: Path) -> None:
    r = CliRunner().invoke(main, ["ui", "--artifacts", str(tmp_path / "none")])
    assert r.exit_code == 2


def test_never_imports_user_code() -> None:
    code = (
        "import sys, pipeloom_ui.server, pipeloom_ui.store;"
        "bad=[m for m in sys.modules if m.startswith(('pipeloom.discovery','pipeloom.runtime'))];"
        "assert not bad, bad"
    )
    subprocess.run([sys.executable, "-c", code], check=True)
