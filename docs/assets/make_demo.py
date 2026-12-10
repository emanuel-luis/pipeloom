"""Render docs/assets/demo.svg: a real `pipeloom validate` and `pipeloom run` session.

Run from the repo root with `make demo-svg`. It scaffolds the demo project in a temp folder, runs
the two commands, and draws their output with rich's SVG export (dark panel, readable on both
site themes). The commands are real; only the prompt lines are added and the artifacts line is
dropped to keep the image narrow.
"""

from __future__ import annotations

import re
import shutil
import subprocess
import tempfile
from pathlib import Path

from rich.console import Console
from rich.terminal_theme import MONOKAI
from rich.text import Text

OUT = Path(__file__).with_name("demo.svg")


def capture(args: list[str], cwd: Path) -> list[str]:
    done = subprocess.run(
        ["pipeloom", *args], cwd=cwd, capture_output=True, text=True, encoding="utf-8", check=True
    )
    lines = (done.stdout + done.stderr).splitlines()
    return [ln for ln in lines if " artifacts: " not in ln and ln.strip()]


def style(line: str) -> Text:
    text = Text(line)
    text.highlight_regex(r"\b(OK|PASS|valid)\b", "bold green")
    text.highlight_regex(r"\b(FAIL|ERROR)\b", "bold red")
    text.highlight_regex(r"^\d\d:\d\d:\d\d", "dim")
    return text


def main() -> None:
    if shutil.which("pipeloom") is None:
        raise SystemExit("pipeloom is not on PATH: run with uv run --all-packages")
    console = Console(record=True, width=100, force_terminal=True, color_system="truecolor")
    with tempfile.TemporaryDirectory() as tmp:
        project = Path(tmp) / "shop"
        subprocess.run(["pipeloom", "demo", str(project)], check=True, capture_output=True)
        for args in (["validate"], ["run"]):
            console.print(Text(f"$ pipeloom {' '.join(args)}", style="bold cyan"))
            for ln in capture(args, project):
                console.print(style(re.sub(r"\s+\|\s+target dev$", "", ln)))
            console.print()
    console.save_svg(str(OUT), title="pipeloom", theme=MONOKAI)
    print(f"wrote {OUT} ({OUT.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
