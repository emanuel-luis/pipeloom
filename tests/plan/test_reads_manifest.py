"""Read inputs in the manifest (ADR-0069 point 9): ordinary inputs plus the optional `reads`."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

from pipeloom.api import Project, ProjectOptions
from pipeloom.plan.manifest import manifest_bytes
from tests.conftest import make_project
from tests.plan.test_plan import normalize

FILES = {
    "pipeloom.yml": (
        "config_version: 1\nname: shop\n"
        "sources:\n  - name: raw\n    format: memory\n    location: raw\n"
        "    tables:\n      - name: orders\n      - name: customers\n"
        "targets:\n  dev:\n    engine: {kind: memory}\n    catalog: {kind: memory}\n"
    ),
    "models/m.py": (
        "from pipeloom import model, ref, source\n\n\n"
        "@model\ndef stg(ctx, orders):\n    return orders\n\n\n"
        "@model(inputs={'c': source('raw', 'customers')})\n"
        "def enriched(ctx, stg):\n"
        "    o = ctx.read(source('raw', 'orders'))\n"
        "    c = ctx.read('c')\n"
        "    again = ctx.read('stg')\n"
        "    return ctx.sql('select * from stg join orders join c')\n"
    ),
}


def test_reads_are_inputs_and_listed(tmp_path: Path, golden: Callable[[str, str], None]) -> None:
    root = make_project(tmp_path, FILES, convert=False)
    outcome = Project(ProjectOptions(project_dir=root, env={})).compile()
    assert outcome.value is not None, outcome.diagnostics
    assert not [d for d in outcome.diagnostics if d.code == "PLK603"]
    text = manifest_bytes(outcome.value, stable=True).decode("utf-8")
    nodes = json.loads(text)["nodes"]
    enriched = nodes["model.shop.enriched"]
    assert enriched["inputs"] == {
        "c": "source.shop.raw.customers",
        "orders": "source.shop.raw.orders",
        "stg": "model.shop.stg",
    }
    assert enriched["reads"] == ["c", "orders"]
    assert "reads" not in nodes["model.shop.stg"]
    golden("manifest/reads.json", normalize(text))
