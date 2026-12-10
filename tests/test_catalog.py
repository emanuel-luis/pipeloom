from __future__ import annotations

import re
from pathlib import Path

import pytest

from pipeloom.diagnostics.codes import CATALOG, Layer, info, render_markdown

ROOT = Path(__file__).parent.parent
CODE = re.compile(r"\bPL[A-Z]{1,2}\d{3}\b")


def test_every_literal_in_src_is_in_the_catalog() -> None:
    used = {
        code
        for path in (ROOT / "src").rglob("*.py")
        for code in CODE.findall(path.read_text(encoding="utf-8"))
    }
    assert used - set(CATALOG) == set()


def test_every_active_code_has_a_case_file() -> None:
    cases = {p.stem for p in (ROOT / "tests" / "cases").glob("*.yml")}
    active = {c for c, i in CATALOG.items() if i.status == "active"}
    assert active - cases == set()
    assert cases - set(CATALOG) == set()
    retired = {c for c, i in CATALOG.items() if i.status == "retired"}
    assert retired & cases == set()


def test_retired_codes_are_not_emitted() -> None:
    retired = {c for c, i in CATALOG.items() if i.status == "retired"}
    assert retired == {"PLK601", "PLK604", "PLC502", "PLR205"}
    assert {info(c).retired for c in retired} == {"0.9"}
    used = {
        code
        for path in (ROOT / "src").rglob("*.py")
        if path.name != "codes.py"
        for code in CODE.findall(path.read_text(encoding="utf-8"))
    }
    assert retired & used == set()
    assert "Retired in 0.9: no longer emitted." in render_markdown()


def test_codes_are_well_formed_and_sorted() -> None:
    assert list(CATALOG) == sorted(CATALOG)
    for code, entry in CATALOG.items():
        assert CODE.fullmatch(code) and entry.code == code
        assert isinstance(entry.layer, Layer)


def test_active_codes_and_others_reserved() -> None:
    active = {c for c, i in CATALOG.items() if i.status == "active"}
    assert active == (
        {f"PLY00{n}" for n in range(1, 6)}
        | {f"PLS10{n}" for n in range(1, 9)}
        | {"PLR201", "PLR202", "PLR203", "PLR204", "PLR206", "PLR207"}
        | {f"PLG30{n}" for n in range(1, 7)}
        | {"PLE401", "PLU001", "PLU002", "PLU003"}
        | {f"PLP40{n}" for n in range(1, 10)}
        | {"PLC501", "PLC503", "PLC504", "PLC505", "PLC506", "PLC507", "PLC508"}
        | {"PLK602", "PLK603", "PLK605"}
        | {"PLX101", "PLM201", "PLM204", "PLC509", "PLP409"}
        | {"PLX103", "PLX105", "PLX106", "PLX107", "PLM206", "PLM202"}
        | {"PLM203", "PLM205", "PLP410"}
        | {"PLQ301", "PLQ302", "PLP411", "PLP412", "PLC510"}
        | {"PLX102", "PLX104", "PLP413"}
        | {"PLX108", "PLX109", "PLM207"}
        | {"PLD001", "PLD003", "PLD004", "PLD005", "PLD006", "PLD007", "PLD008", "PLD009"}
        | {"PLD010", "PLD011", "PLD012", "PLD013", "PLD014", "PLD015"}
        | {f"PLA00{n}" for n in range(1, 10)}
        | {"PLG307", "PLG308", "PLX110", "PLX111", "PLX112", "PLX113"}
        | {"PLM208", "PLP414"}
        | {"PLX117", "PLX118"}
        | {"PLR208", "PLX114", "PLX115"}
        | {"PLP415", "PLQ303"}
        | {"PLP416"}
        | {"PLC513", "PLK606", "PLX120"}
        | {"PLR209", "PLR210"}
        | {"PLX121", "PLU004", "PLX122"}
        | {"PLG309", "PLX130", "PLX131"}
        | {"PLP418", "PLX133", "PLA010", "PLW001", "PLD016"}
        | {"PLP417", "PLC514", "PLM209", "PLX132", "PLM210"}
        | {"PLQ340", "PLX140", "PLQ355", "PLQ356"}
        | {"PLS109", "PLV001", "PLR211", "PLK607", "PLC515", "PLC516", "PLX123"}
        | {"PLV050"}
    )
    assert info("PLD002").status == "reserved"
    assert info("PLF701").status == "reserved"


def test_unknown_code_raises() -> None:
    with pytest.raises(KeyError):
        info("PLZ999")


def test_render_markdown_has_a_section_per_code() -> None:
    text = render_markdown()
    for code in CATALOG:
        assert f"### {code} {{#{code.lower()}}}" in text
