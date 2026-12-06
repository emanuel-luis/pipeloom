from __future__ import annotations

import hashlib

from pipeloom.plan.identity import asset_uri
from pipeloom_airflow.naming import (
    FINALIZE_ID,
    TASK_ID_MAX,
    airflow_run_id,
    task_ids,
)


def test_run_id_vectors() -> None:
    run = "manual__2026-11-05T10:00:00+00:00"
    assert airflow_run_id("shop", run) == "af-f4c034e0fd5416f5"
    assert airflow_run_id("shop", run, "g1") == "af-9f67ccf8cd211856"
    assert airflow_run_id("a", "bc") == "af-40bb547d936bbd31"
    assert airflow_run_id("ab", "c") == "af-6c032e631d39a14d"


def test_ids_replace_unsafe_characters_and_say_so_with_a_hash() -> None:
    out = task_ids(["a b", "c/d", "ok-1.x"], reserved=())
    assert out["ok-1.x"] == "ok-1.x"
    assert out["a b"] == "a_b_" + hashlib.sha256(b"a b").hexdigest()[:8]
    assert out["c/d"].startswith("c_d_") and len(out["c/d"]) == 12


def test_a_long_id_is_cut_and_hashed() -> None:
    raw = "x" * 250
    out = task_ids([raw], reserved=())[raw]
    assert len(out) == TASK_ID_MAX
    assert out == "x" * 191 + "_" + hashlib.sha256(raw.encode()).hexdigest()[:8]
    assert out.endswith("_086d4a1c")


def test_ids_that_clean_to_the_same_text_stay_apart() -> None:
    out = task_ids(["a b", "a_b", "c"], reserved=())
    assert out["c"] == "c" and out["a_b"] == "a_b"
    assert out["a b"] != out["a_b"]


def test_an_id_depends_on_its_unit_alone() -> None:
    """ADR-0072: selecting more or fewer units never renames one."""
    names = ["a b", "a_b", "x" * 250, FINALIZE_ID, "plain"]
    alone = {n: task_ids([n], reserved={FINALIZE_ID})[n] for n in names}
    assert task_ids(names, reserved={FINALIZE_ID}) == alone
    assert task_ids(names[::-1], reserved={FINALIZE_ID}) == alone


def test_a_reserved_id_gets_a_suffix() -> None:
    out = task_ids([FINALIZE_ID, "x"], reserved={FINALIZE_ID})
    assert out[FINALIZE_ID] != FINALIZE_ID and out[FINALIZE_ID].startswith(FINALIZE_ID + "_")
    assert out["x"] == "x"


def test_repeated_raw_names_are_one_entry() -> None:
    assert task_ids(["a", "a"], reserved=()) == {"a": "a"}


def test_asset_uri_encodes_values() -> None:
    uri = asset_uri(
        "pipeloom://{project}/{target}/{relation}",
        project="shop",
        target="dev",
        model="m",
        relation="main.sales/x y",
        unique_id="model.shop.m",
    )
    assert uri == "pipeloom://shop/dev/main.sales%2Fx%20y"
    assert (
        asset_uri("{unique_id}", project="p", target="t", model="m", relation="r", unique_id="u")
        == "u"
    )
