"""Unticking a value gives the same runs as before each tab had its own values.

``BEFORE`` was recorded from the unticked-values list on 2026-12-27, by running
this file against the code it replaced: which values a step in each tab would
run with (``derive_target_for_node``), the ticks on the node, and the step's
colour after everything ticked in the other tab had run. One difference is
meant: a step with every value unticked now says so when run by any route.
"""

from __future__ import annotations

import pytest

from scistack_gui.domain.tabs import within_tab
from scistack_gui.runtime.db import get_db
from scistack_gui.services.execution_service import derive_target_for_node
from tests.test_read_excel_parameters import (  # noqa: F401 (steps is a fixture)
    _declare, _drawn, _read_excel_step, _run, _step_writing, steps,
)
from tests.test_submodule_tabs import _edge, _ok, _place, _use


def _untick(client, tab, name, values):
    r = client.put(f"/api/parameters/{name}", json={
        "values": values, "name": name, "action": "untick", "pipeline_id": tab})
    assert r.json()["ok"], r.text


#: name -> (declared, unticked in tab A, unticked in tab B)
SITUATIONS = {
    "nothing unticked": (["a", "b", "c"], [], []),
    "some": (["a", "b", "c"], ["b"], []),
    "all": (["a", "b"], ["a", "b"], []),
    "one tab has more than the other": (["a", "b", "c"], ["c"], ["a", "b"]),
    "whole numbers": ([6, 7.0, 8.5], [6], ["7.0"]),
    "matlab's 6.0": ([6, 7], ["6.0"], []),
    "a generated range": (list(range(12)), [3, 4], [0]),
    "one value": (["a"], [], []),
}

_N = list(map(str, range(12)))
_ON = lambda values, *off: {v: v not in off for v in values}  # noqa: E731
_ABC = ["a", "b", "c"]

BEFORE: dict = {
    "nothing unticked": {
        "a": _ABC, "b": _ABC, "inside": _ABC, "ticks a": _ON(_ABC), "ticks b": _ON(_ABC)},
    "some": {
        "a": ["a", "c"], "b": _ABC, "inside": ["a", "c"],
        "ticks a": _ON(_ABC, "b"), "ticks b": _ON(_ABC),
        "after b ran": ["red", "green"], "after both ran": ["green", "green"]},
    "all": {
        "a": [], "b": ["a", "b"], "inside": [],
        "ticks a": _ON("ab", "a", "b"), "ticks b": _ON("ab")},
    "one tab has more than the other": {
        "a": ["a", "b"], "b": ["c"], "inside": ["a", "b"],
        "ticks a": _ON(_ABC, "c"), "ticks b": _ON(_ABC, "a", "b"),
        "after b ran": ["red", "green"], "after both ran": ["green", "green"]},
    "whole numbers": {
        "a": ["7.0", "8.5"], "b": ["6", "8.5"], "inside": ["7.0", "8.5"],
        "ticks a": _ON(["6", "7.0", "8.5"], "6"), "ticks b": _ON(["6", "7.0", "8.5"], "7.0")},
    # Before, the node still showed 6 ticked: only the run knew 6.0 is 6.
    "matlab's 6.0": {
        "a": ["7"], "b": ["6", "7"], "inside": ["7"],
        "ticks a": _ON("67", "6"), "ticks b": _ON("67")},
    "a generated range": {
        "a": [n for n in _N if n not in ("3", "4")], "b": _N[1:],
        "inside": [n for n in _N if n not in ("3", "4")],
        "ticks a": _ON(_N, "3", "4"), "ticks b": _ON(_N, "0")},
    "one value": {
        "a": ["a"], "b": ["a"], "inside": ["a"], "ticks a": _ON("a"), "ticks b": _ON("a")},
}


def _runs_with(tab, node) -> list[str]:
    with within_tab(tab):
        return [str(t["constants"]["sheet_name"]) for t in derive_target_for_node(get_db(), node)]


def _ticks(client, tab) -> dict[str, bool]:
    graph = client.get("/api/pipeline", params={"pipeline_id": tab}).json()
    node = next(n for n in graph["nodes"] if n["data"].get("label") == "sheet_name")
    return {v["value"]: v["checked"] for v in node["data"]["values"]}


@pytest.fixture
def world(steps, client):  # noqa: F811
    """Tabs A and B, each reading ``sheet_name`` into its own variable, and tab A
    also feeding it to a step inside a submodule."""
    a, b = steps.tabs["fn_rom"], steps.tabs["fn_demo"]
    from scidb import BaseVariable

    for n in ("SheetA", "SheetB", "SheetInside"):
        type(n, (BaseVariable,), {})
    _declare("sheet_name", "a")
    _read_excel_step(client, "fn_a", "sheet_name", "SheetA", a)
    _read_excel_step(client, "fn_b", "sheet_name", "SheetB", b)
    inside = client.post("/api/pipelines", json={"name": "inside"}).json()["pipeline_id"]
    _place(client, "port_sheet", "inputPortNode", "sheet", inside)
    _place(client, "port_io", "inputPortNode", "io", inside)
    _place(client, "fn_in", "functionNode", "pandas.read_excel", inside)
    _place(client, "out_in", "variableNode", "SheetInside", inside)
    _ok(_edge(client, "s1", "port_sheet", "fn_in", target_handle="in__sheet_name"))
    _ok(_edge(client, "s2", "port_io", "fn_in", target_handle="in__io"))
    _ok(_edge(client, "s3", "fn_in", "out_in"))
    use = _use(client, a, inside)
    _ok(_edge(client, "s4", _drawn(client, a, "sheet_name"), use, target_handle="in__sheet"))
    _ok(_edge(client, "s5", _drawn(client, a, "workbook"), use, target_handle="in__io"))
    return a, b


@pytest.mark.parametrize("steps", ["two tabs"], indirect=True)
@pytest.mark.parametrize("name", SITUATIONS)
def test_the_same_values_run(world, client, name):
    a, b = world
    declared, off_a, off_b = SITUATIONS[name]
    _declare("sheet_name", *declared)
    for tab, off in ((a, off_a), (b, off_b)):
        if off:
            _untick(client, tab, "sheet_name", off)
    fn_a, fn_b = _step_writing(client, a, "SheetA"), _step_writing(client, b, "SheetB")
    got = {
        "a": _runs_with(a, fn_a), "b": _runs_with(b, fn_b), "inside": _runs_with(a, "fn_in"),
        "ticks a": _ticks(client, a), "ticks b": _ticks(client, b),
    }
    if name in ("some", "one tab has more than the other"):
        _run(client, fn_b, b)
        got["after b ran"] = [_colour(client, a, "SheetA"), _colour(client, b, "SheetB")]
        _run(client, fn_a, a)
        got["after both ran"] = [_colour(client, a, "SheetA"), _colour(client, b, "SheetB")]
    assert got == BEFORE[name]


def _colour(client, tab, output):
    graph = client.get("/api/pipeline", params={"pipeline_id": tab}).json()
    return next(n["data"]["run_state"] for n in graph["nodes"]
                if n["type"] == "functionNode" and output in n["data"]["output_types"])
