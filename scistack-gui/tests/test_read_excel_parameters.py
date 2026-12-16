"""Two ``pandas.read_excel`` steps, each fed by its own Parameter, run from the
canvas: in one hypothesis tab, and split across two.

The user's bug (scistack-debug.log 2026-12-16): the Demographics step read the
ROM sheet, because another ``read_excel`` step had already run with it. So every
test here runs the ROM step FIRST, then checks what the other one SAVED.

Everything is real (the function, the PathInput, the run endpoint, the saved
records) except the workbook parser: the files are empty and ``FakeWorkbook``
answers with a table naming the sheet it was asked for.
"""

from __future__ import annotations

import pandas as pd
import pytest
from scidb import BaseVariable, Parameter, PathInput

from scistack_gui.project import registry
from tests.run_wait import wait_for_runs


class RomSheet(BaseVariable):
    pass


class DemographicsSheet(BaseVariable):
    pass


class FakeWorkbook:
    """What ``pandas.read_excel`` opens: one row naming the sheet."""

    def __init__(self, io, **kwargs):
        self._reader = self

    def parse(self, sheet_name=0, **kwargs):
        return pd.DataFrame({"sheet": [sheet_name]})

    def close(self):
        pass


def _declare(name, *values):
    registry._parameters[name] = Parameter(*values)


def _drawn(client, tab, label):
    """The id of the node labelled *label* on canvas *tab*, or None."""
    graph = client.get("/api/pipeline", params={"pipeline_id": tab}).json()
    return next((n["id"] for n in graph["nodes"] if n["data"].get("label") == label), None)


def _read_excel_step(client, node_id, parameter, output, tab):
    """PathInput + Parameter -> pandas.read_excel -> *output*, on *tab*. A canvas
    holds a PathInput once, so two steps on one tab share its node."""
    workbook = _drawn(client, tab, "workbook") or f"pi_{tab}"
    nodes = {
        f"pa_{node_id}": ("parameterNode", parameter),
        node_id: ("functionNode", "pandas.read_excel"),
        f"out_{node_id}": ("variableNode", output),
    }
    if workbook == f"pi_{tab}":
        nodes[workbook] = ("pathInputNode", "workbook")
    for x, (nid, (kind, label)) in enumerate(nodes.items()):
        r = client.put(f"/api/layout/{nid}", json={
            "x": x * 10, "y": 0, "node_type": kind, "label": label, "pipeline_id": tab})
        assert r.status_code == 200 and r.json()["ok"], r.text
    # The app redraws after a drop, and draws edges between the ids it got back.
    workbook = _drawn(client, tab, "workbook")
    for edge_id, edge in {
        f"e_io_{node_id}": {"source": workbook, "target": node_id, "target_handle": "in__io"},
        f"e_sheet_{node_id}": {
            "source": f"pa_{node_id}", "target": node_id, "target_handle": "in__sheet_name"},
        f"e_out_{node_id}": {"source": node_id, "target": f"out_{node_id}"},
    }.items():
        r = client.put(f"/api/edges/{edge_id}", json=edge)
        assert r.status_code == 200, r.text


@pytest.fixture(params=["same tab", "two tabs"])
def steps(request, client, tmp_path, monkeypatch):
    """The two steps, on one hypothesis tab or on one each."""
    monkeypatch.setattr("pandas.io.excel._base.ExcelFile", FakeWorkbook)
    for subject in (1, 2):
        (tmp_path / f"{subject}.xlsx").touch()
    registry._register_path_input(
        "workbook", PathInput("{subject}.xlsx", root_folder=str(tmp_path), name="workbook"), source="test")
    _declare("sheet_name_ROM", "ROM")
    _declare("sheet_name_demographics", "Demographics")

    first = client.post("/api/hypotheses", json={"name": "range of motion"}).json()["pipeline_id"]
    second = first
    if request.param == "two tabs":
        second = client.post("/api/hypotheses", json={"name": "who they are"}).json()["pipeline_id"]
        assert second != first
    _read_excel_step(client, "fn_rom", "sheet_name_ROM", "RomSheet", first)
    _read_excel_step(client, "fn_demo", "sheet_name_demographics", "DemographicsSheet", second)
    tabs = {"fn_rom": first, "fn_demo": second}


    writes = {"fn_rom": "RomSheet", "fn_demo": "DemographicsSheet"}

    def run(node_id):
        _run(client, _step_writing(client, tabs[node_id], writes[node_id]), tabs[node_id])

    run.tabs = tabs
    yield run


def _run(client, node_id, tab, function="pandas.read_excel"):
    r = client.post("/api/run", json={
        "function_name": function, "variants": [], "node_id": node_id,
        "pipeline_id": tab})
    assert r.status_code == 200, r.text
    wait_for_runs()


def _step_writing(client, tab, output):
    """The id the canvas draws the step with now: a redraw replaces the one a
    dropped node had."""
    graph = client.get("/api/pipeline", params={"pipeline_id": tab}).json()
    return next(
        n["id"] for n in graph["nodes"]
        if n["type"] == "functionNode" and output in n["data"]["output_types"]
    )


def _saved(db, variable) -> dict[int, list[str]]:
    """``{subject: [sheet, ...]}``: the sheets the saved records were READ from.
    Each is loaded by the value its run recorded, and the two must agree."""
    out: dict[int, list[str]] = {1: [], 2: []}
    for value in sorted(_sheets_run(db, variable.__name__)):
        for subject in out:
            records = variable.load(subject=subject, **{"pandas.read_excel.sheet_name": value})
            for record in records if isinstance(records, list) else [records]:
                assert record.data["sheet"].iloc[0] == value
                out[subject].append(value)
    return {subject: sorted(set(sheets)) for subject, sheets in out.items()}


def _both(*sheets):
    return {1: sorted(sheets), 2: sorted(sheets)}


def test_each_step_reads_its_own_sheet(steps, populated_db):
    steps("fn_rom")
    steps("fn_demo")
    assert _saved(populated_db, RomSheet) == _both("ROM")
    assert _saved(populated_db, DemographicsSheet) == _both("Demographics")


def test_a_changed_value_is_the_one_read(steps, populated_db):
    """Both steps have run, so history holds an old value for each."""
    steps("fn_rom")
    steps("fn_demo")
    _declare("sheet_name_demographics", "Demographics_v2")
    steps("fn_demo")

    # The old run stays in history beside the new one.
    assert _saved(populated_db, DemographicsSheet) == _both("Demographics", "Demographics_v2")

    # The other step's Parameter did not change, so neither do its records.
    steps("fn_rom")
    assert _saved(populated_db, RomSheet) == _both("ROM")
    assert _sheets_run(populated_db, "RomSheet") == {"ROM"}


def test_a_list_of_values_reads_every_sheet_for_that_step_only(steps, populated_db):
    steps("fn_rom")
    _declare("sheet_name_demographics", "Demographics", "Demographics_UE")
    steps("fn_demo")
    assert _saved(populated_db, DemographicsSheet) == _both("Demographics", "Demographics_UE")
    assert _saved(populated_db, RomSheet) == _both("ROM")


def test_a_value_changed_to_a_list_after_running(steps, populated_db):
    steps("fn_rom")
    steps("fn_demo")
    _declare("sheet_name_demographics", "Demographics", "Demographics_UE")
    steps("fn_demo")
    assert _saved(populated_db, DemographicsSheet) == _both("Demographics", "Demographics_UE")
    assert _sheets_run(populated_db, "RomSheet") == {"ROM"}


def _step_below(client, node_id, source, tab):
    """source -> sheet_of -> <source>Seen, on *tab*; returns a runner that says
    which sheets it was called with."""
    seen: list[str] = []

    def sheet_of(table):
        # A one-cell table may reach the function as its value.
        seen.append(table if isinstance(table, str) else str(table["sheet"].iloc[0]))
        return seen[-1]

    registry._functions["sheet_of"] = sheet_of
    output = f"{source}Seen"
    type(output, (BaseVariable,), {})
    for nid, kind, label in (
        (node_id, "functionNode", "sheet_of"), (f"out_{node_id}", "variableNode", output)):
        r = client.put(f"/api/layout/{nid}", json={
            "x": 50, "y": 0, "node_type": kind, "label": label, "pipeline_id": tab})
        assert r.json()["ok"], r.text
    for i, edge in enumerate((
        {"source": _drawn(client, tab, source), "target": node_id, "target_handle": "in__table"},
        {"source": node_id, "target": f"out_{node_id}"},
    )):
        r = client.put(f"/api/edges/e{i}_{node_id}", json=edge)
        assert r.status_code == 200, r.text

    def run():
        seen.clear()
        _run(client, _step_writing(client, tab, output), tab, function="sheet_of")
        return sorted(seen)

    return run


def test_steps_below_use_only_the_current_value(steps, client):
    """plan-replaced-values-do-not-flow.md: was both values' records."""
    steps("fn_rom")
    steps("fn_demo")
    below_demo = _step_below(client, "fn_below", "DemographicsSheet", steps.tabs["fn_demo"])
    assert below_demo() == ["Demographics"] * 2

    _declare("sheet_name_demographics", "Demographics_v2")
    steps("fn_demo")
    assert below_demo() == ["Demographics_v2"] * 2

    _declare("sheet_name_demographics", "Demographics_v2", "Demographics_UE")
    steps("fn_demo")
    # v2 is up to date and skipped; the new value is what runs.
    assert below_demo() == ["Demographics_UE"] * 2


def test_the_step_below_a_changed_value_is_not_green_until_it_runs(steps, client):
    steps("fn_demo")
    tab = steps.tabs["fn_demo"]
    below = _step_below(client, "fn_below", "DemographicsSheet", tab)
    below()
    assert _state(client, tab, "sheet_of") == "green"
    _declare("sheet_name_demographics", "Demographics_v2")
    steps("fn_demo")
    assert _state(client, tab, "sheet_of") != "green"
    below()
    assert _state(client, tab, "sheet_of") == "green"


def _state(client, tab, label):
    graph = client.get("/api/pipeline", params={"pipeline_id": tab}).json()
    return next(n["data"]["run_state"] for n in graph["nodes"] if n["data"].get("label") == label)


def _sheets_run(db, output) -> set[str]:
    return {
        v["constants"]["sheet_name"]
        for v in db.list_pipeline_variants()
        if v["output_type"] == output
    }


def test_the_step_below_leaves_out_an_unticked_value(steps, client, populated_db):
    """Decision 1: unticking a value means it is not used in future runs."""
    from scistack_gui.stores import intent_store

    _declare("sheet_name_demographics", "Demographics", "Demographics_UE")
    steps("fn_demo")
    tab = steps.tabs["fn_demo"]
    below = _step_below(client, "fn_below", "DemographicsSheet", tab)
    intent_store.hide_parameter_values(
        populated_db, "sheet_name_demographics", ["Demographics"], tab)
    assert below() == ["Demographics_UE"] * 2
    assert _state(client, tab, "sheet_of") == "green"


def test_the_step_below_a_rewired_step_uses_the_new_parameters_records(steps, client):
    """Decision 2. Both Parameters stay declared, so only the wiring tells."""
    steps("fn_demo")
    tab = steps.tabs["fn_demo"]
    node = _step_writing(client, tab, "DemographicsSheet")
    edge = next(
        e for e in client.get("/api/pipeline", params={"pipeline_id": tab}).json()["edges"]
        if e["target"] == node and e.get("targetHandle") == "in__sheet_name")
    client.request("DELETE", f"/api/edges/{edge['id']}", json={
        "source": edge["source"], "target": node, "target_handle": "in__sheet_name"})
    _declare("another_sheet", "Other")
    r = client.put("/api/layout/pa_other", json={
        "x": 0, "y": 9, "node_type": "parameterNode", "label": "another_sheet", "pipeline_id": tab})
    assert r.json()["ok"], r.text
    r = client.put("/api/edges/rewired", json={
        "source": _drawn(client, tab, "another_sheet"), "target": node,
        "target_handle": "in__sheet_name"})
    assert r.status_code == 200, r.text
    steps("fn_demo")
    assert _step_below(client, "fn_below", "DemographicsSheet", tab)() == ["Other"] * 2
