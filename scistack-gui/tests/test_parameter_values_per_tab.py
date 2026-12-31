"""One Parameter, its own value in each tab (docs/claude/parameter-values-per-tab.md).

The rule is ``domain.parameter_values``; the edits are
``services.parameter_service.edit_in_tab``. The user's case: one ``sheet_name``,
"ROM" in one tab and "MMT" in another.
"""

from __future__ import annotations

import json

import pytest
from scidb import BaseVariable, Parameter

from scistack_gui.domain.parameter_values import Choice, ParameterValues
from scistack_gui.domain.tabs import within_tab
from scistack_gui.project import registry
from scistack_gui.api.handlers import CHANGE_HEADER
from scistack_gui.runtime.db import get_db
from scistack_gui.services.execution_service import derive_fn_targets, derive_target_for_node
from tests.test_read_excel_parameters import (  # noqa: F401 (steps is a fixture)
    RomSheet, _both, _declare, _drawn, _read_excel_step, _run, _saved, _state, _step_writing, steps,
)
from tests.test_submodule_tabs import _edge, _ok, _place, _use


# ---------------------------------------------------------------------------
# The rule
# ---------------------------------------------------------------------------


def _in(tab, values, **chosen):
    choices = {t: c if isinstance(c, Choice) else Choice(tuple(c)) for t, c in chosen.items()}
    return ParameterValues({"p": Parameter(*values)}, {"p": choices} if choices else {}, tab)


@pytest.mark.parametrize("values, chosen, tab, expected", [
    (["ROM"], {}, "a", ["ROM"]),
    (["ROM", "MMT"], {}, "a", ["ROM", "MMT"]),
    (["ROM", "MMT"], {}, None, ["ROM", "MMT"]),
    (["ROM", "MMT"], {"a": ["MMT"]}, "a", ["MMT"]),
    (["ROM", "MMT"], {"a": ["MMT"]}, "b", []),
    (["ROM", "MMT"], {"a": ["MMT"]}, None, ["MMT"]),
    (["ROM", "MMT"], {"a": ["MMT"], "b": ["ROM"]}, None, []),
    (["ROM", "MMT"], {"a": ["MMT", "ROM"]}, "a", ["ROM", "MMT"]),
    (["ROM"], {"a": ["ROM"]}, "b", ["ROM"]),
    (["ROM"], {"a": []}, "a", []),
    (["ROM"], {"a": ["gone"]}, "a", ["ROM"]),
    (["ROM"], {"a": ["gone"], "b": ["ROM"]}, "a", []),
    (["ROM", "MMT"], {"a": ["gone"], "b": ["ROM"]}, "a", []),
    ([6, 7], {"a": [6.0]}, "a", [6]),
    ([], {"a": ["x"]}, "a", []),
])
def test_the_rule(values, chosen, tab, expected):
    here = _in(tab, values, **chosen)
    assert here.values("p") == expected
    assert (here.problem("p") is None) == bool(expected)


def test_the_messages_say_what_to_do():
    assert "no value in this tab yet" in _in("b", ["ROM", "MMT"], a=["MMT"]).problem("p")
    assert "'gone', which is no longer declared" in _in("a", ["ROM"], a=["gone"], b=["ROM"]).problem("p")
    assert "no tab was named" in _in(None, ["ROM", "MMT"], a=["MMT"], b=["ROM"]).problem("p")


# ---------------------------------------------------------------------------
# One sheet_name, two tabs
# ---------------------------------------------------------------------------


class ASheet(BaseVariable):
    pass


class BSheet(BaseVariable):
    pass


@pytest.fixture
def tabs(client_with_variable_file, tmp_path, monkeypatch):
    """Tabs A and B, each reading ``sheet_name`` into its own variable, with
    "ROM" typed in A. The Parameter is declared in a real source file."""
    from tests.test_read_excel_parameters import FakeWorkbook

    client = client_with_variable_file
    monkeypatch.setattr("pandas.io.excel._base.ExcelFile", FakeWorkbook)
    for subject in (1, 2):
        (tmp_path / f"{subject}.xlsx").touch()
    # In the file, not only registered: every edit reads the file again.
    with registry._module_path.open("a") as source:
        source.write(f'workbook = PathInput("{{subject}}.xlsx", root_folder={str(tmp_path)!r}, name="workbook")\n')
    r = client.post("/api/parameters", json={"name": "sheet_name", "values": []})
    assert r.status_code == 200 and r.json()["ok"], r.text

    out = Tabs(client)
    out.a, out.b = out.new("A"), out.new("B")
    _read_excel_step(client, "fn_a", "sheet_name", "ASheet", out.a)
    _read_excel_step(client, "fn_b", "sheet_name", "BSheet", out.b)
    out.edit(out.a, "add", "ROM")
    return out


class Tabs:
    writes = {"a": "ASheet", "b": "BSheet"}

    def __init__(self, client):
        self.client = client

    def new(self, name):
        return self.client.post("/api/hypotheses", json={"name": name}).json()["pipeline_id"]

    def edit(self, tab, action, *values, **more):
        r = self.client.put("/api/parameters/sheet_name", json={
            "name": "sheet_name", "action": action, "values": list(values), "pipeline_id": tab, **more})
        assert r.status_code == 200, r.text
        return r.json()

    def step(self, which):
        return _step_writing(self.client, getattr(self, which), self.writes[which])

    def runs_with(self, which):
        with within_tab(getattr(self, which)):
            return [t["constants"]["sheet_name"] for t in derive_target_for_node(get_db(), self.step(which))]

    def run(self, which):
        _run(self.client, self.step(which), getattr(self, which))

    def data(self, tab):
        graph = self.client.get("/api/pipeline", params={"pipeline_id": tab}).json()
        return next(n["data"] for n in graph["nodes"] if n["data"].get("label") == "sheet_name")

    def rows(self, tab):
        return {v["value"]: (v["checked"], v["used_in"]) for v in self.data(tab)["values"]}

    def cannot_run(self, which):
        with within_tab(getattr(self, which)):
            node = self.step(which)
        r = self.client.post("/api/data-view", headers={"X-SciStack-Tab": getattr(self, which)}, json={
            "part": "step", "function_name": "pandas.read_excel", "node_id": node})
        assert r.status_code == 200, r.text
        return r.json()["cannot_run"]

    @property
    def declared(self):
        return list(registry.get_parameters_registry()["sheet_name"].values)


def test_each_tab_reads_its_own_sheet(tabs, populated_db):
    """The user's case, run and saved."""
    assert tabs.runs_with("b") == ["ROM"], "one value, so every tab shares it"
    said = tabs.edit(tabs.b, "add", "MMT")
    assert said["note"] == "This tab now uses only MMT. Tick ROM to use both."
    assert (tabs.runs_with("a"), tabs.runs_with("b")) == (["ROM"], ["MMT"])
    assert tabs.declared == ["ROM", "MMT"]
    assert tabs.rows(tabs.a) == {"ROM": (True, []), "MMT": (False, ["B"])}
    assert tabs.rows(tabs.b) == {"MMT": (True, []), "ROM": (False, ["A"])}

    tabs.run("a")
    tabs.run("b")
    assert _saved(populated_db, ASheet) == _both("ROM")
    assert _saved(populated_db, BSheet) == _both("MMT")
    for tab in (tabs.a, tabs.b):
        assert _state(tabs.client, tab, "pandas.read_excel") == "green"


def test_the_tabs_value_reaches_an_argument_named_differently(tabs):
    """``gaitrite_config`` feeding ``gaitRiteConfig`` (cleanup-audit F20): what a
    tab chose is kept under the Parameter's name, a run's under the argument's."""
    client, name = tabs.client, "my_sheets"
    type("CSheet", (BaseVariable,), {})
    r = client.post("/api/parameters", json={"name": name, "values": ["ROM", "MMT"]})
    assert r.status_code == 200 and r.json()["ok"], r.text
    _read_excel_step(client, "fn_c", name, "CSheet", tabs.a)
    r = client.put(f"/api/parameters/{name}", json={
        "name": name, "action": "untick", "values": ["ROM"], "pipeline_id": tabs.a})
    assert r.status_code == 200 and r.json()["ok"], r.text
    with within_tab(tabs.a):
        targets = derive_target_for_node(get_db(), _step_writing(client, tabs.a, "CSheet"))
    assert [t["constants"]["sheet_name"] for t in targets] == ["MMT"]


def test_two_values_in_one_tab_run_both_there_only(tabs, populated_db):
    tabs.edit(tabs.b, "add", "MMT")
    assert "note" not in tabs.edit(tabs.b, "add", "GRIP"), "this tab chose, so a second value joins"
    assert (tabs.runs_with("a"), tabs.runs_with("b")) == (["ROM"], ["MMT", "GRIP"])
    tabs.edit(tabs.b, "tick", "ROM")
    assert tabs.runs_with("b") == ["ROM", "MMT", "GRIP"]
    tabs.edit(tabs.b, "untick", "MMT", "GRIP")
    assert tabs.runs_with("b") == ["ROM"]
    assert tabs.declared == ["ROM", "MMT", "GRIP"], "ticks never touch the declaration"


def test_a_tab_that_only_shared_keeps_what_it_had(tabs):
    """B never chose. A adds a value: B stays on ROM, and typing in B still
    replaces, because ROM was never B's own choice."""
    tabs.edit(tabs.a, "add", "MMT")
    assert (tabs.runs_with("a"), tabs.runs_with("b")) == (["ROM", "MMT"], ["ROM"])
    assert "only GRIP" in tabs.edit(tabs.b, "add", "GRIP")["note"]
    assert tabs.runs_with("b") == ["GRIP"]


def test_a_new_tab_must_choose_and_the_step_view_says_so(tabs):
    tabs.edit(tabs.b, "add", "MMT")
    tabs.c, tabs.writes = tabs.new("C"), {**tabs.writes, "c": "CSheet"}
    type("CSheet", (BaseVariable,), {})
    _read_excel_step(tabs.client, "fn_c", "sheet_name", "CSheet", tabs.c)
    assert "'sheet_name' has no value in this tab yet" in tabs.cannot_run("c")
    assert "no value in this tab yet" in tabs.data(tabs.c)["problem"]
    assert tabs.cannot_run("a") is None
    tabs.edit(tabs.c, "tick", "MMT")
    assert tabs.cannot_run("c") is None
    assert tabs.runs_with("c") == ["MMT"]


def test_removing_a_value(tabs):
    tabs.edit(tabs.b, "add", "MMT")
    tabs.edit(tabs.b, "tick", "ROM")
    tabs.edit(tabs.b, "remove", "ROM")
    assert (tabs.runs_with("a"), tabs.runs_with("b")) == (["ROM"], ["MMT"])
    assert tabs.declared == ["ROM", "MMT"], "tab A still uses it"
    tabs.edit(tabs.b, "remove", "MMT")
    assert tabs.declared == ["ROM"], "nobody uses it"
    assert tabs.runs_with("a") == ["ROM"]
    assert "no value in this tab" in tabs.cannot_run("b"), "emptied here, not refilled from A"


def test_editing_a_value_changes_it_in_every_tab_using_it(tabs):
    tabs.edit(tabs.b, "add", "MMT")
    tabs.edit(tabs.b, "tick", "ROM")
    assert tabs.edit(tabs.a, "edit", "ROM_v2", old="ROM")["ok"]
    assert tabs.declared == ["ROM_v2", "MMT"]
    assert (tabs.runs_with("a"), tabs.runs_with("b")) == (["ROM_v2"], ["ROM_v2", "MMT"])


def test_a_range_replaces_this_tabs_values_only(tabs):
    tabs.edit(tabs.b, "replace", 0, 1, 2, group={"kind": "range", "spec": {"start": 0, "step": 1, "end": 2}})
    assert (tabs.runs_with("a"), tabs.runs_with("b")) == (["ROM"], [0, 1, 2])
    tabs.edit(tabs.b, "replace", 5)
    assert tabs.declared == ["ROM", 5], "the old range is used nowhere"


def test_a_value_gone_from_the_file_is_named(tabs):
    tabs.edit(tabs.b, "add", "MMT")
    _declare("sheet_name", "ROM")
    assert tabs.runs_with("a") == ["ROM"]
    assert "'MMT', which is no longer declared" in tabs.cannot_run("b")
    assert tabs.data(tabs.b)["missing"] == ["MMT"]


def test_undo_takes_back_the_choice_and_the_file(tabs):
    r = tabs.client.put("/api/parameters/sheet_name", headers={CHANGE_HEADER: json.dumps({"id": "c1", "label": None})},
                        json={"name": "sheet_name", "action": "add", "values": ["MMT"], "pipeline_id": tabs.b})
    assert r.json()["ok"], r.text
    assert tabs.runs_with("b") == ["MMT"]
    assert _ok(tabs.client.post("/api/history/undo", json={"change_id": "c1"})).json()["status"] == "ok"
    assert (tabs.declared, tabs.runs_with("a"), tabs.runs_with("b")) == (["ROM"], ["ROM"], ["ROM"])


def test_a_duplicated_tab_starts_with_the_same_values_then_goes_its_own_way(tabs):
    from scistack_gui.services.scope_service import duplicate_hypothesis

    tabs.edit(tabs.b, "add", "MMT")
    copy = duplicate_hypothesis(tabs.b, "copy")["pipeline_id"]
    assert tabs.rows(copy)["MMT"][0] and not tabs.rows(copy)["ROM"][0]
    tabs.edit(copy, "add", "GRIP")
    assert tabs.runs_with("b") == ["MMT"]


def test_an_exported_tab_keeps_its_values(tabs):
    from scistack_gui.services.portability_service import export_pipeline, import_pipeline_document
    from scistack_gui.stores import intent_store

    tabs.edit(tabs.b, "add", "MMT")
    document = export_pipeline(get_db(), tabs.b)
    assert document["parameter_choices"] == {tabs.b: {"sheet_name": ["MMT"]}}
    # The canvas changed since, so the import makes a new tab.
    _place(tabs.client, "v_more", "variableNode", "RomSheet", tabs.b)
    tabs.edit(tabs.b, "tick", "ROM")
    new = import_pipeline_document(get_db(), document)["pipeline_id"]
    assert new != tabs.b
    assert intent_store.parameter_choices(get_db())["sheet_name"][new].values == ("MMT",)
    assert tabs.runs_with("b") == ["ROM", "MMT"], "the tab here is untouched"


def test_a_submodule_uses_the_values_of_the_tab_it_is_run_from(tabs):
    client = tabs.client
    inside = client.post("/api/pipelines", json={"name": "inside"}).json()["pipeline_id"]
    type("InsideSheet", (BaseVariable,), {})
    _place(client, "p_sheet", "inputPortNode", "sheet", inside)
    _place(client, "p_io", "inputPortNode", "io", inside)
    _place(client, "fn_in", "functionNode", "pandas.read_excel", inside)
    _place(client, "out_in", "variableNode", "InsideSheet", inside)
    _ok(_edge(client, "s1", "p_sheet", "fn_in", target_handle="in__sheet_name"))
    _ok(_edge(client, "s2", "p_io", "fn_in", target_handle="in__io"))
    _ok(_edge(client, "s3", "fn_in", "out_in"))
    for i, tab in enumerate((tabs.a, tabs.b)):
        use = _use(client, tab, inside)
        _ok(_edge(client, f"u{i}s", _drawn(client, tab, "sheet_name"), use, target_handle="in__sheet"))
        _ok(_edge(client, f"u{i}w", _drawn(client, tab, "workbook"), use, target_handle="in__io"))
    tabs.edit(tabs.b, "add", "MMT")
    for tab, sheet in ((tabs.a, "ROM"), (tabs.b, "MMT")):
        with within_tab(tab):
            got = derive_target_for_node(get_db(), "fn_in")
        assert [t["constants"]["sheet_name"] for t in got] == [sheet]


def test_a_run_naming_no_step_uses_each_steps_own_tab(tabs):
    tabs.edit(tabs.b, "add", "MMT")
    got = {(t["output_type"], t["constants"]["sheet_name"])
           for t in derive_fn_targets(get_db(), "pandas.read_excel")}
    assert got == {("ASheet", "ROM"), ("BSheet", "MMT")}


def test_a_matlab_command_holds_this_tabs_value(tabs):
    from scistack_gui.services.matlab_command_service import generate_matlab_command

    tabs.edit(tabs.b, "add", "MMT")
    with within_tab(tabs.b):
        command = generate_matlab_command(
            "pandas.read_excel", get_db(), {"node_id": tabs.step("b"), "run_id": "r"})["command"]
    # The canvas facts above the call list the other tab's value as unused.
    call = command[command.index("scidb.for_each("):].split(";", 1)[0]
    assert "MMT" in call and "ROM" not in call


# ---------------------------------------------------------------------------
# Moving from sheet_name_ROM, sheet_name_MMT... to one sheet_name
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("steps", ["two tabs"], indirect=True)
def test_a_step_moved_to_a_parameter_with_the_same_value_stays_up_to_date(steps, client, populated_db):  # noqa: F811
    """Stage 1: ``sheet_name_ROM`` becomes ``sheet_name``. Nothing runs again."""
    steps("fn_rom")
    tab = steps.tabs["fn_rom"]
    assert _state(client, tab, "pandas.read_excel") == "green"
    before = {r.record_id for s in (1, 2) for r in [RomSheet.load(subject=s)]}

    _declare("sheet_name", "ROM")
    node = _step_writing(client, tab, "RomSheet")
    edge = next(e for e in client.get("/api/pipeline", params={"pipeline_id": tab}).json()["edges"]
                if e.get("targetHandle") == "in__sheet_name")
    client.request("DELETE", f"/api/edges/{edge['id']}", json={
        "source": edge["source"], "target": edge["target"], "target_handle": "in__sheet_name", "pipeline_id": tab})
    client.put("/api/layout/pa_new", json={
        "x": 1, "y": 1, "node_type": "parameterNode", "label": "sheet_name", "pipeline_id": tab})
    client.put("/api/edges/e_new", json={
        "source": _drawn(client, tab, "sheet_name"), "target": node, "target_handle": "in__sheet_name"})

    assert _state(client, tab, "pandas.read_excel") == "green"
    _run(client, _step_writing(client, tab, "RomSheet"), tab)
    assert _state(client, tab, "pandas.read_excel") == "green"
    assert {r.record_id for s in (1, 2) for r in [RomSheet.load(subject=s)]} == before, "skipped, not saved again"
