"""A derived-key filter on one input of a function node ("Keep only cohort =
young"), stored in that input's ``columnSelections`` entry
(docs/claude/derived-key-input-filters.md): every route that runs or writes the
step reads that one entry, and only that entry."""

from __future__ import annotations

import pytest
from conftest import FilteredSignal, RawSignal, bandpass_filter, node_id_for_wiring
from scidb import AcrossVariants, BaseVariable, Keep, for_each, set_derived_key

from scistack_gui.domain import column_selection as cs
from scistack_gui.domain.edge_resolver import variable_binding
from scistack_gui.domain.graph_builder import mark_unused_intent, wiring_id
from scistack_gui.services.adoption import recorded_node_settings
from scistack_gui.services.code_export_service import _matlab_literal, _py_literal
from scistack_gui.services.execution_service import (
    build_run_inputs,
    derive_fn_targets,
    derive_target_for_node,
    describe_run_inputs,
    variable_inputs_view,
)
from scistack_gui.services.matlab_command_format import _variable_input_items
from scistack_gui.stores import pipeline_store

YOUNG = {"cohort": "young"}


class KeptSignal(BaseVariable):
    pass


@pytest.fixture
def keyed(populated_db):
    set_derived_key("cohort", {"1": "young", "2": "old"}, source="subject", db=populated_db)
    return populated_db


def _state(db, node_id, selection):
    pipeline_store.update_node_config(db, node_id, {"columnSelections": {"signal": selection} if selection else {}})


@pytest.mark.parametrize(("stored", "py", "matlab"), [
    ({"keep": YOUNG},
     "Keep(RawSignal, cohort='young')", 'scidb.Keep(RawSignal(), "cohort", "young")'),
    ({"columns": ["a"], "keep": YOUNG},
     "Keep(RawSignal['a'], cohort='young')", 'scidb.Keep(RawSignal("a"), "cohort", "young")'),
    ({"columns": ["a"], "iterate": True, "keep": {"Key 2": 'x"y', **YOUNG}},
     "Keep(RawSignal.for_columns(['a']), cohort='young', **{'Key 2': 'x\"y'})",
     'scidb.Keep(RawSignal().for_columns("a"), "Key 2", "x""y", "cohort", "young")'),
])
def test_every_route_carries_the_filter_the_node_states(keyed, bp_node_id, stored, py, matlab):
    _state(keyed, bp_node_id, stored)
    for targets in (derive_target_for_node(keyed, bp_node_id), derive_fn_targets(keyed, "bandpass_filter")):
        assert targets
        spec = build_run_inputs(targets[0], "bandpass_filter", keyed, bp_node_id)["signal"]
        assert isinstance(spec, Keep) and spec.keys == dict(sorted(stored["keep"].items()))
        assert _py_literal(spec) == py
        exported = _matlab_literal(spec)
        command = dict(_variable_input_items(variable_inputs_view(targets, "bandpass_filter")))["signal"]
        assert command.replace("(\"a\")", "([\"a\"])").replace("([\"a\"])", "(\"a\")") == matlab
        assert exported.replace("([\"a\"])", "(\"a\")").replace("'a'", '"a"') == matlab


def test_pooling_goes_around_the_filter(populated_db):
    binding = {**variable_binding(["RawSignal"], keep=YOUNG), "pool_variants": True}
    target = {"constants": {}, "bindings": {"signal": binding}}
    command = dict(_variable_input_items(variable_inputs_view([target])))["signal"]
    assert command == 'scidb.AcrossVariants(scidb.Keep(RawSignal(), "cohort", "young"))'
    assert isinstance(build_run_inputs(target, "bandpass_filter")["signal"], AcrossVariants)
    assert cs.from_binding(binding) == {"columns": [], "iterate": False, "keep": YOUNG}


def _run_node(db, node_id):
    target = derive_target_for_node(db, node_id)[0]
    inputs = build_run_inputs(target, "bandpass_filter", db, node_id)
    table = for_each(bandpass_filter, inputs, [FilteredSignal], subject=[], session=[], skip_computed=False)
    return inputs, len(table)


def test_a_removed_filter_does_not_come_back_from_the_last_run(keyed, bp_node_id):
    _state(keyed, bp_node_id, {"keep": YOUNG})
    inputs, calls = _run_node(keyed, bp_node_id)
    assert calls == 2, "subject 1's two sessions"
    assert "RawSignal (whole variable) keeping cohort = young" in describe_run_inputs(inputs, "bandpass_filter")

    _state(keyed, bp_node_id, None)
    inputs, calls = _run_node(keyed, bp_node_id)
    assert not isinstance(inputs["signal"], Keep) and calls == 4


def test_adoption_puts_a_scripts_filter_on_the_node(keyed):
    """Its setting is the key and value; what the key was DEFINED as stays with the run."""
    def smooth(signal):
        return signal

    for_each(smooth, {"signal": Keep(RawSignal, **YOUNG)}, [KeptSignal], subject=[], session=[])
    (row,) = [v for v in keyed.list_pipeline_variants(include_history=False) if v["function_name"] == "smooth"]
    assert row["selectors"]["signal"]["keep_definitions"]["cohort"]["source"] == "subject"
    node = node_id_for_wiring(keyed, "smooth", wiring_id("smooth", {"signal": "RawSignal"}, {"KeptSignal"}, {}))
    settings = recorded_node_settings(keyed, {node: "smooth"})
    assert settings[node]["columnSelections"] == {"signal": {"columns": [], "iterate": False, "keep": YOUNG}}


def test_a_filter_the_last_run_did_not_use_is_marked():
    node = {"id": "n", "type": "functionNode",
            "data": {"label": "f", "columnSelections": {"signal": {"columns": [], "iterate": False, "keep": YOUNG}}}}
    definitions = {"cohort": {"source": "subject", "levels": {"1": "young"}}}

    def marked(recorded):
        n = {**node, "data": dict(node["data"])}
        mark_unused_intent([n], {"f": {"origin": "gui", "selectors": {"signal": recorded}}})
        return "unusedIntent" in n["data"]

    assert not marked({"columns": [], "iterate": False, "keep": YOUNG, "keep_definitions": definitions})
    assert marked({"columns": [], "iterate": False, "keep": {"cohort": "old"}})
    assert marked(None)


def _marks(selections, by_output, output, origin="gui"):
    entries = {v: {"run_id": v, "timestamp": i, "origin": origin, "selectors": {"signal": sel} if sel else {}}
               for i, (v, sel) in enumerate(by_output.items())}
    node = {"id": "n", "type": "functionNode",
            "data": {"label": "f", "columnSelections": selections, "output_types": [output]}}
    newest = list(entries.values())[-1]
    mark_unused_intent([node], {"f": {**newest, "by_output": entries}})
    return node["data"].get("unusedIntent", {})


def test_a_removed_filter_is_marked_until_the_step_runs_again():
    ipsi = {"columns": [], "iterate": False, "keep": YOUNG}
    mark = _marks({}, {"A": ipsi}, "A")["signal"]
    assert mark["stated"] is None and mark["recorded"]["keep"] == YOUNG
    assert _marks({}, {"A": None}, "A") == {}
    assert _marks({}, {"A": {"columns": ["a"], "iterate": False}}, "A") == {}, "a column pick is not a filter"


def test_two_steps_of_one_function_do_not_judge_each_other():
    young, old = ({"columns": [], "iterate": False, "keep": {"cohort": v}} for v in ("young", "old"))
    runs = {"A": young, "B": old, "C": None}
    assert _marks({"signal": young}, runs, "A") == {}
    assert _marks({"signal": old}, runs, "B") == {}
    assert _marks({}, runs, "C") == {}
    assert _marks({"signal": old}, runs, "A")["signal"]["reason"] == "changed_since"
    assert _marks({"signal": old}, runs, "D")["signal"]["reason"] == "never_run"


def test_the_canvas_marks_it_and_the_preview_filters(client, keyed, bp_node_id):
    def node():
        nodes = client.get("/api/pipeline").json()["nodes"]
        return next(n["data"] for n in nodes if n["type"] == "functionNode" and n["data"]["label"] == "bandpass_filter")

    client.get("/api/pipeline")
    assert "unusedIntent" not in node()
    for_each(bandpass_filter, {"signal": Keep(RawSignal, **YOUNG), "low_hz": 20}, [FilteredSignal],
             subject=[], session=[])
    assert node()["unusedIntent"]["signal"]["stated"] is None

    body = client.post("/api/variables/preview", json={"variable": "RawSignal", "keep": YOUNG}).json()
    assert body["ok"] and body["n_records"] == 2 and "Kept only cohort = young" in body["note"]
    body = client.post("/api/variables/preview", json={"variable": "RawSignal", "keep": {"cohort": "x"}}).json()
    assert not body["ok"] and "Its values: young, old" in body["error"]


def test_only_a_changed_filter_refreshes_the_canvas(keyed, bp_node_id, monkeypatch):
    from scistack_gui.services import layout_service

    asked = []
    monkeypatch.setattr(layout_service, "_notify_dag_updated", asked.append)

    def save(selection):
        asked.clear()
        layout_service.put_node_config(keyed, bp_node_id, {"columnSelections": {"signal": selection} if selection else {}})
        return len(asked)

    assert save({"columns": ["a"], "iterate": False}) == 0
    assert save({"columns": ["a"], "iterate": False, "keep": YOUNG}) == 1
    assert save({"columns": ["a", "b"], "iterate": False, "keep": YOUNG}) == 0
    assert save(None) == 1
