"""
Plot instances on the canvas (plan ``.claude/plan-plot-canvas-display-text.md``,
stage 0 test 5 and stage 3).

One saved plot = one generated function, placed as many instances as needed.
Each instance is a node with its own name (``pathOutputNames``): the first
takes the function's bare name, copies take ``_2``, ``_3``, ... A copy (canvas
paste or Plot Studio's Duplicate) keeps the inputs; a re-save from one
instance updates that node only; opening an instance in Plot Studio shows the
shared look on the node's variable with the canvas's text read-only.
"""

from __future__ import annotations

import pytest

from scistack_gui.ids import ROOT_SCOPE
from scistack_gui.services import plot_instance_service as pi
from scistack_gui.services import saved_plot_service
from scistack_gui.stores import intent_store, pipeline_store
from tests.test_endpoint_node_service import _fn_node
from tests.test_plot_service import _pooled_spec


def _placed(db):
    pytest.importorskip("seaborn")
    reply = saved_plot_service.save(
        db, "RawSignal", "Raw gait", _pooled_spec(db), {}, add_to_pipeline=True
    )
    [placed] = reply["pipeline"]
    assert placed.get("error") is None, placed
    return reply["plot"]["plot_id"], placed["node_id"]


def _names(db, node_id):
    return (pipeline_store.get_node_config(db, node_id) or {}).get("pathOutputNames") or {}


def test_naming_rule():
    from scidb.model.figure_identity import default_output_name, next_instance_name

    assert default_output_name("plot_my_thing") == "my_thing"
    assert next_instance_name("my_thing", set()) == "my_thing"
    assert next_instance_name("my_thing", {"my_thing"}) == "my_thing_2"
    assert next_instance_name("my_thing_2", {"my_thing", "my_thing_2"}) == "my_thing_3"


def test_a_pasted_plot_node_is_a_new_instance(client_with_variable_file, populated_db):
    from scistack_gui.services.scope_service import paste_nodes

    _plot_id, node_id = _placed(populated_db)
    assert _names(populated_db, node_id) == {"filename": "raw_gait"}
    pasted = paste_nodes(ROOT_SCOPE, [node_id], ROOT_SCOPE, 400.0, 400.0)
    copy = pasted["node_id_map"][node_id]
    assert _names(populated_db, copy) == {"filename": "raw_gait_2"}
    # Same template: "{name}" gives each instance its own files.
    templates = pipeline_store.get_node_config(populated_db, copy)["pathOutputs"]
    assert "{name}" in templates["filename"]
    # The original keeps its name.
    assert _names(populated_db, node_id) == {"filename": "raw_gait"}


def test_duplicate_keeps_the_input_and_takes_the_next_name(client_with_variable_file, populated_db):
    _plot_id, node_id = _placed(populated_db)
    out = pi.duplicate_instance(populated_db, node_id, ROOT_SCOPE)
    assert out["names"] == {"filename": "raw_gait_2"}
    nodes, edges = _fn_node(populated_db, "plot_raw_gait")
    assert len(nodes) == 2
    into_copy = [e for e in edges if e["target"] == out["node_id"]]
    assert any(e.get("targetHandle") == "in__df" for e in into_copy)
    third = pi.duplicate_instance(populated_db, out["node_id"], ROOT_SCOPE)
    assert third["names"] == {"filename": "raw_gait_3"}


def test_resave_targets_the_node_it_was_opened_from(client_with_variable_file, populated_db):
    plot_id, first = _placed(populated_db)
    second = pi.duplicate_instance(populated_db, first, ROOT_SCOPE)["node_id"]
    # The user moves the second instance to its own level, then re-saves from it.
    cfg2 = pipeline_store.get_node_config(populated_db, second)
    before_first = pipeline_store.get_node_config(populated_db, first)
    reply = saved_plot_service.save(
        populated_db, "RawSignal", "Raw gait", _pooled_spec(populated_db), {},
        add_to_pipeline=True, current_plot_id=plot_id, node_id=second,
    )
    [placed] = reply["pipeline"]
    assert placed["node_id"] == second
    assert _names(populated_db, second) == cfg2["pathOutputNames"]
    after_first = pipeline_store.get_node_config(populated_db, first)
    assert after_first == before_first


def test_resave_with_several_instances_and_no_target_rewrites_only_the_block(
    client_with_variable_file, populated_db
):
    plot_id, first = _placed(populated_db)
    pi.duplicate_instance(populated_db, first, ROOT_SCOPE)
    reply = saved_plot_service.save(
        populated_db, "RawSignal", "Raw gait", _pooled_spec(populated_db), {},
        add_to_pipeline=True, current_plot_id=plot_id,
    )
    [placed] = reply["pipeline"]
    assert placed["placed"] is False and placed["instances"] == 2
    assert placed["action"] == "replaced"


def test_editing_a_template_keeps_the_name(client_with_variable_file, populated_db):
    _plot_id, node_id = _placed(populated_db)
    intent_store.set_pathoutput_inputs(populated_db, node_id, {"filename": "other/{name}.png"})
    assert _names(populated_db, node_id) == {"filename": "raw_gait"}


def test_a_run_target_carries_the_name(client_with_variable_file, populated_db):
    from scistack_gui.services.execution_service import _attach_pathoutput_inputs

    _plot_id, node_id = _placed(populated_db)
    [target] = _attach_pathoutput_inputs(
        populated_db, node_id, [{"bindings": {}, "constants": {}}], "plot_raw_gait"
    )
    assert target["bindings"]["filename"]["name"] == "raw_gait"


def test_open_instance_merges_the_canvas_text(client_with_variable_file, populated_db):
    _plot_id, node_id = _placed(populated_db)
    opened = pi.open_instance(
        populated_db, node_id, "plot_raw_gait", "RawSignal", {"title": "From the canvas"}
    )
    assert opened is not None
    assert opened["spec"]["style"]["title"] == "From the canvas"
    assert opened["read_only"] == ["title"]
    assert opened["names"] == {"filename": "raw_gait"}
    # A hand-written function is no instance of a saved plot.
    assert pi.open_instance(populated_db, node_id, "plot_handwritten", "RawSignal", {}) is None
