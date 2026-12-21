"""The colour rule (user's rule 2026-12-21, .claude/plan-gui-state-one-owner.md):
a colour says whether the data is up to date, whichever canvas asks.

* function: its own runs (the step verdict), or red if a variable it reads is;
* variable: the steps that MADE its data; made by none, green once it has data;
* wiring: a chip, never a colour.
"""

import logging

import numpy as np
import pytest
from scidb import for_each

from conftest import FilteredSignal, RawSignal, bandpass_filter
from scistack_gui.project import registry
from scistack_gui.services import layout_service
from scistack_gui.services.pipeline_service import get_pipeline_graph
from scistack_gui.stores import layout as layout_store
from scistack_gui.stores import pipeline_store as ps

WHERE = {"subject": [1, 2], "session": ["pre", "post"]}


def ncr_unrun(x):
    return x


def ncr_below(x):
    return x


@pytest.fixture
def project(populated_db, monkeypatch):
    monkeypatch.setitem(registry._functions, "bandpass_filter", bandpass_filter)
    monkeypatch.setitem(registry._functions, "ncr_unrun", ncr_unrun)
    get_pipeline_graph(populated_db)  # stores the recorded nodes
    return populated_db


def _nodes(db, tab="main"):
    return {n["data"]["label"]: n for n in get_pipeline_graph(db, tab)["nodes"]}


def _colours(db, tab="main"):
    return {k: n["data"].get("run_state") for k, n in _nodes(db, tab).items()
            if n["type"] in ("functionNode", "variableNode")}


ALL_GREEN = {"RawSignal": "green", "bandpass_filter": "green", "FilteredSignal": "green"}


def test_up_to_date_is_green(project):
    assert _colours(project) == ALL_GREEN


def test_a_failed_rerun_is_red_like_its_chip(project, monkeypatch):
    """Until 2d the older records kept it green under a ✕ chip."""
    def bandpass_filter(signal, low_hz):
        raise ValueError("boom")

    try:
        for_each(bandpass_filter, inputs={"signal": RawSignal, "low_hz": 20},
                 outputs=[FilteredSignal], **WHERE)
    except Exception:
        pass
    node = _nodes(project)["bandpass_filter"]["data"]
    assert node["verdict"]["needs_running"] and node["run_state"] == "red"
    assert _colours(project)["FilteredSignal"] == "red"


def test_a_hand_save_over_one_output_is_red_like_its_chip(project):
    FilteredSignal.save(np.zeros(10), subject=1, session="pre")
    node = _nodes(project)["bandpass_filter"]["data"]
    assert (node["run_state"] == "red") == node["verdict"]["needs_running"] == True  # noqa: E712


def test_a_step_whose_code_is_not_found_keeps_its_colour(project, monkeypatch):
    """Code nobody can read has not changed the data."""
    monkeypatch.delitem(registry._functions, "bandpass_filter")
    assert _colours(project) == ALL_GREEN


def test_an_unconnected_input_is_a_chip_not_a_colour(project):
    graph = get_pipeline_graph(project)
    line = next(e for e in graph["edges"] if e.get("targetHandle") == "in__signal")
    layout_service.delete_edge(project, line["id"], line["source"], line["target"],
                               None, "in__signal")
    nodes = _nodes(project)
    assert nodes["bandpass_filter"]["data"]["verdict"]["chip"] == "✂ input not connected"
    assert _colours(project) == ALL_GREEN


def test_a_never_run_step_does_not_redden_data_another_step_made(project):
    ps.write_manual_node(project, "fn__ncr_unrun__aaaaaa", "functionNode", "ncr_unrun", "main")
    ps.write_manual_edge(project, {"id": "manual__x", "source": "fn__ncr_unrun__aaaaaa",
                                   "target": "var__FilteredSignal"})
    assert _colours(project) == {**ALL_GREEN, "ncr_unrun": "red"}


@pytest.mark.parametrize("stale", [False, True])
def test_a_variable_has_one_colour_on_every_tab(project, stale):
    """The report: Demographics made on "MMT", and drawn with nothing feeding
    it on "Bioimpedance SMMI"."""
    if stale:
        RawSignal.save(np.zeros(10), subject=1, session="pre")
    tab = ps.create_hypothesis(project, "other")
    placed = f"var__FilteredSignal::{tab}"
    ps.write_manual_node(project, placed, "variableNode", "FilteredSignal", tab)
    layout_store.write_node_position(placed, 0, 0, tab)
    want = "red" if stale else "green"
    assert _colours(project, tab) == {"FilteredSignal": want}
    assert _colours(project)["FilteredSignal"] == want


def test_the_log_says_why_a_node_is_not_green(project, caplog):
    RawSignal.save(np.zeros(10), subject=1, session="pre")
    with caplog.at_level(logging.INFO, logger="scistack_gui.services.graph_service"):
        get_pipeline_graph(project)
    lines = [r.getMessage() for r in caplog.records if " is red: " in r.getMessage()]
    assert len(lines) == 1 and "(bandpass_filter) is red: its own runs red" in lines[0]


def test_a_step_below_a_new_parameter_value_is_red_until_it_runs(project, monkeypatch):
    """Adding low_hz=30 gives FilteredSignal a second version; what read only
    the first is not up to date (the gap CI found in v0.4.71)."""
    from scidb import BaseVariable

    class NcrBelow(BaseVariable):
        pass

    monkeypatch.setitem(registry._functions, "ncr_below", ncr_below)
    ncr = {"inputs": {"x": FilteredSignal}, "outputs": [NcrBelow], **WHERE}
    for_each(ncr_below, **ncr)
    assert _colours(project)["ncr_below"] == "green"
    for_each(bandpass_filter, inputs={"signal": RawSignal, "low_hz": 30},
             outputs=[FilteredSignal], **WHERE)
    assert _colours(project)["ncr_below"] == "red"
    for_each(ncr_below, **ncr)
    assert _colours(project)["ncr_below"] == "green"
