"""A canvas build asks scidb only about the steps that canvas needs
(.claude/plan-get-pipeline-pileup.md, 3a).

Until 2026-12-21 every build checked every step in the project (29 call sites,
9-29 s) and threw away the ones on other canvases. The rule that must hold
whatever is skipped: each canvas draws the colours a full check gives.

    RawSignal -> bandpass_filter -> FilteredSignal -> stc_summarize -> StcSummary
    RawSignal -> stc_unrelated -> StcUnrelated
"""

import logging
from dataclasses import replace

import numpy as np
import pytest

from conftest import FilteredSignal, RawSignal, bandpass_filter
from scidb import BaseVariable, for_each
from scistack_gui.domain.run_state import with_upstream
from scistack_gui.project import registry
from scistack_gui.services import graph_service
from scistack_gui.services.pipeline_service import get_pipeline_graph
from scistack_gui.stores import layout as layout_store
from scistack_gui.stores import pipeline_store as ps


class StcSummary(BaseVariable):
    pass


class StcUnrelated(BaseVariable):
    pass


def stc_summarize(filtered):
    return np.asarray(filtered, dtype=float) + 1.0


def stc_unrelated(signal):
    return np.asarray(signal, dtype=float) + 2.0


ALL_STEPS = {"bandpass_filter", "stc_summarize", "stc_unrelated"}


@pytest.fixture
def project(populated_db, monkeypatch):
    for fn in (bandpass_filter, stc_summarize, stc_unrelated):
        monkeypatch.setitem(registry._functions, fn.__name__, fn)
    where = {"subject": [1, 2], "session": ["pre", "post"]}
    for_each(stc_summarize, inputs={"filtered": FilteredSignal}, outputs=[StcSummary], **where)
    for_each(stc_unrelated, inputs={"signal": RawSignal}, outputs=[StcUnrelated], **where)
    get_pipeline_graph(populated_db, "main")  # stores the history nodes
    return populated_db


@pytest.fixture
def asked(monkeypatch):
    """The function names each build judged, newest build last."""
    from scistack_gui.services import step_status_service

    calls = []
    real = step_status_service.attach_step_verdicts

    def spy(db, nodes, *args, **kwargs):
        calls.append({n["data"]["label"] for n in nodes})
        return real(db, nodes, *args, **kwargs)

    monkeypatch.setattr(step_status_service, "attach_step_verdicts", spy)
    return calls


def _fn_id(db, name):
    graph = get_pipeline_graph(db, "main", run_states=False)
    return next(
        n["id"] for n in graph["nodes"]
        if n["type"] == "functionNode" and n["data"]["label"] == name
    )


def _canvas(db, name, *node_ids):
    """A new hypothesis canvas holding *node_ids* (moved there from main)."""
    pid = ps.create_hypothesis(db, name)
    for i, nid in enumerate(node_ids):
        layout_store.write_node_position(nid, i * 100, 0, pid)
    return pid


def _states(graph):
    return {n["id"]: n["data"].get("run_state") for n in graph["nodes"]}


def _state(graph, label):
    return next(n for n in graph["nodes"] if n["data"]["label"] == label)["data"].get("run_state")


def _full_check(monkeypatch, db, pid):
    """The same build with every step checked, as before 3a."""
    real = graph_service._steps_to_check

    def everything(db, pipeline_id, agg, **kwargs):
        chosen = real(db, pipeline_id, agg, **kwargs)
        return replace(chosen, steps=chosen.steps.union(*chosen.makers.values()))

    with monkeypatch.context() as m:
        m.setattr(graph_service, "_steps_to_check", everything)
        graph = get_pipeline_graph(db, pid)
    return graph


def _warnings(caplog):
    return [r.getMessage() for r in caplog.records
            if r.levelno >= logging.WARNING and "[run_state]" in r.getMessage()]


def _new_raw_record():
    """bandpass_filter and stc_unrelated now have work to do: both red."""
    RawSignal.save(np.zeros(10), subject=3, session="pre")


def test_a_tab_asks_only_about_its_steps_and_their_upstream(project, asked, caplog):
    tab = _canvas(project, "tab", _fn_id(project, "stc_summarize"), "var__StcSummary")
    asked.clear()
    with caplog.at_level(logging.INFO):
        graph = get_pipeline_graph(project, tab)
    assert asked == [{"stc_summarize", "bandpass_filter"}]
    assert _state(graph, "stc_summarize") == "green"
    lines = [r.getMessage() for r in caplog.records if "checking" in r.getMessage()]
    assert lines == [
        f"[run_state] scope={tab} checking 2 of 3 call site(s): 1 drawn, 0 inside pipeline "
        "boxes, 1 upstream; 0 never-run node(s) (skipped: stc_unrelated)"
    ]
    assert not _warnings(caplog)


def test_a_red_producer_on_another_tab_still_colours_this_one(project, caplog):
    tab = _canvas(project, "tab", _fn_id(project, "stc_summarize"), "var__StcSummary")
    _new_raw_record()
    graph = get_pipeline_graph(project, tab)
    assert _state(graph, "stc_summarize") == "red"
    assert _state(graph, "StcSummary") == "red"
    assert not _warnings(caplog)


def test_a_variable_alone_on_a_tab_asks_about_its_producer(project, asked):
    tab = _canvas(project, "tab", "var__FilteredSignal")
    _new_raw_record()
    asked.clear()
    graph = get_pipeline_graph(project, tab)
    assert asked == [{"bandpass_filter"}]
    assert _state(graph, "FilteredSignal") == "red"


def test_a_variable_box_stored_under_its_placed_id(project, asked):
    """Its id names its canvas already; asking where it goes must not fail."""
    tab = ps.create_hypothesis(project, "tab")
    other = ps.create_hypothesis(project, "other")
    placed = f"var__FilteredSignal::{tab}"
    ps.write_manual_node(project, placed, "variableNode", "FilteredSignal", tab)
    layout_store.write_node_position(placed, 0, 0, tab)
    asked.clear()
    get_pipeline_graph(project, other)
    graph = get_pipeline_graph(project, tab)
    assert _states(graph) == {placed: "green"}
    assert asked == [set(), {"bandpass_filter"}]


def test_a_pipeline_box_rolls_up_its_members(project, asked, caplog):
    """Nested: the step is two placements down, and nothing else is drawn."""
    inner = _canvas(project, "inner", _fn_id(project, "stc_summarize"), "var__StcSummary")
    middle = ps.create_pipeline(project, "middle")
    ps.add_pipeline_use(project, middle, inner)
    tab = ps.create_hypothesis(project, "tab")
    use_id = ps.add_pipeline_use(project, tab, middle)
    asked.clear()
    box = next(n for n in get_pipeline_graph(project, tab)["nodes"] if n["id"] == use_id)
    assert asked == [{"stc_summarize", "bandpass_filter"}]
    assert box["data"]["run_state"] == "green"
    _new_raw_record()
    box = next(n for n in get_pipeline_graph(project, tab)["nodes"] if n["id"] == use_id)
    assert box["data"]["run_state"] == "red"
    (nested,) = box["data"]["inside"]
    (step,) = nested["inside"]
    assert (nested["state"], step["label"], step["state"]) == ("red", "stc_summarize", "red")
    assert not _warnings(caplog)


def test_a_never_run_node_takes_the_colour_of_the_step_it_states(project, monkeypatch, asked, caplog):
    """A hand-placed node whose wiring another canvas's node has run: its
    colour is that node's, so that one is asked about too."""
    tab = ps.create_hypothesis(project, "tab")
    ps.write_manual_node(project, "mv_in", "variableNode", "FilteredSignal", tab)
    ps.write_manual_node(project, "mf_sum", "functionNode", "stc_summarize", tab)
    ps.write_manual_node(project, "mv_out", "variableNode", "StcSummary", tab)
    ps.write_manual_edge(project, {"id": "e1", "source": "mv_in", "target": "mf_sum",
                                   "targetHandle": "in__filtered"})
    ps.write_manual_edge(project, {"id": "e2", "source": "mf_sum", "target": "mv_out"})
    asked.clear()
    first = get_pipeline_graph(project, tab)
    assert asked == [{"stc_summarize", "bandpass_filter"}]
    assert _state(first, "stc_summarize") == "green"
    assert _states(first) == _states(_full_check(monkeypatch, project, tab))
    assert not _warnings(caplog)


@pytest.mark.parametrize("red", [False, True])
def test_every_canvas_draws_the_colours_a_full_check_gives(project, monkeypatch, caplog, red):
    child = _canvas(project, "child", _fn_id(project, "stc_summarize"), "var__StcSummary")
    parent = _canvas(project, "parent", _fn_id(project, "stc_unrelated"))
    ps.add_pipeline_use(project, parent, child)
    if red:
        _new_raw_record()
    for canvas in ("main", child, parent):
        scoped = _states(get_pipeline_graph(project, canvas))
        assert any(scoped.values()), canvas
        assert scoped == _states(_full_check(monkeypatch, project, canvas)), canvas
    assert not _warnings(caplog)


def test_a_variable_whose_maker_was_not_judged_has_no_colour_and_says_so(project, monkeypatch, caplog):
    """If the choice were ever wrong: no colour and a WARN, never green."""
    real = graph_service._steps_to_check
    def one_short(db, pipeline_id, agg, **kwargs):
        chosen = real(db, pipeline_id, agg, **kwargs)
        return replace(chosen, steps=frozenset(s for s in chosen.steps if s[0] != "bandpass_filter"))

    tab = _canvas(project, "tab", _fn_id(project, "stc_summarize"), "var__FilteredSignal")
    monkeypatch.setattr(graph_service, "_steps_to_check", one_short)
    graph = get_pipeline_graph(project, tab)
    assert _state(graph, "FilteredSignal") is None
    (line,) = _warnings(caplog)
    assert "1 variable(s) drawn without a colour" in line and "bandpass_filter" in line


def test_with_upstream_follows_every_producer_and_survives_a_cycle():
    a, b, c, d = ("a", "1"), ("b", "1"), ("c", "1"), ("d", "1")
    inputs = {a: {"D"}, b: {"A"}, c: {"X"}, d: {"B"}}
    outputs = {a: {"A"}, b: {"B"}, c: {"A"}, d: {"D"}}
    assert with_upstream({b}, set(), inputs, outputs) == {a, b, c, d}
    assert with_upstream(set(), {"A"}, {}, outputs) == {a, c}
    assert with_upstream(set(), {"unknown"}, inputs, outputs) == set()


# --- a step's own location selection (.claude/plan-step-counts-its-own-selection.md)

ONLY_1 = {"include": [[["subject", "1"]]], "exclude_levels": {}}


def _data(graph, label):
    return next(n for n in graph["nodes"] if n["data"]["label"] == label)["data"]


@pytest.fixture
def half_done(project):
    """Subject 3 arrived; stc_summarize is set to run subject 1 only."""
    for session in ("pre", "post"):
        FilteredSignal.save(np.zeros(10), subject=3, session=session)
    return project


def test_a_saved_selection_decides_what_its_step_counts(half_done, monkeypatch):
    nid = _fn_id(half_done, "stc_summarize")
    before = _data(get_pipeline_graph(half_done, "main"), "stc_summarize")
    assert before["verdict"]["needs_running"]
    ps.update_node_config(half_done, nid, {"schemaSelection": ONLY_1})
    after = _data(get_pipeline_graph(half_done, "main"), "stc_summarize")
    assert not after["verdict"]["needs_running"], after["verdict"]["status_line"]
    assert after["verdict"]["not_selected"] == 4  # subjects 2 and 3
    assert after["verdict"]["chip"] == "◌ 4 not selected"
    assert [r["state"] for r in after["variants"]] == ["green"]
    # Another step of the same data has no selection: unchanged.
    other = _data(get_pipeline_graph(half_done, "main"), "stc_unrelated")
    assert other["verdict"]["not_selected"] == 0
    # Cleared again: back to counting everything.
    ps.update_node_config(half_done, nid, {"schemaSelection": None})
    again = _data(get_pipeline_graph(half_done, "main"), "stc_summarize")
    assert again["verdict"] == before["verdict"]


def test_a_selected_location_that_needs_running_is_still_red(half_done):
    nid = _fn_id(half_done, "stc_summarize")
    ps.update_node_config(half_done, nid, {
        "schemaSelection": {"include": [[["subject", "3"]]], "exclude_levels": {}},
    })
    data = _data(get_pipeline_graph(half_done, "main"), "stc_summarize")
    assert data["verdict"]["needs_running"] and data["run_state"] == "red"


def test_the_selection_counts_on_every_canvas(half_done, monkeypatch):
    """The step sits on *child*; another canvas draws only its output, and must
    not colour it by a count that ignores the selection."""
    nid = _fn_id(half_done, "stc_summarize")
    child = _canvas(half_done, "child", nid)
    placed = f"{nid}::{child}"  # the id the settings panel saves under
    view = _canvas(half_done, "view", "var__StcSummary")
    # Up to date but for subject 3, which only this step's input has.
    assert _state(get_pipeline_graph(half_done, view), "StcSummary") == "red"
    ps.update_node_config(half_done, placed, {"schemaSelection": ONLY_1})
    step = _data(get_pipeline_graph(half_done, child), "stc_summarize")
    assert step["verdict"]["not_selected"] == 4

    judged = {}
    from scistack_gui.services import step_status_service

    real = step_status_service.attach_step_verdicts

    def spy(db, nodes, *args, **kwargs):
        full = real(db, nodes, *args, **kwargs)
        judged.update({n["data"]["label"]: n["data"]["verdict"] for n in nodes})
        return full

    monkeypatch.setattr(step_status_service, "attach_step_verdicts", spy)
    seen = get_pipeline_graph(half_done, view)
    assert judged["stc_summarize"]["status_line"] == step["verdict"]["status_line"]
    assert _state(seen, "StcSummary") == step["run_state"]


def test_a_mixed_place_reaches_every_node_that_saved_part_of_it(project):
    """``scidb.provenance.mixed``: two functions, one place."""
    def stc_other(x):
        return np.atleast_1d(np.mean(x)) + 1

    for_each(stc_other, {"x": FilteredSignal}, [StcSummary], subject=["1"], session=[])
    graph = get_pipeline_graph(project, "main")
    for label in ("stc_summarize", "stc_other"):
        verdict = _data(graph, label)["verdict"]
        assert verdict["mixed_chip"] == "⚠ 2 sessions mixed", label
        assert verdict["mixed_variables"] == ["StcSummary"]
    assert _data(graph, "stc_unrelated")["verdict"]["mixed_chip"] == ""
