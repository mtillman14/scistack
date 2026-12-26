"""A submodule's bar, its "why" line and its Step view
(.claude/plan-submodule-step-view.md, docs/claude/submodule-step-view.md).

    outer: [inner: RawSignal -> bandpass_filter -> FilteredSignal] -> stc_summarize -> StcSummary

``FilteredSignal`` is used inside ``outer`` and also comes out of it.
"""

import logging

import numpy as np
import pytest

from conftest import RawSignal
from scistack_gui.domain.tabs import within_tab
from scistack_gui.runtime.db import get_db
from scistack_gui.services import run_report_service
from scistack_gui.services.pipeline_service import get_pipeline_graph
from scistack_gui.services.step_status_service import data_view
from scistack_gui.stores import intent_store
from scistack_gui.stores import layout as layout_store
from scistack_gui.stores import pipeline_store as ps
from scidb import for_each
from scidb.store import exclusions as ex
from test_steps_to_check import _fn_id, _state, project, stc_summarize  # noqa: F401
from test_steps_to_check import FilteredSignal, StcSummary
from test_submodule_tabs import _connect_sts, _ok, _placement, _run, two_tabs  # noqa: F401


def _put(db, pid, *node_ids):
    for i, nid in enumerate(node_ids):
        layout_store.write_node_position(nid, 0, i * 100, pid)


def _port(db, pid, name):
    node_id = f"outputPortNode__{name}__{pid[-4:]}"
    ps.write_manual_node(db, node_id, "outputPortNode", name, pid)
    return node_id


@pytest.fixture
def sub(project):
    db = project
    inner, outer = ps.create_pipeline(db, "inner"), ps.create_pipeline(db, "outer")
    tab = ps.create_hypothesis(db, "tab")
    band, summ = _fn_id(db, "bandpass_filter"), _fn_id(db, "stc_summarize")
    _put(db, inner, band)
    _put(db, outer, summ, "var__FilteredSignal")
    ps.write_manual_edge(db, {"id": "e1", "source": band, "target": _port(db, inner, "filtered"),
                                    "sourceHandle": "out__FilteredSignal", "targetHandle": None})
    u_inner = ps.add_pipeline_use(db, outer, inner)
    out_f, out_s = _port(db, outer, "filt_out"), _port(db, outer, "summary")
    ps.write_manual_edge(db, {"id": "e2", "source": u_inner, "target": out_f, "sourceHandle": "out__filtered", "targetHandle": None})
    ps.write_manual_edge(db, {"id": "e3", "source": summ, "target": out_s, "sourceHandle": "out__StcSummary", "targetHandle": None})
    u_outer = ps.add_pipeline_use(db, tab, outer)
    return {"db": db, "tab": tab, "outer": outer, "inner": inner, "use": u_outer, "band": band, "summ": summ}


def _node(sub):
    graph = get_pipeline_graph(sub["db"], sub["tab"])
    return next(n["data"] for n in graph["nodes"] if n["id"] == sub["use"])


def _steps(inside):
    return [s for e in inside for s in ([e] if e["kind"] == "step" else _steps(e["inside"]))]


def _view(sub, node):
    with within_tab(sub["tab"]):
        return data_view(
            sub["db"], "submodule", pipeline_id=sub["outer"], name="outer", variables=node["output_variables"],
            steps=_steps(node["inside"]),
            drawn={"counts": node["group"]["state_counts"], "state": node["run_state"]},
        )


def test_the_node_carries_its_steps_in_order_and_its_ports_variables(sub):
    node = _node(sub)
    # The nested one first: stc_summarize reads what it makes.
    assert [(e["kind"], e["title"]) for e in node["inside"]] == [("submodule", "inner"), ("step", "stc_summarize")]
    assert node["inside"][0]["output_variables"] == ["FilteredSignal"]
    assert set(node["output_variables"]) == {"FilteredSignal", "StcSummary"}
    assert set(node["outputs"]) == {"filt_out", "summary"}  # its connection points
    assert node["run_state"] == "green"
    assert node["group"]["state_counts"] == {"present": 4}
    assert node["why"] is None
    assert not any(k.startswith("_") for e in [*node["inside"], *_steps(node["inside"])] for k in e)


def test_the_view_counts_what_the_node_shows(sub, caplog):
    """The bar, the list and the table are one answer, whatever changed."""
    db, where = sub["db"], {"subject": [1, 2], "session": ["pre", "post"]}
    from conftest import bandpass_filter

    def new_input():
        RawSignal.save(np.zeros(10), subject=1, session="pre")

    changes = [
        (lambda: None, "green", set()),
        (new_input, "red", {"bandpass_filter", "stc_summarize"}),
        (lambda: for_each(bandpass_filter, inputs={"signal": RawSignal, "low_hz": 20},
                          outputs=[FilteredSignal], **where), None, None),
        (lambda: ex.exclude_schema("test", db=db, subject=2, session="post"), None, None),
    ]
    for change, colour, to_run in changes:
        change()
        node = _node(sub)
        with caplog.at_level(logging.WARNING):
            view = _view(sub, node)
        assert not [r for r in caplog.records if "[submodule_view]" in r.getMessage()]
        assert view["group"] == node["group"]
        # Red exactly when there is something to run inside (nothing outside is red here).
        assert (node["run_state"] == "red") == bool(view["group"]["to_run"])
        if colour:
            assert node["run_state"] == colour
            assert {s["label"] for s in view["group"]["to_run"]} == to_run
    by_role = {c["variable"]: c["role"] for c in view["columns"]}
    assert by_role == {"RawSignal": "input", "FilteredSignal": "output", "StcSummary": "output"}


def test_a_bad_record_names_the_step_inside_the_nested_submodule(sub):
    RawSignal.save(np.zeros(10), subject=1, session="pre")
    node = _node(sub)
    cell = next(
        c for c in _view(sub, node)["columns"] if c["variable"] == "StcSummary"
    )["cells"]["subject=1|session=pre"]
    assert (cell["state"], cell["cause"]["label"], cell["cause"]["ref"]) == ("outdated", "bandpass_filter", sub["band"])
    assert node["why"]["text"].startswith("bandpass_filter: ↻ 1 out of date")
    assert node["inside"][0]["why"]["ref"] == sub["band"]


def test_red_only_from_outside_says_what_it_waits_on(sub):
    """bandpass_filter moves out: outer's own step is up to date, what it
    reads is not. Until now this was red with no reason on screen."""
    db = sub["db"]
    for u in ps.get_pipeline_uses(db, sub["outer"]):
        ps.remove_pipeline_use(db, u["use_id"])
    RawSignal.save(np.zeros(10), subject=3, session="pre")
    node = _node(sub)
    (step,) = node["inside"]
    assert (node["run_state"], step["state"]) == ("red", "red")
    if step["needs_running"]:
        pytest.skip("scidb already counts the new place as work for this step")
    assert step["waits_on"] == ["FilteredSignal"]
    assert node["why"] == {"text": "waits on FilteredSignal, not up to date", "ref": None, "more": 0}


def test_a_hidden_step_is_in_neither_the_list_nor_the_colour(sub, caplog):
    RawSignal.save(np.zeros(10), subject=1, session="pre")
    assert _node(sub)["run_state"] == "red"
    intent_store.hide_node(sub["db"], sub["summ"], sub["outer"])
    with caplog.at_level(logging.INFO):
        node = _node(sub)
    assert [s["label"] for s in _steps(node["inside"])] == ["bandpass_filter"]
    assert any("1 hidden step(s) left out" in r.getMessage() for r in caplog.records)


def test_no_output_port_shows_what_the_last_steps_write(sub):
    db = sub["db"]
    for e in ("e2", "e3"):
        ps.delete_manual_edge(db, e)
    assert _node(sub)["output_variables"] == ["StcSummary"]


def test_each_steps_latest_run_is_the_one_its_own_view_opens_on(sub):
    steps = [{"ref": s["ref"], "function_name": s["label"], "outputs": s["judged_as"]["outputs"]}
             for s in _steps(_node(sub)["inside"])]
    for_each(stc_summarize, inputs={"filtered": FilteredSignal}, outputs=[StcSummary], subject=[1], session=["pre"])
    runs = run_report_service.run_report(sub["db"], "latest", steps=steps)["runs"]
    for s in steps:
        listed = run_report_service.run_report(sub["db"], "list", function_name=s["function_name"], outputs=s["outputs"])
        assert runs[s["ref"]] == (listed["runs"][0] if listed["runs"] else None)
    assert runs[sub["summ"]]["total"] == 1


def test_one_submodule_on_two_tabs_each_says_its_own(client, two_tabs):
    """6MWT ran; 5x STS did not. Same submodule, two bars."""
    _ok(_connect_sts(client, two_tabs))
    assert _run("main")["ok"]
    walk, sts = _placement(client, "main"), _placement(client, two_tabs["sts"])
    assert walk["run_state"] == "green" and walk["group"]["state_counts"].get("present") == 2
    assert walk["why"] is None or "∅" in walk["why"]["text"] or "↓" in walk["why"]["text"]
    assert sts["run_state"] == "red" and "present" not in sts["group"]["state_counts"]
    assert sts["why"]["text"].startswith("load_emg: ")
    assert get_db() is not None
