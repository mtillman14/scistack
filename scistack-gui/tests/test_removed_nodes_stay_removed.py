"""Placing a function again does not bring back the nodes of it the user removed.

A removed node keeps its stored row and is marked hidden. Until 2026-12-16
placing the function again unhid EVERY node of it on that canvas, so after
"place, remove, place, remove, place" the canvas had three nodes, two of them
with no saved position (scistack-debug.log 2026-12-16, plot_joint_mmt).
"""

from tests.conftest import bandpass_filter

from scistack_gui.project import registry
from scistack_gui.services import layout_service
from scistack_gui.services.graph_service import build_graph
from scistack_gui.stores import layout


def plot_thing(group_df, group=None):
    return None


def _drawn(db, fn, scope="main"):
    graph = build_graph(db, scope, run_states=False)
    return {n["id"] for n in graph["nodes"] if n["data"].get("label") == fn}


def _place(node_id, fn, scope="main"):
    assert layout_service.put_layout(node_id, 10, 10, "functionNode", fn, scope).get("ok", True)


def test_placing_again_leaves_removed_nodes_removed(populated_db):
    registry._functions["plot_thing"] = plot_thing
    first, second, third = (f"fn__plot_thing__{s}" for s in ("aaaaaa", "bbbbbb", "cccccc"))
    _place(first, "plot_thing")
    layout.delete_node(first)
    _place(second, "plot_thing")
    assert _drawn(populated_db, "plot_thing") == {second}
    layout.delete_node(second)
    _place(third, "plot_thing")
    assert _drawn(populated_db, "plot_thing") == {third}


def test_placing_the_same_node_again_restores_it(populated_db):
    registry._functions["plot_thing"] = plot_thing
    node = "fn__plot_thing__aaaaaa"
    _place(node, "plot_thing")
    layout.delete_node(node)
    _place(node, "plot_thing")
    assert _drawn(populated_db, "plot_thing") == {node}


def test_placing_again_still_restores_a_node_made_by_a_run(populated_db):
    registry._functions["bandpass_filter"] = bandpass_filter
    (ran,) = _drawn(populated_db, "bandpass_filter")
    layout.delete_node(ran)
    assert _drawn(populated_db, "bandpass_filter") == set()
    _place("fn__bandpass_filter__aaaaaa", "bandpass_filter")
    assert ran in _drawn(populated_db, "bandpass_filter")
