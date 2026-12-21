"""Colour-vs-chip diagnostics (.claude/plan-gui-state-one-owner.md, stage 2a).

Two owners answer "does this step need running?": the node colour and the
step verdict's chip. Before the colour moves onto the verdict, every canvas
build logs one ``[colour_vs_chip]`` line per node where they disagree, with
the rule behind the colour, plus a count, so a real project's log says which
of the pinned cases (scidb test_pipeline_status.TestNodeColourDivergesFromChip)
it hits.
"""

import logging

import numpy as np

from scistack_gui.services.pipeline_service import get_pipeline_graph
from scistack_gui.services.step_status_service import log_colour_vs_chip

import pytest

from conftest import FilteredSignal, bandpass_filter
from scistack_gui.project import registry as _registry

LOGGER = "scistack_gui.services.step_status_service"


def _node(nid, colour, needs_running, reasons=()):
    return {
        "id": nid,
        "data": {
            "label": "f",
            "run_state": colour,
            "verdict": {"word": "x", "needs_running": needs_running, "reasons": list(reasons)},
        },
    }


def test_only_disagreeing_nodes_get_a_line(caplog):
    nodes = [
        _node("fn__f__a", "green", False),
        _node("fn__f__b", "red", True),
        _node("fn__f__c::main", "green", True, [{"kind": "failed", "count": 3}]),
        _node("fn__f__d", "pending", True),  # staged value: not compared
    ]
    with caplog.at_level(logging.INFO, logger=LOGGER):
        n = log_colour_vs_chip(nodes, {"fn__f__c": "own check green (up_to_date=4, stale=0, missing=0)"})
    assert n == 1
    lines = [r.getMessage() for r in caplog.records if "[colour_vs_chip]" in r.getMessage()]
    assert len(lines) == 2
    assert "fn__f__c::main" in lines[0] and "colour green" in lines[0]
    assert "failed:3" in lines[0]
    # The rule is found through the bare id of a placement-qualified node.
    assert "colour rule: own check green" in lines[0]
    assert lines[1].endswith("1 of 3 function node(s) disagree")


@pytest.fixture
def registered(populated_db, monkeypatch):
    """The step's code is known, as in the GUI (the ``client`` fixture does
    the same). Without it the colour check reports red with every count 0
    while the chip says succeeded: a further disagreement, logged by the same
    line (see test_an_unregistered_function_is_logged_as_a_disagreement)."""
    monkeypatch.setitem(_registry._functions, "bandpass_filter", bandpass_filter)
    return populated_db


def test_the_canvas_build_logs_a_hand_saved_output(registered, caplog):
    """One pinned case end to end: a hand save replaces one of the step's
    outputs. The colour stays green (the step's own records are still the
    newest it made); the chip says the step needs running there."""
    FilteredSignal.save(np.zeros(10), subject=1, session="pre")
    with caplog.at_level(logging.INFO, logger=LOGGER):
        get_pipeline_graph(registered)
    lines = [r.getMessage() for r in caplog.records if "[colour_vs_chip]" in r.getMessage()]
    assert lines, "the build compared colour and chip"
    assert lines[-1].endswith("function node(s) disagree")
    per_node = [ln for ln in lines if "bandpass_filter" in ln]
    assert per_node and "colour green" in per_node[0], lines
    assert "colour rule: own check green" in per_node[0], per_node[0]


def test_an_agreeing_canvas_logs_only_the_count(registered, caplog):
    with caplog.at_level(logging.INFO, logger=LOGGER):
        get_pipeline_graph(registered)
    lines = [r.getMessage() for r in caplog.records if "[colour_vs_chip]" in r.getMessage()]
    assert lines == ["[colour_vs_chip] 0 of 1 function node(s) disagree"], lines


def test_an_unregistered_function_is_logged_as_a_disagreement(populated_db, caplog):
    """Found while building stage 2a (2026-12-20): when the step's code is not
    in the registry, the colour is red ("own check red", all counts 0) and the
    chip says succeeded. Decided in 2b: the chip is right (a colour is about
    the data, and code nobody can read has not changed it); the colour follows
    it in 2d."""
    with caplog.at_level(logging.INFO, logger=LOGGER):
        get_pipeline_graph(populated_db)
    lines = [r.getMessage() for r in caplog.records if "[colour_vs_chip]" in r.getMessage()]
    assert any(
        "colour red, chip says succeeded" in ln
        and "own check red (up_to_date=0, stale=0, missing=0)" in ln
        for ln in lines
    ), lines
