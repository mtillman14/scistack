"""Event lines: an axis line from a 1-D vector (plan-plot-per-layer-reduction, Stage 5).

"Plot one line, and another variable's 1-D vector as several vertical lines
(event timing throughout a timeseries)" (user, 2026-12-10). The vector's
elements are positions on the x axis: one line each, on its record's own
trace (``reduce.reference``, the one owner). Under a Summary there is no
record trace to draw on, so they are refused with a reason. The real-data
workflow is ``scistackplotdb/tests/test_layers_compose.py``.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot, resolve
from scistackplot.model.slots import AXIS_LINE_SHAPES
from scistackplot.reduce.reference import EVENTS_AVERAGED

LEVELS = ["subject", "trial"]
EVENTS = {"1": [1.0, 3.0], "2": [2.0], "3": [0.5, 2.5, 3.5]}


@pytest.fixture
def table() -> LongTable:
    rows = [
        {
            "subject": s,
            "trial": t,
            "Knee": list(np.linspace(0, 1, 5)),
            "Steps": list(EVENTS[t]),
        }
        for s in ["01", "02"]
        for t in EVENTS
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=["Knee", "Steps"], name="Knee", schema_levels=LEVELS,
    )


LINE = Layer("Knee", PlotKind.LINE, {"value": Slot("Knee")})
STEPS = Layer("Steps", PlotKind.AXIS_LINE, {"value": Slot("Steps")}, axis="x")


def _spec(*, summary: bool = False, level: str = "subject") -> PlotSpec:
    from dataclasses import replace

    return PlotSpec(layers=[replace(LINE, summary=summary), STEPS], figure_level=level)


def test_an_axis_line_takes_scalars_and_vectors():
    assert AXIS_LINE_SHAPES == ("scalar", "1d")


def test_each_record_draws_one_line_per_event_on_its_own_trace(table):
    spec = _spec()
    stacked = sp.layer_table(table, spec)
    assert not stacked.layer_notes.get("Steps"), stacked.layer_notes
    figures = resolve(spec, stacked)
    assert len(figures) == 2
    for figure in figures:
        marks = [m for panel in figure.panels for m in panel.references]
        assert sorted(m.value for m in marks) == sorted(v for vs in EVENTS.values() for v in vs)
        assert all(m.axis == "x" and m.low is None for m in marks), "events are never averaged"
        by_trace: dict = {}
        for mark in marks:
            by_trace.setdefault(mark.dash_id or mark.color_level, []).append(mark.value)
        assert sorted(map(sorted, by_trace.values())) == sorted(map(sorted, EVENTS.values())), (
            "each trial's events ride on that trial's trace"
        )


def test_per_trial_figures_draw_that_trials_events(table):
    figures = resolve(_spec(level="trial"), sp.layer_table(table, _spec(level="trial")))
    for figure in figures:
        marks = [m for panel in figure.panels for m in panel.references]
        assert sorted(m.value for m in marks) == EVENTS[str(figure.figure_key["trial"])]


def test_events_under_a_summary_are_refused_with_a_reason(table, caplog):
    spec = _spec(summary=True)
    stacked = sp.layer_table(table, spec)
    with caplog.at_level(logging.WARNING):
        figures = resolve(spec, stacked)
    assert all(not panel.references for f in figures for panel in f.panels)
    assert "[reference] Steps not drawn" in caplog.text
    (report,) = sp.capabilities(spec, stacked)["references"]
    assert report["problem"] == EVENTS_AVERAGED.format(variable="Steps")


def test_both_renderers_draw_every_event(table):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    spec = _spec(level="trial")
    (figure, *_) = resolve(spec, sp.layer_table(table, spec))
    expected = EVENTS[str(figure.figure_key["trial"])]
    drawn = sp.render_matplotlib(figure)
    try:
        lines = [l for ax in drawn.axes for l in ax.get_lines() if l.get_gid() == "reference"]
        assert sorted(float(l.get_xdata()[0]) for l in lines) == expected
    finally:
        plt.close(drawn)
    shapes = sp.render_plotly(figure)["layout"].get("shapes", [])
    assert len(shapes) >= len(expected)
