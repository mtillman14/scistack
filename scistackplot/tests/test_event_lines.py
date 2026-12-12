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


# --- The event-line cap (plan-plot-render-time Stage 1) -----------------------
# A 1-D axis-line variable is a list of EVENTS. A trace added by mistake as
# an axis line (RawEMG, ~13k samples) drew 130,120 lines and took 535 s to
# lay out (scistack-debug.log 2026-12-10), so over the cap nothing is drawn.


def _table_with_events(count: int) -> LongTable:
    rows = [
        {"subject": "01", "trial": t, "Knee": list(np.linspace(0, 1, 5)), "Steps": list(np.linspace(0, 1, count))}
        for t in ["1", "2"]
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=["Knee", "Steps"], name="Knee", schema_levels=LEVELS,
    )


def test_the_cap_is_one_thousand():
    """100 until 2026-12-12; a 6-minute walk holds several hundred heel
    strikes per trial (plan-axis-line-columns-events-colour, Q2)."""
    from scistackplot.model.slots import MAX_EVENT_LINES

    assert MAX_EVENT_LINES == 1000


def test_one_thousand_events_per_record_are_all_drawn():
    spec = _spec(level="trial")
    stacked = sp.layer_table(_table_with_events(1000), spec)
    assert not stacked.layer_notes.get("Steps"), stacked.layer_notes
    figures = resolve(spec, stacked)
    assert [len([m for p in f.panels for m in p.references]) for f in figures] == [1000, 1000]


def test_over_one_thousand_events_draws_nothing_and_says_why(caplog):
    spec = _spec(level="trial")
    with caplog.at_level(logging.WARNING):
        stacked = sp.layer_table(_table_with_events(1001), spec)
    notes = stacked.layer_notes.get("Steps") or []
    assert any("up to 1001 values per record" in n and "Line layer" in n for n in notes), notes
    assert "axis line Steps not drawn" in caplog.text
    figures = resolve(spec, stacked)
    assert all(not p.references for f in figures for p in f.panels)
    assert len(figures) == 2 and all(not p.frame.empty for f in figures for p in f.panels), "the trace itself still draws"


def test_a_scalar_axis_line_is_not_capped():
    rows = [{"subject": "01", "trial": str(t), "Knee": list(np.linspace(0, 1, 5)), "Peak": 0.5} for t in range(150)]
    table = LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=["Knee", "Peak"], name="Knee", schema_levels=LEVELS,
    )
    peak = Layer("Peak", PlotKind.AXIS_LINE, {"value": Slot("Peak")}, axis="x")
    spec = PlotSpec(layers=[LINE, peak], figure_level="subject")
    stacked = sp.layer_table(table, spec)
    assert not stacked.layer_notes.get("Peak"), stacked.layer_notes
