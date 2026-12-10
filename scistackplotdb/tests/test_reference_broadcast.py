"""Axis lines read from scidb (layers plan, Stage 6).

An ``AXIS_LINE`` layer's variable is loaded on its own and joined onto the
figure's rows on its own schema keys by ``ScidbSource.layer_table``
(``reduce.layers`` → ``reference.join_reference``): a trial-level scalar
lands on its own trial's trace, a subject-level one on every trace of that
subject. Neither is stacked with the plotted signal (which would need the same
shape and level).
"""

from __future__ import annotations

from dataclasses import replace

import pytest
from scistackplot import Layer, PlotKind, PlotSpec, Slot, resolve

from scistackplotdb import ScidbSource

pytest.importorskip("seaborn")


def _spec(*lines: str, axis: str = "y") -> PlotSpec:
    spec = PlotSpec.of("Signal", PlotKind.LINE, figure_level="subject", color="session")
    axis_lines = [Layer(v, PlotKind.AXIS_LINE, {"value": Slot(v)}, axis=axis) for v in lines]
    return replace(spec, layers=[*spec.layers, *axis_lines])


def test_a_trial_level_scalar_draws_one_line_per_trace(seeded):
    spec = _spec("StepLength")
    table = ScidbSource(seeded).layer_table(spec)
    assert table.measure("StepLength").keys == ["subject", "session", "trial"]

    figures = resolve(spec, table)
    first = figures[0]
    marks = [m for panel in first.panels for m in panel.references]
    traces = {
        (str(row["session"]), str(row["trial"]))
        for _, row in table.frame[table.frame["subject"].astype(str) == str(first.figure_key["subject"])].iterrows()
    }
    assert len(marks) == len(traces), "one line per session x trial trace"
    assert all(m.color_level is not None for m in marks)


def test_a_subject_level_scalar_is_one_neutral_line_per_figure(seeded):
    spec = _spec("Mass")
    table = ScidbSource(seeded).layer_table(spec)
    assert table.measure("Mass").keys == ["subject"]
    for figure in resolve(spec, table):
        subject = int(figure.figure_key["subject"])
        marks = [m for panel in figure.panels for m in panel.references]
        assert {(m.value, m.color_level) for m in marks} == {(70.0 + subject, None)}


def test_a_text_variable_is_refused_and_the_figure_still_draws(seeded):
    spec = _spec("Condition", axis="x")
    table = ScidbSource(seeded).layer_table(spec)
    assert "Condition" not in table.measure_names
    assert table.layer_notes.get("Condition"), "the axis line says why it is not drawn"
    assert resolve(spec, table)
