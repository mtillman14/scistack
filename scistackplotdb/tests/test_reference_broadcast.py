"""Axis lines read from scidb (layers plan, Stage 6).

A ``ReferenceLine`` variable is loaded like a covariate
(``ScidbSource.covariate_values``) and broadcast onto the figure's rows on its
own schema keys (``reduce.reference.attach_references``): a trial-level scalar
lands on its own trial's trace, a subject-level one on every trace of that
subject. Neither is stacked with the plotted signal (which would need the same
shape and level).
"""

from __future__ import annotations

import pytest

from scistackplot import PlotKind, PlotSpec, ReferenceLine, resolve
from scistackplot.reduce.reference import attach_references
from scistackplotdb import ScidbSource

pytest.importorskip("seaborn")


def _spec(*refs, **kw) -> PlotSpec:
    base = dict(
        measures=["Signal"], kind=PlotKind.LINE, figure_level="subject",
        color="session", references=list(refs),
    )
    base.update(kw)
    return PlotSpec(**base)


def test_a_trial_level_scalar_draws_one_line_per_trace(seeded):
    source = ScidbSource(seeded)
    spec = _spec(ReferenceLine("StepLength", axis="y"))
    table = attach_references(source, source.get_table(["Signal"]), spec)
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
    source = ScidbSource(seeded)
    spec = _spec(ReferenceLine("Mass", axis="y"))
    table = attach_references(source, source.get_table(["Signal"]), spec)
    assert table.measure("Mass").keys == ["subject"]
    for figure in resolve(spec, table):
        subject = int(figure.figure_key["subject"])
        marks = [m for panel in figure.panels for m in panel.references]
        assert {(m.value, m.color_level) for m in marks} == {(70.0 + subject, None)}


def test_a_text_variable_is_refused_and_the_figure_still_draws(seeded, caplog):
    import logging

    source = ScidbSource(seeded)
    spec = _spec(ReferenceLine("Condition"))
    with caplog.at_level(logging.WARNING):
        table = attach_references(source, source.get_table(["Signal"]), spec)
    assert "Condition" not in table.measure_names
    assert "[reference] Condition not loaded" in caplog.text
    assert resolve(spec, table)
