"""Layers reduced on their own and overlaid: the two workflows that drove
``.claude/plan-plot-per-layer-reduction.md`` (2026-12-10), on real scidb data.

1. **Mean ± shaded spread, with a scatter on top.** A band over the 1-D
   ``Signal`` averaged over trials, and a scatter of two trial-level scalars
   drawn one point per trial, in the band's panels. The band and the scatter
   are reduced differently (Summary vs Individual), which one stacked table
   cannot do: today ``slots.group_problem`` leaves the scatter out.
2. **A line with event lines.** A line over ``Signal`` and a 1-D vector of
   event times drawn as one vertical line per element. Today an axis line must
   be one scalar per record (``reduce.layers._attach_axis_lines``).

Both are ``xfail(strict=True)`` until the stage that makes them pass (Stage 4
and Stage 5); a strict xfail turns into a failure the moment one passes, so
the marker cannot be forgotten. They are written against the TARGET API:
``Layer.summary`` (Stage 1) and ``Panel.layers`` (Stage 3), each a
``PanelLayer`` with ``name``, ``kind`` and ``frame``.

The assertions that do not depend on the new structure go through the
matplotlib renderer: a band of the band's colour and points of the scatter's
colour in the SAME axes is what the user asked for, however it is built.
"""

from __future__ import annotations

import matplotlib.pyplot as plt
import numpy as np
import pytest
from matplotlib.collections import PathCollection, PolyCollection
from matplotlib.colors import to_rgba
from scistackplot import Layer, PlotKind, PlotSpec, Slot, resolve
from scistackplot.render import render_matplotlib

from conftest import EVENT_TIMES, SESSIONS, SUBJECTS, TRIALS
from scistackplotdb import ScidbSource

pytest.importorskip("seaborn")

BAND_COLOUR = "#1f77b4"
SCATTER_COLOUR = "#d62728"


def _double(value):
    """Module level: ``for_each`` hashes the callable (conftest ``_label``)."""
    return float(value) * 2.0


@pytest.fixture
def scaled(seeded):
    """``Scaled`` = 2 × ``StepLength`` per trial: the scatter's y."""
    from scidb import for_each

    from conftest import Scaled, StepLength

    for_each(_double, inputs={"value": StepLength}, outputs=[Scaled], subject=[], session=[], trial=[])
    return seeded


def _band_and_scatter() -> PlotSpec:
    return PlotSpec(
        layers=[
            Layer(
                "Mean signal",
                PlotKind.BAND,
                {"value": Slot("Signal")},
                colour=BAND_COLOUR,
                summary=True,
            ),
            Layer(
                "Steps",
                PlotKind.SCATTER,
                {"x": Slot("StepLength"), "y": Slot("Scaled")},
                colour=SCATTER_COLOUR,
                summary=False,
            ),
        ],
        figure_level="subject",
    )


def _layer(panel, name: str):
    matches = [layer for layer in panel.layers if layer.name == name]
    assert len(matches) == 1, f"panel {panel.key} has layers {[l.name for l in panel.layers]}"
    return matches[0]


@pytest.mark.xfail(strict=True, reason="Stage 4 of plan-plot-per-layer-reduction: per-layer reduction")
def test_a_band_over_trials_with_one_scatter_point_per_trial_on_top(scaled):
    spec = _band_and_scatter()
    figures = resolve(spec, ScidbSource(scaled).layer_table(spec))

    # One figure per subject; inside it, session is the panel key for BOTH
    # layers (the keys between the level and the deepest), so they share panels.
    assert [str(f.figure_key["subject"]) for f in figures] == SUBJECTS
    for figure in figures:
        assert sorted(str(p.key["session"]) for p in figure.panels) == sorted(SESSIONS)
        for panel in figure.panels:
            assert [layer.name for layer in panel.layers] == ["Mean signal", "Steps"]
            band = _layer(panel, "Mean signal")
            steps = _layer(panel, "Steps")
            assert band.kind is PlotKind.BAND and steps.kind is PlotKind.SCATTER
            # The band averaged the trials: one row per index sample (8).
            assert len(band.frame) == 8
            assert {"__y_low", "__y_high"} <= set(band.frame.columns)
            # The scatter did not: one point per trial, y = 2x.
            assert len(steps.frame) == len(TRIALS)
            assert steps.frame["__y"].to_numpy() == pytest.approx(2.0 * steps.frame["__x"].to_numpy())

    # Drawn: each panel's axes hold the band's fill and the scatter's points,
    # each in its layer's colour.
    drawn = render_matplotlib(figures[0])
    try:
        axes = [ax for ax in drawn.axes if ax.has_data()]
        assert len(axes) == len(SESSIONS)
        for ax in axes:
            fills = [c for c in ax.collections if isinstance(c, PolyCollection)]
            points = [c for c in ax.collections if isinstance(c, PathCollection)]
            assert any(
                np.allclose(c.get_facecolor()[0][:3], to_rgba(BAND_COLOUR)[:3]) for c in fills
            ), "the band is filled in its layer's colour"
            assert any(
                len(c.get_offsets()) == len(TRIALS)
                and np.allclose(c.get_facecolor()[0][:3], to_rgba(SCATTER_COLOUR)[:3])
                for c in points
            ), "one point per trial, in the scatter layer's colour"
    finally:
        plt.close(drawn)


def _line_with_events() -> PlotSpec:
    return PlotSpec(
        layers=[
            Layer("Signal", PlotKind.LINE, {"value": Slot("Signal")}),
            Layer("Events", PlotKind.AXIS_LINE, {"value": Slot("Events")}, axis="x"),
        ],
        figure_level="trial",
    )


@pytest.mark.xfail(strict=True, reason="Stage 5 of plan-plot-per-layer-reduction: event lines from a 1-D vector")
def test_a_vector_of_event_times_draws_one_vertical_line_per_event(with_events):
    spec = _line_with_events()
    table = ScidbSource(with_events).layer_table(spec)
    assert not table.layer_notes.get("Events"), table.layer_notes

    figures = resolve(spec, table)
    # One figure per trial (subject × session × trial).
    assert len(figures) == len(SUBJECTS) * len(SESSIONS) * len(TRIALS)
    for figure in figures:
        expected = EVENT_TIMES[str(figure.figure_key["trial"])]
        marks = [mark for panel in figure.panels for mark in panel.references]
        assert all(mark.axis == "x" for mark in marks)
        assert sorted(mark.value for mark in marks) == expected

    drawn = render_matplotlib(figures[0])
    try:
        lines = [
            line for ax in drawn.axes for line in ax.get_lines() if line.get_gid() == "reference"
        ]
        expected = EVENT_TIMES[str(figures[0].figure_key["trial"])]
        assert sorted(float(line.get_xdata()[0]) for line in lines) == expected
    finally:
        plt.close(drawn)
