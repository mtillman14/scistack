"""Axis lines from scalar variables (layers plan, Stage 6; decision 6).

The user's example (2026-12-08): "plot the timeseries of an angle and then
overlay it with a vertical line showing where x = e.g. the peak angle". A
trial-level peak time draws one vertical line per trial, in that trial's
colour and shade; in Summary the trials are averaged, so the lines become a
mean ± error band per colour; a subject-level value is ONE neutral line.
"""

from __future__ import annotations

import logging

import matplotlib
import numpy as np
import pandas as pd
import pytest

matplotlib.use("Agg")

from dataclasses import replace  # noqa: E402

from spec_helpers import one_layer  # noqa: E402
from scistackplot import (  # noqa: E402
    Layer,
    LongTable,
    PlotKind,
    PlotSpec,
    Slot,
    render_matplotlib,
    render_plotly,
    resolve,
)
from scistackplot.reduce.reference import NEUTRAL_COLOR, join_reference  # noqa: E402
from scistackplot.render.base import shade_mix  # noqa: E402

LEVELS = ["subject", "condition", "trial"]
SUBJECTS, CONDITIONS, TRIALS = ["01", "02"], ["pre", "post"], ["1", "2", "3"]
N = 50


def _peak(s, c, t) -> int:
    return 10 + 5 * SUBJECTS.index(s) + 8 * CONDITIONS.index(c) + 3 * TRIALS.index(t)


@pytest.fixture
def knee() -> LongTable:
    rows = []
    for s in SUBJECTS:
        for c in CONDITIONS:
            for t in TRIALS:
                trace = -((np.arange(N) - _peak(s, c, t)) ** 2) / 100.0
                rows.append({"subject": s, "condition": c, "trial": t, "KneeAngle": list(trace)})
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=["KneeAngle"], name="KneeAngle",
        schema_levels=LEVELS, level_order={"condition": CONDITIONS, "trial": TRIALS},
    )


def _with_peak_time(table: LongTable) -> LongTable:
    """What `ScidbSource.covariate_values` hands over: values keyed by the
    schema keys the variable is recorded at (trial level here)."""
    values = pd.DataFrame(
        [
            {"subject": s, "condition": c, "trial": t, "PeakTime": float(_peak(s, c, t))}
            for s in SUBJECTS for c in CONDITIONS for t in TRIALS
        ]
    )
    return join_reference(table, "PeakTime", LEVELS, values)


def _with_body_mass(table: LongTable) -> LongTable:
    values = pd.DataFrame([{"subject": "01", "Mass": 70.0}, {"subject": "02", "Mass": 80.0}])
    return join_reference(table, "Mass", ["subject"], values)


def axis_line(variable: str, axis: str = "x") -> Layer:
    return Layer(variable, PlotKind.AXIS_LINE, {"value": Slot(variable)}, axis=axis)


def _spec(lines=None, **kw) -> PlotSpec:
    base = dict(
        measures=["KneeAngle"], kind=PlotKind.LINE, figure_level="subject",
        color="condition", shade="gradient",
    )
    base.update(kw)
    spec = one_layer(**base)
    lines = [axis_line("PeakTime")] if lines is None else lines
    return replace(spec, layers=[*spec.layers, *lines])


def test_the_join_broadcasts_on_the_variables_own_keys(knee, caplog):
    with caplog.at_level(logging.INFO):
        table = _with_peak_time(knee)
    assert table.shape_of("PeakTime").value == "scalar"
    assert table.measure("PeakTime").keys == LEVELS
    assert "[reference] 'PeakTime' joined on" in caplog.text and "12 of 12" in caplog.text
    mass = _with_body_mass(knee)
    assert set(mass.frame.loc[mass.frame["subject"] == "02", "Mass"]) == {80.0}


def test_one_vertical_line_per_trial_in_that_trials_colour(knee):
    table = _with_peak_time(knee)
    figure = resolve(_spec(), table)[0]
    assert figure.figure_key == {"subject": "01"}
    (panel,) = figure.panels
    by_trace = {(str(m.color_level), m.dash_id): m.value for m in panel.references}
    assert by_trace == {
        (c, t): float(_peak("01", c, t)) for c in CONDITIONS for t in TRIALS
    }
    assert all(m.axis == "x" and m.low is None for m in panel.references)


def test_both_renderers_draw_each_line_in_its_traces_colour(knee):
    table = _with_peak_time(knee)
    figure = resolve(_spec(), table)[0]
    payload = render_plotly(figure)
    trace_colours = {
        t["hovertext"]: t["line"]["color"] for t in payload["data"] if t.get("mode") == "lines" and t.get("hovertext")
    }
    shapes = [s for s in payload["layout"]["shapes"] if s.get("name", "").startswith("reference:")]
    assert len(shapes) == 6
    line_colours = {(s["x0"], s["line"]["color"]) for s in shapes}
    assert (float(_peak("01", "post", "3")), trace_colours["condition=post; trial=3"]) in line_colours
    assert (float(_peak("01", "pre", "1")), trace_colours["condition=pre; trial=1"]) in line_colours

    rendered = render_matplotlib(figure)
    fig = rendered if hasattr(rendered, "axes") else rendered.figure
    vertical = [
        (line.get_xdata()[0], matplotlib.colors.to_hex(line.get_color()))
        for ax in fig.axes for line in ax.get_lines()
        if line.get_gid() == "reference"
    ]
    matplotlib.pyplot.close(fig)
    assert sorted(vertical) == sorted(line_colours)


def test_summary_draws_mean_and_band_per_colour(knee):
    table = _with_peak_time(knee)
    figure = resolve(_spec(summary=True, kind=PlotKind.BAND), table)[0]
    (panel,) = figure.panels
    by_colour = {str(m.color_level): m for m in panel.references}
    assert set(by_colour) == set(CONDITIONS)
    pre = by_colour["pre"]
    peaks = [float(_peak("01", "pre", t)) for t in TRIALS]
    assert pre.value == pytest.approx(np.mean(peaks))
    assert pre.high - pre.value == pytest.approx(np.std(peaks, ddof=1))
    assert pre.n == 3
    payload = render_plotly(figure)
    bands = [s for s in payload["layout"]["shapes"] if s.get("name", "").startswith("reference-band:")]
    assert len(bands) == 2


def test_a_coarser_variable_is_one_neutral_line(knee):
    table = _with_body_mass(knee)
    spec = _spec([axis_line("Mass", axis="y")])
    figure = resolve(spec, table)[1]
    (panel,) = figure.panels
    assert [(m.value, m.color_level) for m in panel.references] == [(80.0, None)]
    shapes = render_plotly(figure)["layout"]["shapes"]
    (line,) = [s for s in shapes if s.get("name", "").startswith("reference:")]
    assert line["y0"] == 80.0 and line["line"]["color"] == NEUTRAL_COLOR


def test_a_unit_mismatch_is_refused_and_logged(knee, caplog):
    from dataclasses import replace

    table = replace(_with_body_mass(knee), units_source=lambda: {"Mass": "kg", "KneeAngle": "deg"})
    spec = _spec([axis_line("Mass", axis="y")])
    with caplog.at_level(logging.WARNING):
        figure = resolve(spec, table)[0]
    assert figure.panels[0].references == []
    assert "[reference] Mass not drawn" in caplog.text and "kg" in caplog.text


def test_an_unloaded_variable_is_refused(knee, caplog):
    with caplog.at_level(logging.WARNING):
        figure = resolve(_spec(), knee)[0]
    assert figure.panels[0].references == []
    assert "PeakTime is not loaded" in caplog.text


def test_round_trip():
    spec = _spec()
    assert PlotSpec.from_dict(spec.to_dict()).layers[-1] == axis_line("PeakTime")


def test_the_shade_of_a_line_is_its_traces_shade(knee):
    figure = resolve(_spec(), _with_peak_time(knee))[0]
    assert figure.shade_styles["1"] == 0.0
    payload = render_plotly(figure)
    shapes = {s["x0"]: s["line"]["color"] for s in payload["layout"]["shapes"] if s.get("name", "").startswith("reference:")}
    first = shapes[float(_peak("01", "pre", "1"))]
    last = shapes[float(_peak("01", "pre", "3"))]
    assert first == shade_mix(last, 0.0)


def test_the_export_says_axis_lines_are_preview_only(knee, caplog):
    from scistackplot import generate_plot_function

    with caplog.at_level(logging.WARNING):
        source = generate_plot_function(_spec(), _with_peak_time(knee))
    assert "Axis lines from PeakTime are drawn in the preview only" in source
    assert "[reference] export" in caplog.text


def test_capabilities_report_each_reference_with_its_problem(knee):
    from scistackplot import capabilities

    report = capabilities(_spec(), knee)["references"]
    assert report == [{"name": "PeakTime", "variable": "PeakTime", "axis": "x", "problem": "PeakTime is not loaded with this figure."}]
    assert capabilities(_spec(), _with_peak_time(knee))["references"][0]["problem"] is None
