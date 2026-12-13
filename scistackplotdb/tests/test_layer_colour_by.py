"""A drawn layer's own Colour by (plan-layer-group-by-and-colour-by, 4a-4c).

Any layer may be painted by a schema key, a recorded variable (``Condition``,
one label per subject) or a column of a table, independently of the other
layers. A colour key the layer's Group by leaves out still splits the marks
(decision 5). Real DuckDB; every mean is recomputed from the stored values.
"""

from __future__ import annotations

import logging
from statistics import mean

import pytest
from conftest import SESSIONS, SUBJECTS, TRIALS
from scistackplot import Layer, PlotKind, PlotSpec, Slot, capabilities, render_plotly, resolve
from scistackplot.model.spec import FactorVariable

from scistackplotdb import ScidbSource

KEYS = ["subject", "session", "trial"]


def condition_of(subject: str) -> str:
    return "stim" if int(subject) % 2 else "sham"


def _values(source: ScidbSource) -> dict[tuple[str, str, str], float]:
    frame = source.get_table(["StepLength"]).frame
    return {(r.subject, r.session, r.trial): float(r.StepLength) for r in frame.itertuples()}


def _bar(**settings) -> Layer:
    return Layer("StepLength", PlotKind.BAR, {"value": Slot("StepLength")}, **settings)


def _line(name: str = "Signal", **settings) -> Layer:
    return Layer(name, PlotKind.LINE, {"value": Slot("Signal")}, **settings)


def _heights(figure) -> list[float]:
    return sorted(round(float(y), 6) for panel in figure.panels for y in panel.frame["__y"])


def _traces(figure) -> list[dict]:
    drawn = render_plotly(figure)
    return (drawn if isinstance(drawn, dict) else drawn.to_dict())["data"]


def test_bars_grouped_by_session_and_coloured_by_a_recorded_variable(seeded, caplog):
    """Condition is nowhere in the figure's own Group by list: the layer's
    Colour by loads it, and the layer's Group by names it, so it splits the
    bars (session x Condition) and paints them."""
    source = ScidbSource(seeded)
    spec = PlotSpec(
        layers=[_bar(group_by=["session", "Condition"], colour_by=FactorVariable("Condition"))], figure_level="*",
    )
    with caplog.at_level(logging.INFO):
        table = source.layer_table(spec)
        (figure,) = resolve(spec, table)
    assert not table.layer_notes
    assert figure.color_factor == "Condition"
    values = _values(source)
    expected = sorted(
        round(mean(
            mean(values[(s, session, t)] for t in TRIALS) for s in SUBJECTS if condition_of(s) == condition
        ), 6)
        for session in SESSIONS for condition in ("stim", "sham")
    )
    assert _heights(figure) == expected
    assert "colour by Condition loaded with the layer's variable" in caplog.text
    names = {trace["name"] for trace in _traces(figure) if trace.get("showlegend")}
    assert names == {"stim", "sham"}


def test_a_layers_own_colour_wins_over_the_figures(seeded):
    source = ScidbSource(seeded)
    own = PlotSpec(layers=[_line(colour_by="session")], figure_level="subject", color="trial")
    figures = resolve(own, source.layer_table(own))
    assert {figure.color_factor for figure in figures} == {"session"}
    plain = PlotSpec(layers=[_line()], figure_level="subject", color="trial")
    assert {figure.color_factor for figure in resolve(plain, source.layer_table(plain))} == {"trial"}


def test_a_colour_key_left_out_of_group_by_paints_nothing_until_it_is_ticked(seeded, caplog):
    """Colour is paint (2026-12-12): group by subject alone is one mean line
    per figure whatever it is coloured by, and the rail says why and what to
    tick. With session ticked: a mean line per session, painted."""
    source = ScidbSource(seeded)
    spec = PlotSpec(layers=[_line(group_by=["subject"], colour_by="session")], figure_level="subject")
    with caplog.at_level(logging.INFO):
        figures = resolve(spec, source.layer_table(spec))
    assert len(figures) == len(SUBJECTS)
    for figure in figures:
        (panel,) = figure.panels
        assert figure.color_factor is None and "__color" not in panel.frame.columns
        assert "__series" not in panel.frame.columns, "one mean line"
    (layer,) = capabilities(spec, source.layer_table(spec))["layers"]
    assert layer["group_by"]["averages"] == ["session", "trial"]
    assert layer["group_by"]["unpainted"] == "session"
    assert layer["group_by"]["marks_text"] == (
        "Each line is the mean over session, trial. Colour by session paints nothing: "
        "each mark mixes its levels. Tick session in Group by to colour by it."
    )

    ticked = PlotSpec(layers=[_line(group_by=["subject", "session"], colour_by="session")], figure_level="subject")
    for figure in resolve(ticked, source.layer_table(ticked)):
        (panel,) = figure.panels
        assert panel.frame["__series"].nunique() == len(SESSIONS)
        assert set(panel.frame["__color"].astype(str)) == set(SESSIONS)
    (layer,) = capabilities(ticked, source.layer_table(ticked))["layers"]
    assert layer["group_by"]["averages"] == ["trial"] and layer["group_by"]["unpainted"] is None


def test_two_layers_coloured_by_different_things_share_a_figure(seeded, caplog):
    """The user's case: one layer by a key, another by a recorded variable.
    Each keeps its own levels, no two share a colour, and the legend's
    title names both."""
    source = ScidbSource(seeded)
    spec = PlotSpec(
        layers=[
            _line("Each", colour_by="session"),
            _line("Mean", group_by=["Condition"], colour_by=FactorVariable("Condition")),
        ],
        figure_level="*",
    )
    with caplog.at_level(logging.INFO):
        table = source.layer_table(spec)
        (figure,) = resolve(spec, table)
    assert not table.layer_notes
    assert "coloured by ['session', 'Condition']" in caplog.text
    traces = [trace for trace in _traces(figure) if trace.get("showlegend")]
    colours = {trace["name"]: (trace.get("line") or {}).get("color") for trace in traces}
    assert set(colours) == {*SESSIONS, "stim", "sham"}
    assert len(set(colours.values())) == 4, colours
    drawn = render_plotly(figure)
    layout = (drawn if isinstance(drawn, dict) else drawn.to_dict())["layout"]
    assert layout["legend"]["title"]["text"] == "session / Condition"


def test_layers_coloured_alike_stay_one_reduction_group(seeded):
    """Colour by joins the fields that split reduction groups; two layers
    with the same one are still reduced together."""
    from scistackplot.model.compiled import reduction_groups

    same = PlotSpec(layers=[_line("A", colour_by="session"), _line("B", colour_by="session")], figure_level="*")
    assert [len(group) for group in reduction_groups(same)] == [2]
    apart = PlotSpec(layers=[_line("A", colour_by="session"), _line("B", colour_by="trial")], figure_level="*")
    assert [len(group) for group in reduction_groups(apart)] == [1, 1]
