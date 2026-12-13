"""A drawn layer's own Colour by, on schema keys
(plan-layer-group-by-and-colour-by, 4a-4c).

Colour is PAINT (plan-derived-keys-and-group-by-structure, 2026-12-12):
Group by alone splits the marks. A colour key the Group by leaves out
paints nothing, and the rail says so; it split the marks before that day. The recorded-variable and
real-database cases are in scistackplotdb/tests/test_layer_colour_by.py.
"""

from __future__ import annotations

import itertools
import logging

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot
from scistackplot.model import partition
from scistackplot.model.spec import WHOLE_DATASET

KEYS = ["subject", "session", "trial"]
SUBJECTS, SESSIONS, TRIALS = ["01", "02"], ["pre", "post"], ["1", "2", "3"]


def _value(s: str, e: str, t: str) -> float:
    return 10.0 * SUBJECTS.index(s) + SESSIONS.index(e) + 0.1 * TRIALS.index(t)


@pytest.fixture
def table() -> LongTable:
    rows = [
        {"subject": s, "session": e, "trial": t, "Step": _value(s, e, t), "Knee": list(np.linspace(0, 1, 5) + _value(s, e, t))}
        for s, e, t in itertools.product(SUBJECTS, SESSIONS, TRIALS)
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=KEYS, measures=["Step", "Knee"], name="Step", schema_levels=KEYS,
    )


def _line(name: str = "Knee", **settings) -> Layer:
    return Layer(name, PlotKind.LINE, {"value": Slot("Knee")}, **settings)


def _bar(**settings) -> Layer:
    return Layer("Step", PlotKind.BAR, {"value": Slot("Step")}, **settings)


def _figures(table, spec):
    return sp.resolve(spec, sp.layer_table(table, spec))


def _plotly(figure) -> dict:
    drawn = sp.render_plotly(figure)
    return drawn if isinstance(drawn, dict) else drawn.to_dict()


# --- 4a: one owner --------------------------------------------------------------


def test_the_layers_own_colour_wins_and_the_figures_is_the_fallback(caplog):
    spec = PlotSpec(layers=[_line(colour_by="session")], color="trial")
    with caplog.at_level(logging.DEBUG):
        assert partition.colour_of(spec, spec.layers[0]) == "session"
        assert partition.colour_of(spec, _line()) == "trial"
        assert partition.colour_of(PlotSpec(layers=[_line()]), _line()) is None
    assert "coloured by session (its own)" in caplog.text
    assert "coloured by trial (the figure's)" in caplog.text
    assert "coloured by None (nothing)" in caplog.text


def test_a_layers_colour_by_is_the_figures_colour_when_it_is_the_only_layer(table):
    """Nothing new is drawn: a single layer coloured by a key is the figure
    coloured by that key."""
    own = _figures(table, PlotSpec(layers=[_line(colour_by="session")], figure_level="subject"))
    whole = _figures(table, PlotSpec(layers=[_line()], figure_level="subject", color="session"))
    for a, b in zip(own, whole):
        assert a.color_factor == b.color_factor == "session"
        assert a.color_order == b.color_order
        pd.testing.assert_frame_equal(a.panels[0].frame, b.panels[0].frame)


# --- 4b: lines ------------------------------------------------------------------


def test_a_colour_key_outside_the_group_by_paints_nothing(table, caplog):
    spec = PlotSpec(layers=[_line(group_by=["subject"], colour_by="session")], figure_level="subject")
    with caplog.at_level(logging.INFO):
        figures = _figures(table, spec)
    assert "session paints nothing: each mark is averaged over session" in caplog.text
    for figure in figures:
        (panel,) = figure.panels
        assert figure.color_factor is None and "__color" not in panel.frame.columns
        assert "__series" not in panel.frame.columns, "one mean line: session is averaged, not split"
        first = panel.frame[panel.frame["__x"] == panel.frame["__x"].min()]
        subject = str(figure.figure_key["subject"])
        assert [round(float(v), 6) for v in first["__y"]] == [
            round(float(np.mean([_value(subject, e, t) for e in SESSIONS for t in TRIALS])), 6)
        ]


def test_ticking_the_colour_key_splits_and_paints(table):
    spec = PlotSpec(layers=[_line(group_by=["subject", "session"], colour_by="session")], figure_level="subject")
    for figure in _figures(table, spec):
        (panel,) = figure.panels
        assert figure.color_factor == "session"
        assert panel.frame["__series"].nunique() == len(SESSIONS), "one mean line per session"
        first = panel.frame[panel.frame["__x"] == panel.frame["__x"].min()]
        subject = str(figure.figure_key["subject"])
        assert sorted(round(float(v), 6) for v in first["__y"]) == sorted(
            round(float(np.mean([_value(subject, e, t) for t in TRIALS])), 6) for e in SESSIONS
        )


def test_grouping_by_every_key_leaves_nothing_to_average(table):
    """Group by session and trial, coloured by trial: each line is one
    record, so it is drawn as a line, not as a mean with a spread, and all
    of them share the axes."""
    spec = PlotSpec(
        layers=[_line(group_by=["subject", "session", "trial"], colour_by="trial")], figure_level="subject"
    )
    for figure in _figures(table, spec):
        (panel,) = figure.panels
        assert "__y_low" not in panel.frame.columns
        assert panel.frame["__series"].nunique() == len(SESSIONS) * len(TRIALS)
        assert figure.color_factor == "trial"


def test_two_layers_coloured_by_different_keys_never_share_a_colour(table, caplog):
    spec = PlotSpec(
        layers=[_line("Each", colour_by="session"), _line("Mean", group_by=["subject", "trial"], colour_by="trial")],
        figure_level="subject",
    )
    with caplog.at_level(logging.INFO):
        figure = _figures(table, spec)[0]
    assert "coloured by ['session', 'trial'], palette positions start at {'session': 0, 'trial': 2} of 5" in caplog.text
    drawn = _plotly(figure)
    shown = {t["name"]: t["line"]["color"] for t in drawn["data"] if t.get("showlegend")}
    assert set(shown) == {*SESSIONS, *TRIALS}
    assert len(set(shown.values())) == 5, shown
    assert drawn["layout"]["legend"]["title"]["text"] == "session / trial"


def test_layers_coloured_by_the_same_key_share_its_colours(table):
    spec = PlotSpec(
        layers=[_line("Each", colour_by="session"), _line("Mean", group_by=["subject", "session"], colour_by="session")],
        figure_level="subject",
    )
    drawn = _plotly(_figures(table, spec)[0])
    by_name: dict[str, set] = {}
    for trace in drawn["data"]:
        if trace.get("name") in SESSIONS and (trace.get("line") or {}).get("color"):
            by_name.setdefault(trace["name"], set()).add(trace["line"]["color"])
    assert all(len(colours) == 1 for colours in by_name.values()), by_name
    assert drawn["layout"]["legend"]["title"]["text"] == "session"


def test_matplotlib_draws_two_colour_keys_with_one_legend(table):
    import matplotlib

    matplotlib.use("Agg")
    spec = PlotSpec(
        layers=[_line("Each", colour_by="session"), _line("Mean", group_by=["subject", "trial"], colour_by="trial")],
        figure_level="subject",
    )
    fig = sp.render_matplotlib(_figures(table, spec)[0])
    legend = fig.legends[0] if fig.legends else fig.axes[0].get_legend()
    assert legend is not None
    assert {text.get_text() for text in legend.get_texts()} == {*SESSIONS, *TRIALS}
    assert legend.get_title().get_text().replace("\n", " ") == "session / trial"
    colours = {
        text.get_text(): matplotlib.colors.to_hex(handle.get_color())
        for text, handle in zip(legend.get_texts(), legend.legend_handles)
    }
    assert len(set(colours.values())) == 5, colours


# --- 4c: marks that sit on keys -----------------------------------------------


@pytest.mark.parametrize("kind", [PlotKind.BAR, PlotKind.POINT])
def test_a_colour_key_outside_the_group_by_adds_no_tick_level(table, kind):
    """Bars per subject, coloured by session: still a bar per subject, the
    mean over its sessions and trials, unpainted. Group by alone splits."""
    layer = Layer("Step", kind, {"value": Slot("Step")}, group_by=["subject"], colour_by="session")
    (figure,) = _figures(table, PlotSpec(layers=[layer], figure_level=WHOLE_DATASET))
    assert figure.x_layers == ["subject"]
    assert figure.color_factor is None
    frame = pd.concat(panel.frame for panel in figure.panels)
    if kind is PlotKind.BAR:
        assert sorted(round(float(v), 6) for v in frame["__y"]) == sorted(
            round(float(np.mean([_value(s, e, t) for e in SESSIONS for t in TRIALS])), 6) for s in SUBJECTS
        )


@pytest.mark.parametrize("kind", [PlotKind.BAR, PlotKind.POINT])
def test_ticking_the_colour_key_adds_its_tick_level_painted(table, kind):
    layer = Layer("Step", kind, {"value": Slot("Step")}, group_by=["subject", "session"], colour_by="session")
    (figure,) = _figures(table, PlotSpec(layers=[layer], figure_level=WHOLE_DATASET))
    assert figure.x_layers == ["subject", "session"]
    assert figure.color_factor == "session"
    frame = pd.concat(panel.frame for panel in figure.panels)
    if kind is PlotKind.BAR:
        assert sorted(round(float(v), 6) for v in frame["__y"]) == sorted(
            round(float(np.mean([_value(s, e, t) for t in TRIALS])), 6) for s in SUBJECTS for e in SESSIONS
        )


def test_a_layer_with_nothing_stored_coloured_by_a_key_it_averages_is_drawn_unpainted(table):
    """Seen in the browser (2026-12-12): a new bar layer (no Group by, no
    level: one bar per subject by default) coloured by session was refused
    with "color='session' is not a grouping layer". It is drawn, a bar per
    subject, with nothing painted."""
    layer = Layer("Step", PlotKind.BAR, {"value": Slot("Step")}, colour_by="session")
    (figure,) = _figures(table, PlotSpec(layers=[layer], figure_level=WHOLE_DATASET))
    assert figure.x_layers == ["subject"] and figure.color_factor is None
    assert len(pd.concat(p.frame for p in figure.panels)) == len(SUBJECTS)


def test_a_box_coloured_by_a_key_outside_its_group_by(table):
    layer = Layer("Step", PlotKind.BOX, {"value": Slot("Step")}, group_by=["subject"], colour_by="session")
    (figure,) = _figures(table, PlotSpec(layers=[layer], figure_level=WHOLE_DATASET))
    assert figure.x_layers == ["subject"] and figure.color_factor is None
    # A box per subject of its SESSION means (the next key down is the sample).
    assert len(pd.concat(p.frame for p in figure.panels)) == len(SUBJECTS) * len(SESSIONS)


def test_colouring_by_a_key_already_in_the_group_by_moves_nothing(table):
    plain = PlotSpec(layers=[_bar(group_by=["subject", "session"])], figure_level=WHOLE_DATASET)
    painted = PlotSpec(layers=[_bar(group_by=["subject", "session"], colour_by="session")], figure_level=WHOLE_DATASET)
    (a,), (b,) = _figures(table, plain), _figures(table, painted)
    assert a.x_order == b.x_order and a.x_layers == b.x_layers
    assert list(a.panels[0].frame["__y"]) == list(b.panels[0].frame["__y"])
    assert (a.color_factor, b.color_factor) == (None, "session")


# --- followers -------------------------------------------------------------------


def test_exported_code_colours_by_the_layers_key(table):
    own = PlotSpec(layers=[_bar(group_by=["subject", "session"], colour_by="session")], figure_level=WHOLE_DATASET)
    whole = PlotSpec(layers=[_bar(group_by=["subject", "session"])], figure_level=WHOLE_DATASET, color="session")

    def code(spec: PlotSpec) -> list[str]:
        source = sp.generate_plot_function(spec, sp.layer_table(table, spec))
        return [line for line in source.splitlines() if '"layers"' not in line]

    assert code(own) == code(whole)
    assert any("hue=" in line and "session" in line for line in code(own))


def test_the_rail_is_told_an_unticked_colour_key_paints_nothing(table):
    spec = PlotSpec(layers=[_line(group_by=["subject"], colour_by="session")], figure_level="subject")
    (layer,) = sp.capabilities(spec, sp.layer_table(table, spec))["layers"]
    told = layer["group_by"]
    assert told["unpainted"] == "session" and told["averages"] == ["session", "trial"]
    assert told["marks_text"] == (
        "Each line is the mean over session, trial. Colour by session paints nothing: "
        "each mark mixes its levels. Tick session in Group by to colour by it."
    )
    plain = PlotSpec(layers=[_line(group_by=["subject", "session"], colour_by="session")], figure_level="subject")
    (layer,) = sp.capabilities(plain, sp.layer_table(table, plain))["layers"]
    assert layer["group_by"]["unpainted"] is None


@pytest.mark.parametrize("figure_level", ["subject", "session", "trial"])
@pytest.mark.parametrize("colour", KEYS)
def test_no_colour_key_is_refused_at_any_figure_level(table, figure_level, colour):
    """Seen in the browser (2026-12-12): colouring by a key at or above the
    figure's level raised "color=... is not a grouping layer" (10 of 16
    pairs on a four-key table). Colour is paint: never a reason to refuse."""
    spec = PlotSpec(layers=[_line(colour_by=colour)], figure_level=figure_level)
    figures = _figures(table, spec)
    # A line layer draws every record by default, so every key splits its
    # marks (inside the figure or by making the figures) and can paint them.
    assert {figure.color_factor for figure in figures} == {colour}


def test_a_figure_key_keeps_its_colour_from_one_figure_to_the_next(table):
    spec = PlotSpec(layers=[_line(colour_by="session")], figure_level="session")
    figures = _figures(table, spec)
    assert {tuple(figure.color_order) for figure in figures} == {tuple(sorted(SESSIONS))}
    painted = {}
    for figure in figures:
        colours = {t["line"]["color"] for t in _plotly(figure)["data"] if (t.get("line") or {}).get("color")}
        assert len(colours) == 1, "one level in a figure, one colour"
        painted[str(figure.figure_key["session"])] = colours.pop()
    assert len({painted[e] for e in SESSIONS}) == len(SESSIONS), painted


def test_a_panel_key_paints_each_panel(table):
    from scistackplot import Role

    spec = PlotSpec(
        layers=[_line(group_by=["subject", "session"], colour_by="session")],
        figure_level="subject",
        roles={"session": Role.FACET},
    )
    figure = _figures(table, spec)[0]
    assert figure.color_factor == "session" and [p.title for p in figure.panels] == sorted(SESSIONS)
    assert [sorted(set(p.frame["__color"])) for p in figure.panels] == [[e] for e in sorted(SESSIONS)]


# --- every consumer agrees on what paints a layer --------------------------------
# The figure's colour (PlotSpec.color) and a layer's own (Layer.colour_by) are
# two settings with one rule between them (partition.colour_of). These pin
# that the DRAWN figure, the CAPABILITIES the rail reads and the EXPORTED
# code all follow that rule: a consumer reading the figure's colour directly
# would paint by the wrong key without any error (checked 2026-12-12).


def _hue_of(code: str) -> list[str]:
    import re

    return re.findall(r"hue='([^']+)'", code)


@pytest.mark.parametrize("kind, variable", [(PlotKind.BAR, "Step"), (PlotKind.LINE, "Knee")])
@pytest.mark.parametrize("own, painted", [("session", "session"), (None, "trial")])
def test_the_figure_the_rail_and_the_exported_code_agree_on_the_colour(table, kind, variable, own, painted):
    from scistackplot.export.codegen import generate_plot_function

    layer = Layer("A", kind, {"value": Slot(variable)}, **({"colour_by": own} if own else {}))
    spec = PlotSpec(layers=[layer], color="trial", figure_level="subject")
    stacked = sp.layer_table(table, spec)
    figure = sp.resolve(spec, stacked)[0]
    caps = sp.capabilities(spec, stacked, schema_keys=KEYS)
    # A bar per session averages the trials, so the figure's `trial` colour
    # paints nothing on it (colour never splits the marks).
    if kind is PlotKind.BAR and own is None:
        painted = None
    assert figure.color_factor == painted
    assert caps["grouping"]["color"] == painted
    assert caps["marks"][0]["color"] == painted
    assert set(_hue_of(generate_plot_function(spec, stacked))) == ({painted} if painted else set())


def test_a_second_layer_painted_differently_is_named_as_not_exported(table):
    """Two layers with different colours are two reduction groups. The rail
    reports each one's colour; the exported code draws the first group only
    and SAYS so, naming the layer it leaves out."""
    from scistackplot.export.codegen import generate_plot_function

    spec = PlotSpec(
        layers=[
            _bar(group_by=["subject", "session", "trial"]),
            Layer("B", PlotKind.BAR, {"value": Slot("Step")}, colour_by="session"),
        ],
        color="trial", figure_level="subject",
    )
    stacked = sp.layer_table(table, spec)
    caps = sp.capabilities(spec, stacked, schema_keys=KEYS)
    assert [mark["color"] for mark in caps["marks"]] == ["trial", "session"]
    code = generate_plot_function(spec, stacked)
    assert "# NOT DRAWN by this code: layer(s) 'B'" in code
    assert set(_hue_of(code)) == {"trial"}
