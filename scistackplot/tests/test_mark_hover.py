"""A tooltip names the keys of the values it lists (``render.base.mark_hover``).

The user's report (2026-12-13): a line's tooltip read ``RHAM | 1 | R``, the
levels with no key. It now reads ``trial=1; Gait.side=R; ColName=RHAM`` (the
keys in the order the line's id nests them, outermost first). One
owner writes the text for a line, a band, a mark on a tick, a spaghetti line
and the "Show sample" points, so they cannot drift apart.

The gait table: ``EMG`` has a column per sided muscle (``ColName``), recorded
per trial and cycle, and ``side`` is a column of another variable (``Gait``).
"""

from __future__ import annotations

import logging
from dataclasses import replace

import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot, render_plotly, resolve
from scistackplot.model.spec import Alias, FactorVariable, Role
from scistackplot.reduce.layers import build_layer_table
from scistackplot.render.base import HOVER_SEPARATOR, mark_hover, sample_hover
from scistackplot.sources.base import with_grouping_labels
from scistackplot.text.aliases import DisplayText

COLUMNS = ["LHAM", "RHAM"]
TRIALS, CYCLES = ["1", "2"], ["1", "2"]
N = 3
SIDE = FactorVariable("Gait", "side")


def _side(cycle: str) -> str:
    return "L" if int(cycle) % 2 else "R"


def _emg() -> LongTable:
    rows = [
        {
            "subject": "01", "trial": t, "cycle": c, "side": _side(c),
            "ColName": column, "EMG": [float(10 * COLUMNS.index(column) + int(c))] * N,
        }
        for t in TRIALS for c in CYCLES for column in COLUMNS
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=["subject", "trial", "side", "cycle", "ColName"], measures=["EMG"],
        name="EMG", schema_levels=["subject", "trial", "side", "cycle"], field_factors=["ColName"],
    )


def table_for(variable, groupings):
    return with_grouping_labels(_emg(), groupings)


def _lines(payload) -> list[dict]:
    return [t for t in payload["data"] if t.get("mode") == "lines" and t.get("hovertext")]


# --- the owner ---------------------------------------------------------------------


def _figure(**fields):
    """A bare resolved figure: only what ``mark_hover`` reads."""
    spec = PlotSpec(layers=[Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")})], figure_level="subject")
    table = build_layer_table(spec, table_for)
    figure = resolve(spec, table)[0]
    return replace(figure, **fields)


def test_a_series_id_is_read_as_its_keys_outermost_first():
    figure = _figure(series_keys=["trial", "side"])
    assert mark_hover(figure, series_id="1 | R") == "trial=1; side=R"


def test_the_panels_keys_come_first_then_the_tick_then_the_series():
    figure = _figure(series_keys=["trial"], x_layers=["side", "cycle"])
    # The leaf separator is the axis's own; ask the owner for it.
    from scistackplot.text.xaxis import LEAF_SEPARATOR

    text = mark_hover(figure, panel_key={"ColName": "RHAM"}, x=f"L{LEAF_SEPARATOR}1", series_id="2")
    assert text == "ColName=RHAM; side=L; cycle=1; trial=2"


def test_one_x_layer_is_its_level_and_no_x_layer_is_left_out():
    assert mark_hover(_figure(x_layers=["session"]), x="pre") == "session=pre"
    assert mark_hover(_figure(x_layers=[]), x=3.5) == "3.5", "a number line: the value as it is"
    assert mark_hover(_figure()) == ""
    assert mark_hover(_figure(series_keys=["trial"]), series_id=None) == ""


def test_a_key_is_called_what_the_figure_calls_it():
    """An alias first, then the table's own name for a joined column, then
    the key itself; a level reads as the figure draws it."""
    text = DisplayText(
        names={"trial": ("Trial number", "plot")},
        levels={"side": {"R": ("Right", "plot")}},
        displays={"side": "Gait.side"},
    )
    figure = _figure(series_keys=["trial", "side", "cycle"], text=text)
    assert mark_hover(figure, series_id="1 | R | 2") == "Trial number=1; Gait.side=Right; cycle=2"
    assert text.key("side") == "Gait.side" and text.key("trial") == "Trial number" and text.key("cycle") == "cycle"


def test_an_alias_for_a_joined_column_wins_over_its_qualified_name():
    text = DisplayText(names={"Gait.side": ("Leg", "plot")}, keys={"side": ("Gait.side", "side")}, displays={"side": "Gait.side"})
    assert mark_hover(_figure(series_keys=["side"], text=text), series_id="R") == "Leg=R"


def test_the_layer_in_front_of_a_mixed_tables_id_is_named():
    figure = _figure(series_keys=["trial", "side"])
    assert mark_hover(figure, series_id="EMG | 1 | R") == "Layer=EMG; trial=1; side=R"


def test_an_id_that_does_not_split_into_its_keys_is_shown_as_it_is(caplog):
    figure = _figure(series_keys=["trial", "side"])
    with caplog.at_level(logging.DEBUG):
        assert mark_hover(figure, panel_key={"ColName": "RHAM"}, series_id="a | b | c | d") == "ColName=RHAM; a | b | c | d"
    assert "[hover] series id 'a | b | c | d' does not split into ['trial', 'side']" in caplog.text
    # No keys known at all (a figure built by hand): the id, unnamed.
    assert mark_hover(_figure(series_keys=[]), series_id="1 | R") == "1 | R"


def test_one_key_whose_level_holds_the_separator_keeps_its_whole_level():
    figure = _figure(series_keys=["condition"])
    assert mark_hover(figure, series_id="a | b | c") == "condition=a | b | c"


def test_sample_points_name_their_keys_the_same_way():
    text = DisplayText(displays={"side": "Gait.side"})
    figure = _figure(sample_shown=["trial", "side", "absent"], text=text)
    rows = pd.DataFrame({"trial": ["1", "2"], "side": ["L", "R"], "y": [1.0, 2.0]})
    assert sample_hover(rows, figure) == ["trial=1; Gait.side=L", "trial=2; Gait.side=R"]
    assert sample_hover(rows, _figure(sample_shown=[])) == ["", ""]
    assert HOVER_SEPARATOR == "; "


# --- the user's tooltip ------------------------------------------------------------


def test_a_lines_tooltip_names_every_key_of_the_line():
    """``1 | R | RHAM`` is now ``trial=1; Gait.side=R; ColName=RHAM``: every
    value beside its key, in the order the id nests them."""
    spec = PlotSpec(
        layers=[Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, group_by=["trial", "side"])],
        factor_variables=[SIDE],
        figure_level="subject",
        roles={"ColName": Role.GROUP},
    )
    table = build_layer_table(spec, table_for)
    (figure,) = resolve(spec, table)
    texts = {t["hovertext"] for t in _lines(render_plotly(figure))}
    assert "trial=1; Gait.side=R; ColName=RHAM" in texts, texts
    assert len(texts) == len(COLUMNS) * len(TRIALS) * 2, "one tooltip per line, all different"
    assert all(" | " not in text for text in texts), texts
    for text in texts:
        assert [pair.split("=")[0] for pair in text.split("; ")] == ["trial", "Gait.side", "ColName"]


def test_a_panels_keys_are_in_the_tooltip_of_every_line_in_it():
    """One panel per column: the line's own id no longer says which column,
    so the tooltip takes it from the panel."""
    spec = PlotSpec(
        layers=[Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, group_by=["trial", "side"])],
        factor_variables=[SIDE],
        figure_level="subject",
    )
    table = build_layer_table(spec, table_for)
    (figure,) = resolve(spec, table)
    assert [panel.key for panel in figure.panels] == [{"ColName": "LHAM"}, {"ColName": "RHAM"}]
    texts = {t["hovertext"] for t in _lines(render_plotly(figure))}
    assert texts == {
        f"ColName={column}; trial={trial}; Gait.side={side}"
        for column in COLUMNS for trial in TRIALS for side in ("L", "R")
    }


def test_an_averaged_key_is_not_in_the_tooltip():
    """One line per trial: the mean over side and cycle has no one side."""
    spec = PlotSpec(
        layers=[Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, group_by=["trial"])],
        factor_variables=[SIDE],
        figure_level="subject",
    )
    table = build_layer_table(spec, table_for)
    (figure,) = resolve(spec, table)
    texts = {t["hovertext"] for t in _lines(render_plotly(figure))}
    assert texts == {f"ColName={column}; trial={trial}" for column in COLUMNS for trial in TRIALS}


def test_an_alias_reaches_the_tooltip():
    spec = PlotSpec(
        layers=[Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, group_by=["trial", "side"])],
        factor_variables=[SIDE],
        figure_level="subject",
        aliases={"Gait.side": Alias(name="Leg", levels={"R": "Right"}), "trial": Alias(name="Trial")},
    )
    table = build_layer_table(spec, table_for)
    (figure,) = resolve(spec, table)
    texts = {t["hovertext"] for t in _lines(render_plotly(figure))}
    assert "ColName=RHAM; Trial=1; Leg=Right" in texts, texts


def test_a_bar_on_nested_ticks_names_each_tick_key():
    scalars = _emg().frame.assign(EMG=lambda f: f["EMG"].map(lambda v: v[0]))
    table = LongTable.from_frame(
        scalars[scalars["ColName"] == "RHAM"].drop(columns="ColName"),
        factors=["subject", "trial", "side", "cycle"], measures=["EMG"], name="EMG",
        schema_levels=["subject", "trial", "side", "cycle"],
    )
    spec = PlotSpec(
        # "Show sample" makes the axis positional, which is when a bar's
        # tooltip has to say which tick it is.
        layers=[
            Layer(
                "EMG", PlotKind.BAR, {"value": Slot("EMG")}, group_by=["trial", "side"],
                show_sample=["cycle"],
            )
        ],
        factor_variables=[SIDE],
        figure_level="subject",
    )
    built = build_layer_table(spec, lambda variable, groupings: with_grouping_labels(table, groupings))
    (figure,) = resolve(spec, built)
    payload = render_plotly(figure)
    bars = [t for t in payload["data"] if t["type"] == "bar"]
    assert bars, [t["type"] for t in payload["data"]]
    shown = {text for bar in bars for text in bar["customdata"]}
    assert shown == {f"trial={t}; Gait.side={s}" for t in TRIALS for s in ("L", "R")}, shown
    points = [t for t in payload["data"] if t["type"] == "scatter" and t.get("customdata")]
    assert points, "the sample overlay"
    for text in (text for t in points for text in t["customdata"]):
        assert text.startswith("trial=") and "; cycle=" in text and "<br>" not in text, text


@pytest.mark.parametrize("summary_group", [["trial"], []])
def test_a_band_names_the_keys_it_is_split_by(summary_group):
    """A mean ± spread: its id is the keys it is split by, nothing averaged."""
    spec = PlotSpec(
        layers=[Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, group_by=summary_group)],
        figure_level="subject",
        roles={"ColName": Role.GROUP},
    )
    table = build_layer_table(spec, table_for)
    (figure,) = resolve(spec, table)
    texts = {t["hovertext"] for t in _lines(render_plotly(figure))}
    expected = (
        {f"trial={t}; ColName={c}" for c in COLUMNS for t in TRIALS}
        if summary_group else {f"ColName={c}" for c in COLUMNS}
    )
    assert texts == expected
