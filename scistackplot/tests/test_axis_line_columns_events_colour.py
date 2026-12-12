"""Axis lines: a column selection, a finer variable, a colour of their own
(plan-axis-line-columns-events-colour, stages 0-3).

The user's figure (2026-12-12): ``FilteredEMG`` per trial as a line, and
``SegmentedEMG.startHSidx`` (one heel-strike sample index per CYCLE record,
in a table that also holds traces and a text column ``Side``) as vertical
lines on it, the L rows one colour and the R rows another. Before this plan
the axis line ignored the Columns selection, kept one cycle per trial without
a word, and could only take its trace's colour.
"""

from __future__ import annotations

import logging
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import FactorVariable, Layer, LongTable, PlotKind, PlotSpec, Slot, resolve
from scistackplot.model import slots as slot_rules
from scistackplot.reduce.layers import build_layer_table
from scistackplot.reduce.reference import EVENTS_AVERAGED, colour_column

TRIAL_KEYS = ["subject", "trial"]
CYCLE_KEYS = ["subject", "trial", "cycle"]
SUBJECTS = ["01", "02"]
TRIALS = ["1", "2"]
#: cycle -> (heel strike index, side), the same in every trial.
CYCLES = {"1": (10.0, "L"), "2": (25.0, "R"), "3": (40.0, "L")}
GENDER = {"01": "F", "02": "M"}


def _emg() -> LongTable:
    rows = [
        {"subject": s, "trial": t, "Emg": list(np.linspace(0, 1, 50))}
        for s in SUBJECTS for t in TRIALS
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=TRIAL_KEYS, measures=["Emg"], name="Emg", schema_levels=TRIAL_KEYS,
    )


def _segmented(groupings) -> LongTable:
    """A table-valued variable per cycle, melted as scidb melts one: a row
    per column under ``ColName``, the text column ``Side`` carried on each
    row when asked for as a grouping (``FactorVariable.is_own_column``)."""
    rows = []
    for s in SUBJECTS:
        for t in TRIALS:
            for cycle, (strike, side) in CYCLES.items():
                base = {"subject": s, "trial": t, "cycle": cycle, "Side": side, "Gender": GENDER[s]}
                rows.append({**base, "ColName": "startHSidx", "Segmented": strike})
                rows.append({**base, "ColName": "trace", "Segmented": list(np.linspace(0, 1, 1635))})
    extra = [g.factor_name for g in groupings]
    frame = pd.DataFrame(rows)[[*CYCLE_KEYS, *extra, "ColName", "Segmented"]]
    return LongTable.from_frame(
        frame, factors=[*CYCLE_KEYS, *extra, "ColName"], measures=["Segmented"], name="Segmented",
        schema_levels=CYCLE_KEYS, field_factors=["ColName"],
    )


def table_for(variable, groupings):
    return _emg() if variable == "Emg" else _segmented(groupings)


LINE = Layer("Emg", PlotKind.LINE, {"value": Slot("Emg")})


def _strikes(*, columns=("startHSidx",), colour_by=None) -> Layer:
    slot = Slot("Segmented", columns=tuple(columns) if columns else None)
    return Layer("Strikes", PlotKind.AXIS_LINE, {"value": slot}, axis="x", colour_by=colour_by)


def _spec(strikes: Layer, *, summary: bool = False, level: str = "trial") -> PlotSpec:
    return PlotSpec(layers=[replace(LINE, summary=summary), strikes], figure_level=level)


def _marks(figure):
    return [m for panel in figure.panels for m in panel.references]


# --- Stage 1: the Columns selection ------------------------------------------


def test_the_selected_column_is_the_one_drawn():
    spec = _spec(_strikes())
    stacked = build_layer_table(spec, table_for)
    assert not stacked.layer_notes.get("Strikes"), stacked.layer_notes
    figures = resolve(spec, stacked)
    assert len(figures) == len(SUBJECTS) * len(TRIALS)
    for figure in figures:
        assert sorted(m.value for m in _marks(figure)) == sorted(v for v, _ in CYCLES.values())


def test_without_a_selection_several_columns_are_refused_by_name(caplog):
    spec = _spec(_strikes(columns=None))
    with caplog.at_level(logging.WARNING):
        stacked = build_layer_table(spec, table_for)
    (note,) = stacked.layer_notes["Strikes"]
    assert "2 columns (startHSidx, trace)" in note and "under Columns" in note
    assert "axis line Strikes not drawn" in caplog.text
    assert all(not _marks(f) for f in resolve(spec, stacked))


def test_a_trace_column_is_over_the_cap_and_says_so():
    spec = _spec(_strikes(columns=("trace",)))
    stacked = build_layer_table(spec, table_for)
    (note,) = stacked.layer_notes["Strikes"]
    assert f"at most {slot_rules.MAX_EVENT_LINES} per record" in note


# --- Stage 2: a variable finer than the rows it is drawn on ------------------


def test_every_cycle_of_a_trial_draws_its_line_and_nothing_is_dropped(caplog):
    spec = _spec(_strikes())
    with caplog.at_level(logging.INFO):
        stacked = build_layer_table(spec, table_for)
    assert "gathered 12 record(s)" in caplog.text
    assert "record(s) dropped" not in caplog.text
    cells = stacked.frame["Segmented"]
    assert all(list(cell) == [10.0, 25.0, 40.0] for cell in cells)
    assert stacked.measure("Segmented").keys == TRIAL_KEYS


def test_a_finer_variable_under_a_summary_is_refused_with_the_reason():
    spec = _spec(_strikes(), summary=True, level="subject")
    stacked = build_layer_table(spec, table_for)
    figures = resolve(spec, stacked)
    assert all(not _marks(f) for f in figures)
    (report,) = sp.capabilities(spec, stacked)["references"]
    assert report["problem"] == EVENTS_AVERAGED.format(variable="Segmented")


def test_an_ungathered_finer_join_says_how_many_records_it_dropped(caplog):
    """Stage 0: ``join_reference`` itself never loses records silently."""
    from scistackplot.reduce.reference import join_reference

    values = pd.DataFrame(
        [{"subject": "01", "trial": "1", "cycle": c, "Strike": v} for c, (v, _) in CYCLES.items()]
    )
    with caplog.at_level(logging.WARNING):
        join_reference(_emg(), "Strike", CYCLE_KEYS, values)
    assert "2 of 3 record(s) dropped" in caplog.text


def test_the_cap_counts_the_gathered_events_per_row():
    assert slot_rules.MAX_EVENT_LINES == 1000


# --- Stage 3: colour by a factor of the line's own ---------------------------


@pytest.mark.parametrize(
    "colour_by, factor, expected",
    [
        (FactorVariable("Segmented", "Side"), "Side", {10.0: "L", 25.0: "R", 40.0: "L"}),
        ("cycle", "cycle", {10.0: "1", 25.0: "2", 40.0: "3"}),
    ],
    ids=["own column", "schema key"],
)
def test_each_line_is_coloured_by_its_own_label(colour_by, factor, expected):
    spec = _spec(_strikes(colour_by=colour_by))
    stacked = build_layer_table(spec, table_for)
    assert not stacked.layer_notes.get("Strikes"), stacked.layer_notes
    assert colour_column("Segmented") in stacked.frame.columns
    for figure in resolve(spec, stacked):
        marks = _marks(figure)
        assert {m.value: m.color_level for m in marks} == expected
        assert {m.color_factor for m in marks} == {factor}
        colours = figure.reference_colors[factor]
        assert len(set(colours.values())) == len(set(expected.values()))


def test_another_variable_colours_the_lines_and_keeps_one_colour_per_level_in_every_figure():
    spec = _spec(_strikes(colour_by=FactorVariable("Gender")))
    stacked = build_layer_table(spec, table_for)
    figures = resolve(spec, stacked)
    palettes = {tuple(sorted(f.reference_colors["Gender"].items())) for f in figures}
    assert len(palettes) == 1, "F and M keep their colour in every figure"
    for figure in figures:
        assert {m.color_level for m in _marks(figure)} == {GENDER[str(figure.figure_key["subject"])]}


def test_a_pinned_colour_wins_under_the_columns_qualified_name():
    spec = _spec(_strikes(colour_by=FactorVariable("Segmented", "Side")))
    spec = replace(spec, colors={"Segmented.Side": {"R": "#ff0000"}})
    (figure, *_) = resolve(spec, build_layer_table(spec, table_for))
    assert figure.reference_colors["Side"]["R"] == "#ff0000"
    assert figure.reference_colors["Side"]["L"] != "#ff0000"


def test_a_colour_the_variable_lacks_is_noted_and_the_lines_still_draw(caplog):
    spec = _spec(_strikes(colour_by="session"))
    with caplog.at_level(logging.WARNING):
        stacked = build_layer_table(spec, table_for)
    (note,) = stacked.layer_notes["Strikes"]
    assert "no 'session' to colour its lines by" in note and "drawn uncoloured" in note
    (figure, *_) = resolve(spec, stacked)
    assert len(_marks(figure)) == len(CYCLES)
    assert not figure.reference_colors


def test_colour_by_survives_the_wire():
    for colour_by in (FactorVariable("Segmented", "Side"), "cycle", None):
        layer = _strikes(colour_by=colour_by)
        assert Layer.from_dict(layer.to_dict()).colour_by == colour_by
    assert "colour_by" not in _strikes().to_dict()


def test_both_renderers_paint_each_line_and_list_the_levels():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.colors as mcolors
    import matplotlib.pyplot as plt

    spec = _spec(_strikes(colour_by=FactorVariable("Segmented", "Side")))
    (figure, *_) = resolve(spec, build_layer_table(spec, table_for))
    colours = figure.reference_colors["Side"]
    drawn = sp.render_matplotlib(figure)
    try:
        lines = [l for ax in drawn.axes for l in ax.get_lines() if l.get_gid() == "reference"]
        by_x = {float(l.get_xdata()[0]): mcolors.to_hex(l.get_color()) for l in lines}
        assert by_x == {v: colours[side].lower() for v, side in CYCLES.values()}
        texts = [t.get_text() for legend in drawn.legends for t in legend.get_texts()]
        assert texts == ["Side: L", "Side: R"]
    finally:
        plt.close(drawn)
    plotly = sp.render_plotly(figure)
    shapes = [s for s in plotly["layout"]["shapes"] if s["name"].startswith("reference:")]
    assert {s["x0"]: s["line"]["color"] for s in shapes} == {v: colours[side] for v, side in CYCLES.values()}
    assert [t["name"] for t in plotly["data"] if t.get("legendgroup") == "reference"] == ["Side: L", "Side: R"]
