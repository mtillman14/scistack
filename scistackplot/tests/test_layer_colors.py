"""Each layer is coloured on its own, with the user's hex codes (2026-12-09).

A plot of several layers paints by the ``Layer`` factor: one colour per
layer. A layer's own ``colour`` (or a pin in ``PlotSpec.colors["Layer"]``,
written by Appearance › Colours from ``layout.meta.colorable``) sets its hex,
the same lookup any other factor uses (docs/claude/plot-colors.md;
``compile_spec`` folds ``Layer.colour`` into it). This pins that the hex
reaches the preview (plotly), the matplotlib render, the exported code and
the colorable report, whether the layers have their own panels or share one.
"""

from __future__ import annotations

import matplotlib

matplotlib.use("Agg")

import numpy as np
import pandas as pd
import pytest
from matplotlib.colors import to_hex

from scistackplot import LAYER_FACTOR, Layer, LongTable, PlotKind, PlotSpec, Slot, generate_plot_function, resolve
from scistackplot.render import render_matplotlib, render_plotly

LEVELS = ["subject", "condition", "trial"]
PINS = {"Knee": "#ff0000", "Hip": "#00aa00"}


@pytest.fixture
def table() -> LongTable:
    rows = [
        {"subject": s, "condition": "pre", "trial": t,
         "Knee": list(np.linspace(0, 1, 5)), "Hip": list(np.linspace(1, 2, 5))}
        for s in ["01", "02"]
        for t in ["1", "2"]
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=["Knee", "Hip"],
        name="Knee", schema_levels=LEVELS,
    )


def _spec(hip_panel, colours=None, color=None) -> PlotSpec:
    colours = dict(PINS) if colours is None else colours
    return PlotSpec(
        layers=[
            Layer("Knee", PlotKind.LINE, {"value": Slot("Knee")}, colour=colours.get("Knee")),
            Layer("Hip", PlotKind.LINE, {"value": Slot("Hip")}, panel=hip_panel, colour=colours.get("Hip")),
        ],
        figure_level="subject",
        color=color,
    )


def _plotly_colours(figure) -> set[str]:
    fig = render_plotly(figure)
    return {t["line"]["color"].lower() for t in fig["data"] if t.get("hovertext") and t.get("line")}


def _mpl_colours(figure) -> set[str]:
    fig = render_matplotlib(figure)
    fig = fig[0] if isinstance(fig, tuple) else fig
    return {to_hex(line.get_color()) for ax in fig.axes for line in ax.get_lines() if line.get_gid() != "reference"}


@pytest.mark.parametrize("hip_panel", [None, "Knee"], ids=["own panels", "shared panel"])
def test_each_layer_takes_its_pinned_hex(table, hip_panel):
    spec = _spec(hip_panel)
    figures = resolve(spec, table)
    assert len(figures) == 2, "one figure per subject"
    for figure in figures:
        assert _plotly_colours(figure) == set(PINS.values())
        assert _mpl_colours(figure) == set(PINS.values())
    colorable = render_plotly(figures[0])["layout"]["meta"]["colorable"]
    (entry,) = [e for e in colorable if e["role"] == "colour"]
    assert entry["key"] == LAYER_FACTOR
    assert {lvl["raw"]: (lvl["hex"].lower(), lvl["origin"]) for lvl in entry["levels"]} == {
        name: (hex_, "plot") for name, hex_ in PINS.items()
    }
    source = generate_plot_function(spec, table)
    assert all(hex_ in source for hex_ in PINS.values()), "the export paints the same hex"


def test_one_pinned_layer_never_moves_the_other(table):
    spec = _spec(None, colours={"Hip": "#00aa00"})
    unpinned = _plotly_colours(resolve(_spec(None, colours={}), table)[0])
    pinned = _plotly_colours(resolve(spec, table)[0])
    assert "#00aa00" in pinned
    assert len(pinned & unpinned) == 1, "Knee keeps its palette colour"


def test_colouring_by_a_schema_key_replaces_layer_colours(table):
    """One colour channel: a chosen key paints instead (the GUI says so)."""
    figure = resolve(_spec(None, color="trial"), table)[0]
    colorable = render_plotly(figure)["layout"]["meta"]["colorable"]
    assert [e["key"] for e in colorable if e["role"] == "colour"] == ["trial"]
