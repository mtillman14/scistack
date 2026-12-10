"""Reduction groups overlaid (``reduce.compose``; plan-plot-per-layer-reduction).

A band averaged over trials and a scatter of every trial reduce differently, so
they are two reduction groups: each resolved on its own, overlaid by figure
and panel. These pin the mechanics on an in-memory table; the real-data
workflow is ``scistackplotdb/tests/test_layers_compose.py``.
"""

from __future__ import annotations

from dataclasses import replace

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot, resolve
from scistackplot.model.compiled import compile_spec, reduction_groups
from scistackplot.reduce.resolve import resolve_one

LEVELS = ["subject", "trial"]
SAMPLES = 5


@pytest.fixture
def table() -> LongTable:
    rng = np.random.default_rng(3)
    rows = [
        {
            "subject": s,
            "trial": t,
            "Knee": list(np.linspace(0, 1, SAMPLES) + rng.normal(0, 0.1)),
            "Mass": 70.0 + int(t),
            "Speed": 1.0 + 0.1 * int(t),
        }
        for s in ["01", "02"]
        for t in ["1", "2", "3"]
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows),
        factors=LEVELS,
        measures=["Knee", "Mass", "Speed"],
        name="Knee",
        schema_levels=LEVELS,
    )


BAND = Layer("Band", PlotKind.BAND, {"value": Slot("Knee")}, summary=True)
POINTS = Layer("Points", PlotKind.SCATTER, {"x": Slot("Mass"), "y": Slot("Speed")})


def _spec(*layers: Layer) -> PlotSpec:
    return PlotSpec(layers=list(layers or (BAND, POINTS)), figure_level="subject")


def test_a_band_and_a_scatter_are_two_groups_compiled_as_lead_plus_overlay():
    spec = _spec()
    assert [[l.name for l in g] for g in reduction_groups(spec)] == [["Band"], ["Points"]]
    compiled = compile_spec(spec)
    assert compiled.drawn_layer_names == ["Band"] and compiled.summary
    (overlay,) = compiled.overlays
    assert overlay.drawn_layer_names == ["Points"] and not overlay.summary
    assert compiled.composed and overlay.composed
    # Every group's source is the whole plot (saving, codegen, the GUI echo).
    assert compiled.source is spec and overlay.source is spec


def test_each_figure_overlays_both_groups_in_one_panel(table):
    spec = _spec()
    figures = resolve(spec, sp.layer_table(table, spec))
    assert [str(f.figure_key["subject"]) for f in figures] == ["01", "02"]
    for figure in figures:
        (panel,) = figure.panels
        assert [layer.name for layer in panel.layers] == ["Band", "Points"]
        band, points = panel.layers
        assert len(band.frame) == SAMPLES, "the trials averaged: one row per sample"
        assert len(points.frame) == 3, "one point per trial"
        # One colour per layer, counted over the whole figure.
        assert figure.color_order == ["Band", "Points"]
        assert all(part.figure.color_order == ["Band", "Points"] for part in panel.parts)


def test_resolve_one_builds_the_same_figure_as_resolve(table):
    spec = _spec()
    stacked = sp.layer_table(table, spec)
    every = resolve(spec, stacked)
    one, labels, position = resolve_one(spec, stacked, 1)
    assert position == 1 and len(labels) == 2
    assert one.figure_key == every[1].figure_key
    assert [l.name for l in one.panels[0].layers] == ["Band", "Points"]
    for got, want in zip(one.panels[0].layers, every[1].panels[0].layers, strict=True):
        pd.testing.assert_frame_equal(got.frame.reset_index(drop=True), want.frame.reset_index(drop=True))


def test_a_layer_given_its_own_panel_gets_one(table):
    spec = _spec(BAND, replace(POINTS, panel="Points"))
    (figure, *_) = resolve(spec, sp.layer_table(table, spec))
    assert len(figure.panels) == 2
    assert [[l.name for l in p.layers] for p in figure.panels] == [["Band"], ["Points"]]
    assert figure.grid_rows * figure.grid_cols >= 2


def test_both_renderers_draw_every_group(table):
    spec = _spec()
    (figure, *_) = resolve(spec, sp.layer_table(table, spec))
    drawn = sp.render_matplotlib(figure)
    try:
        ax = drawn.axes[0]
        assert ax.collections, "the band's fill and the scatter's points"
        assert len({tuple(np.round(c.get_facecolor()[0][:3], 3)) for c in ax.collections if len(c.get_facecolor())}) >= 2
    finally:
        plt.close(drawn)
    plotly = sp.render_plotly(figure)
    names = {trace.get("name") for trace in plotly["data"]}
    assert {"Band", "Points"} <= names


def test_one_group_is_never_composed(table):
    """Two lines alike stack and reduce together, as they always did."""
    knee2 = Layer("Knee 2", PlotKind.LINE, {"value": Slot("Knee")})
    knee = Layer("Knee", PlotKind.LINE, {"value": Slot("Knee")})
    spec = _spec(knee, knee2)
    assert len(reduction_groups(spec)) == 1
    assert compile_spec(spec).overlays == []
    (figure, *_) = resolve(spec, sp.layer_table(table, spec))
    assert all(not panel.parts for panel in figure.panels)


def test_capabilities_describe_every_group(table):
    spec = _spec()
    report = sp.capabilities(spec, sp.layer_table(table, spec))
    rows = {entry["name"]: entry for entry in report["layers"]}
    assert rows["Band"]["drawn"] and rows["Points"]["drawn"]
    assert rows["Points"]["rows"] == 6, "counted from its own group's table"
    assert [rows["Band"]["group"], rows["Points"]["group"]] == [0, 1]
    marks = {mark["variable"]: mark for mark in report["marks"]}
    assert marks["Band"]["summary"] and not marks["Points"]["summary"]



def test_save_data_writes_every_group(table, caplog):
    """Stage 6: Save data holds each group's plotted rows, told apart by Layer."""
    import logging

    strips = Layer("Strips", PlotKind.STRIP, {"value": Slot("Mass")})
    spec = _spec(strips, POINTS)
    assert len(reduction_groups(spec)) == 2
    frame = sp.plot_data(spec, sp.layer_table(table, spec))
    assert set(frame[sp.LAYER_FACTOR]) == {"Strips", "Points"}
    assert (frame[sp.LAYER_FACTOR] == "Points").sum() == 6, "every trial's point"
    assert (frame[sp.LAYER_FACTOR] == "Strips").sum() == 6, "every trial's mass"

    # A group that cannot be saved (the 1-D band) is left out, with its reason.
    spec = _spec()
    with caplog.at_level(logging.WARNING):
        frame = sp.plot_data(spec, sp.layer_table(table, spec))
    assert set(frame[sp.LAYER_FACTOR]) == {"Points"}
    assert "[plot-data] group 0 ['Band'] not written" in caplog.text


def test_export_code_says_which_layers_it_does_not_draw(table, caplog):
    """Stage 6 (80/20): the code draws the lead group and names the rest."""
    import logging

    from scistackplot.export.codegen import generate_plot_function

    spec = _spec()
    with caplog.at_level(logging.WARNING):
        code = generate_plot_function(spec, sp.layer_table(table, spec))
    assert "# NOT DRAWN by this code: layer(s) 'Points'" in code
    assert "[codegen] layers ['Points'] are reduced apart" in caplog.text
    compile(code, "<generated>", "exec")
