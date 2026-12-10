"""Which panel each layer draws in (layers plan, Stage 5; decision 9).

Under a plot level a layer is drawn on top of the FIRST layer unless
``Layer.panel`` names another layer (whose panel it then shares) or itself (a
panel of its own): user decision D1, 2026-12-10. Before, the default was a
panel of its own. A layer that cannot share (declared
units differ) is refused there, kept in its own panel, and the reason rides in
``capabilities()["panels"]["conflicts"]``. An undeclared unit is "unknown" and
allowed. Without a plot level nothing changes. ``reduce.panel_assignment`` is
the one owner.
"""

from __future__ import annotations

import logging
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from scistackplot import LAYER_FACTOR, Layer, LongTable, PlotKind, PlotSpec, Role, Slot, capabilities, layer_table, resolve
from scistackplot.model.roles import complete_assignment
from scistackplot.reduce.panel_assignment import PANEL_FACTOR, with_panels

LEVELS = ["subject", "condition", "trial"]
VARIABLES = ["Knee", "Hip", "Force"]


@pytest.fixture
def table() -> LongTable:
    rows = [
        {
            "subject": s, "condition": c, "trial": t,
            **{v: list(np.linspace(0, 1, 5) + 10 * i) for i, v in enumerate(VARIABLES)},
        }
        for s in ["01", "02"]
        for c in ["pre", "post"]
        for t in ["1", "2"]
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=VARIABLES, name="Knee", schema_levels=LEVELS,
    )


def _with_units(table, units):
    return replace(table, units_source=lambda: dict(units))


def _layer(name, panel=None) -> Layer:
    return Layer(name, PlotKind.LINE, {"value": Slot(name)}, panel=panel)


def _spec(*layers, level="subject") -> PlotSpec:
    return PlotSpec(layers=list(layers), figure_level=level)


KNEE, HIP, FORCE = _layer("Knee"), _layer("Hip"), _layer("Force")


def _panels(spec, table):
    stacked = with_panels(spec.layers, spec.figure_level, layer_table(table, spec))
    frame = stacked.frame
    return dict(zip(frame[LAYER_FACTOR], frame[PANEL_FACTOR]))


def test_a_layer_is_on_top_of_the_first_by_default(table):
    spec = _spec(KNEE, HIP)
    stacked = with_panels(spec.layers, spec.figure_level, layer_table(table, spec))
    assert not stacked.has_factor(PANEL_FACTOR), "one panel for all: no panel factor needed"
    (figure, *_) = resolve(spec, table)
    # Panels by condition (the key between the level and the deepest), never by layer.
    assert all(PANEL_FACTOR not in p.key for p in figure.panels)
    for panel in figure.panels:
        assert set(panel.frame["__color"]) == {"Knee", "Hip"}, (
            "both layers in each panel, told apart by colour (Layer by default)"
        )


def test_a_layer_naming_itself_has_its_own_panel(table):
    spec = _spec(KNEE, replace(HIP, panel="Hip"))
    assert _panels(spec, table) == {"Knee": "Knee", "Hip": "Hip"}
    stacked = with_panels(spec.layers, spec.figure_level, layer_table(table, spec))
    roles = complete_assignment(spec, stacked).roles
    assert roles[PANEL_FACTOR] is Role.FACET
    assert roles[LAYER_FACTOR] is Role.GROUP


def test_a_layer_shares_the_panel_it_names(table):
    spec = _spec(KNEE, replace(HIP, panel="Hip"), replace(FORCE, panel="Hip"))
    assert _panels(spec, table) == {"Knee": "Knee", "Hip": "Hip", "Force": "Hip"}
    (figure, *_) = resolve(spec, table)
    assert {p.key[PANEL_FACTOR] for p in figure.panels} == {"Knee", "Hip"}
    hip = next(p for p in figure.panels if p.key[PANEL_FACTOR] == "Hip")
    assert set(hip.frame["__color"]) == {"Hip", "Force"}


def test_sharing_follows_a_chain_to_its_final_panel(table):
    from scistackplot.reduce.panel_assignment import panel_labels

    # Force -> Hip -> (no anchor: the first layer) Knee.
    spec = _spec(KNEE, HIP, replace(FORCE, panel="Hip"))
    assert set(panel_labels(spec.layers, layer_table(table, spec)).values()) == {"Knee"}


def test_different_declared_units_are_refused_and_kept_apart(table, caplog):
    table = _with_units(table, {"Knee": "deg", "Force": "N"})
    spec = _spec(KNEE, replace(FORCE, panel="Knee"))
    with caplog.at_level(logging.WARNING):
        report = capabilities(spec, table)["panels"]
    assert "[panel_conflict] layer 'Force'" in caplog.text
    assert "Force is in N and Knee in deg" in report["conflicts"]["Force"]
    assert report["labels"] == {"Knee": "Knee", "Force": "Force"}


def test_matching_units_share(table):
    table = _with_units(table, {"Knee": "deg", "Hip": "deg"})
    spec = _spec(KNEE, replace(HIP, panel="Knee"))
    assert capabilities(spec, table)["panels"]["conflicts"] == {}


def test_an_unknown_unit_is_allowed(table):
    table = _with_units(table, {"Knee": "deg"})
    spec = _spec(KNEE, replace(HIP, panel="Knee"))
    assert capabilities(spec, table)["panels"]["labels"]["Hip"] == "Knee"


def test_a_panel_naming_no_layer_is_refused(table):
    spec = _spec(KNEE, replace(HIP, panel="Ankle"))
    assert "no layer called 'Ankle'" in capabilities(spec, table)["panels"]["conflicts"]["Hip"]


def test_without_a_plot_level_there_is_no_panel_factor(table):
    spec = _spec(KNEE, replace(HIP, panel="Knee"), level=None)
    assert not with_panels(spec.layers, None, layer_table(table, spec)).has_factor(PANEL_FACTOR)


def test_round_trip_keeps_the_panel():
    layer = replace(HIP, panel="Knee")
    assert Layer.from_dict(layer.to_dict()) == layer
    assert "panel" not in HIP.to_dict() or HIP.to_dict()["panel"] is None


# ---- axis scales: what can go on top of what (D1, 2026-12-10; Stage 7) -------


def test_scale_problem_is_the_one_answer_for_on_top():
    from scistackplot.model.slots import axis_scales, scale_problem

    assert scale_problem(PlotKind.SCATTER, PlotKind.BAND) is None, "workflow 1"
    assert scale_problem(PlotKind.STRIP, PlotKind.BOX) is None
    assert "categorical x axis" in scale_problem(PlotKind.BAR, PlotKind.LINE)
    assert "count y axis" in scale_problem(PlotKind.HISTOGRAM, PlotKind.SCATTER)
    assert "fills its panel on its own" in scale_problem(PlotKind.LINE, PlotKind.HEATMAP)
    assert axis_scales(PlotKind.HBAR) == ("numeric", "categorical")


def test_a_layer_on_top_of_an_unlike_axis_is_refused_and_kept_apart(table, caplog):
    bar = Layer("Hip", PlotKind.BAR, {"value": Slot("Hip")})
    spec = _spec(KNEE, bar)
    with caplog.at_level(logging.WARNING):
        report = capabilities(spec, table)["panels"]
    assert "a categorical x axis" in report["conflicts"]["Hip"]
    assert report["labels"] == {"Knee": "Knee", "Hip": "Hip"}
    assert "[panel_conflict] layer 'Hip'" in caplog.text


def test_the_add_layer_picker_greys_what_cannot_go_on_top(table):
    report = capabilities(_spec(KNEE), table)
    add = {entry["kind"]: entry for entry in report["add_layer"]}
    assert add["scatter"]["available"] and add["band"]["available"]
    assert not add["bar"]["available"] and "categorical" in add["bar"]["reason"]
    assert "axis_line" not in add, "an axis line is added from its own control"
    # Each layer's kinds say the same for switching its type.
    spec = _spec(KNEE, HIP)
    hip = next(e for e in capabilities(spec, table)["layers"] if e["name"] == "Hip")
    on_top = {k["kind"]: k["on_top"] for k in hip["kinds"]}
    assert on_top.get("line") is None
    assert on_top.get("box") and "categorical" in on_top["box"]
