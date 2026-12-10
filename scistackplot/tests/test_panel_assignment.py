"""Which panel each layer draws in (layers plan, Stage 5; decision 9).

Under a plot level every layer has its own panel unless ``Layer.panel`` names
another layer, whose panel it then shares. A layer that cannot share (declared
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


def test_every_layer_has_its_own_panel_by_default(table):
    spec = _spec(KNEE, HIP)
    assert _panels(spec, table) == {"Knee": "Knee", "Hip": "Hip"}
    stacked = with_panels(spec.layers, spec.figure_level, layer_table(table, spec))
    roles = complete_assignment(spec, stacked).roles
    assert roles[PANEL_FACTOR] is Role.FACET
    assert roles[LAYER_FACTOR] is Role.GROUP


def test_a_layer_shares_the_panel_it_names(table):
    spec = _spec(KNEE, replace(HIP, panel="Knee"))
    assert _panels(spec, table) == {"Knee": "Knee", "Hip": "Knee"}
    (figure, *_) = resolve(spec, table)
    assert {p.key[PANEL_FACTOR] for p in figure.panels} == {"Knee"}
    assert set(figure.panels[0].frame["__color"]) == {"Knee", "Hip"}, (
        "both layers in one panel, told apart by colour (Layer by default)"
    )


def test_sharing_follows_a_chain_to_its_final_panel(table):
    spec = _spec(KNEE, replace(HIP, panel="Knee"), replace(FORCE, panel="Hip"))
    assert set(_panels(spec, table).values()) == {"Knee"}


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
