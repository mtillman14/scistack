"""A layer with no plot type yet, and "Axis line" as a plot type.

Levels-first plan, Stage 2 (``.claude/plan-plot-studio-levels-first-rail.md``):
"+ Add layer" makes a BLANK layer. Its variable is chosen first, and brings
the default type for its shape (``roles.default_layer_kind``); the type stays
changeable, and its list holds only what can draw THAT layer's variable
(``capability.kinds_for_shape``). An axis / event line is one of the types
(``capability.axis_line_entry``), so its variable can be changed like any
layer's and a layer switched to and from it.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot, resolve
from scistackplot.model.capability import kinds_for_shape
from scistackplot.model.roles import default_layer_kind
from scistackplot.model.shape import Shape
from scistackplot.model.slots import is_filled, shown_layers

LEVELS = ["subject", "trial"]


@pytest.fixture
def table() -> LongTable:
    """Knee: a 1-D trace per trial. Peak: one number per trial."""
    rows = [
        {"subject": s, "trial": t, "Knee": list(np.linspace(0, 1, 5) + i + k), "Peak": 0.5 + k}
        for i, s in enumerate(["01", "02"])
        for k, t in enumerate(["1", "2"])
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=["Knee", "Peak"], name="Gait", schema_levels=LEVELS
    )


KNEE = Layer("Knee", PlotKind.LINE, {"value": Slot("Knee")})


def _own(table: LongTable, variable: str) -> LongTable:
    """The variable's own table, as ``source.get_table([variable])`` gives it."""
    return LongTable.from_frame(
        table.frame[[*LEVELS, variable]], factors=LEVELS, measures=[variable], name=variable, schema_levels=LEVELS
    )


def _caps(spec: PlotSpec, table: LongTable) -> dict:
    return sp.capabilities(spec, sp.layer_table(table, spec))


def _kinds(layer: dict) -> dict:
    return {k["kind"]: k for k in layer["kinds"]}


# ---- a blank layer ----------------------------------------------------------


def test_a_blank_layer_round_trips_with_no_kind() -> None:
    blank = Layer("Layer")
    raw = blank.to_dict()
    assert blank.kind is None
    spec = PlotSpec(layers=[blank])
    assert "kind" not in spec.to_dict()["layers"][0]
    assert PlotSpec.from_dict(spec.to_dict()) == spec
    assert raw["slots"] == {}


def test_a_blank_layer_is_not_part_of_the_figure(table) -> None:
    blank = Layer("Layer")
    assert not is_filled(blank)
    # Even with a variable: no type, nothing to draw it with.
    assert not is_filled(Layer("Layer", None, {"value": Slot("Knee")}))
    spec = PlotSpec(layers=[KNEE, blank], figure_level="subject")
    assert [layer.name for layer in shown_layers(spec.layers)] == ["Knee"]
    figures = resolve(spec, sp.layer_table(table, spec))
    assert len(figures) == 2, "the figure is the filled layer's, unchanged"


def test_a_plot_of_only_blank_layers_is_an_empty_plot() -> None:
    spec = PlotSpec(layers=[Layer("Layer")])
    assert spec.is_empty
    caps = sp.capabilities(spec, None, schema_keys=LEVELS)
    assert caps["empty"] is True
    (layer,) = caps["layers"]
    assert (layer["name"], layer["kind"], layer["filled"]) == ("Layer", None, False)
    assert layer["notes"] == ["No variable yet: choose one under Data. Until then this layer is not drawn."]
    assert [e["level"] for e in caps["figure_levels"]] == ["*", "subject", "trial"]


def test_the_rail_is_told_about_a_blank_layer_beside_a_drawn_one(table) -> None:
    spec = PlotSpec(layers=[KNEE, Layer("Layer")], figure_level="subject")
    knee, blank = _caps(spec, table)["layers"]
    assert (blank["kind"], blank["filled"], blank["drawn"], blank["rows"]) == (None, False, False, 0)
    assert blank["group_by"] is None and blank["style"] == []
    assert knee["drawn"] is True


# ---- the default type of a variable -----------------------------------------


def test_the_first_variable_brings_its_own_default_type(table) -> None:
    assert default_layer_kind(_own(table, "Knee"), "Knee") is PlotKind.LINE
    assert default_layer_kind(_own(table, "Peak"), "Peak") in kinds_for_shape(Shape.SCALAR)


def test_a_later_layer_takes_the_first_layers_type_when_it_can_draw_it(table) -> None:
    knee, peak = _own(table, "Knee"), _own(table, "Peak")
    own = default_layer_kind(peak, "Peak")
    assert default_layer_kind(peak, "Peak", PlotKind.BAR) is PlotKind.BAR
    # A line cannot draw one value per record: the variable's own default.
    assert default_layer_kind(peak, "Peak", PlotKind.LINE) is own
    assert default_layer_kind(knee, "Knee", PlotKind.VIOLIN) is PlotKind.VIOLIN
    # A stored band is a line (the level says which is drawn); an axis line
    # or a plot_ function is never a default.
    assert default_layer_kind(knee, "Knee", PlotKind.BAND) is PlotKind.LINE
    assert default_layer_kind(knee, "Knee", PlotKind.AXIS_LINE) is PlotKind.LINE
    assert default_layer_kind(knee, "Knee", PlotKind.CUSTOM) is PlotKind.LINE


def test_what_each_shape_can_be_drawn_as() -> None:
    assert kinds_for_shape(Shape.MATRIX_2D) == {PlotKind.HEATMAP}
    scalar, series = kinds_for_shape(Shape.SCALAR), kinds_for_shape(Shape.SERIES_1D)
    assert PlotKind.LINE not in scalar and PlotKind.BAR in scalar and PlotKind.SCATTER in scalar
    assert PlotKind.LINE in series and PlotKind.VIOLIN in series and PlotKind.HEATMAP not in series
    assert PlotKind.AXIS_LINE not in scalar | series, "an axis line is offered by its own rule"
    assert kinds_for_shape(Shape.CATEGORICAL) is None, "a text variable has its own tiles"


# ---- only the types that can draw THIS layer's variable ---------------------


def test_a_layers_types_are_cut_to_its_own_variables_shape(table) -> None:
    """Peak (one value per record) drawn over Knee (a trace): Peak's list
    must not offer a line, though the figure's kind list is Knee's."""
    spec = PlotSpec(
        layers=[KNEE, Layer("Peak", PlotKind.POINT, {"value": Slot("Peak")}, panel="Peak")],
        figure_level="subject",
    )
    knee, peak = _caps(spec, table)["layers"]
    assert _kinds(knee)["line"]["available"]
    line = _kinds(peak)["line"]
    assert not line["available"]
    assert line["reason"] == "Peak holds one value per record: a line cannot draw that."
    assert _kinds(peak)["point"]["available"]


# ---- "Axis line" is a plot type ---------------------------------------------


def test_axis_line_is_offered_to_a_layer_drawn_over_a_numeric_axis(table) -> None:
    spec = PlotSpec(
        layers=[KNEE, Layer("Peak", PlotKind.POINT, {"value": Slot("Peak")}, panel="Peak")],
        figure_level="subject",
    )
    knee, peak = _caps(spec, table)["layers"]
    entry = _kinds(peak)["axis_line"]
    assert entry["available"] and entry["slots"] == ["value"] and entry["label"] == "Axis line (event marker)"
    first = _kinds(knee)["axis_line"]
    assert not first["available"] and "cannot be the first shown layer" in first["reason"]


def test_axis_line_is_refused_with_no_numeric_axis_to_cross(table) -> None:
    spec = PlotSpec(
        layers=[
            Layer("Peak", PlotKind.BAR, {"value": Slot("Peak")}),
            Layer("Again", PlotKind.BAR, {"value": Slot("Peak")}),
        ],
        figure_level="subject",
    )
    _, again = _caps(spec, table)["layers"]
    entry = _kinds(again)["axis_line"]
    assert not entry["available"] and "drawn across a numeric axis" in entry["reason"]


def test_an_axis_line_layer_can_be_switched_back_to_another_type(table) -> None:
    """The layer IS an axis line: its list still holds the drawn types (and
    the axis line itself, available), so the type select can change it."""
    spec = PlotSpec(
        layers=[KNEE, Layer("Peak", PlotKind.AXIS_LINE, {"value": Slot("Peak")})],
        figure_level="subject",
    )
    _, peak = _caps(spec, table)["layers"]
    assert peak["axis_line"] is True
    kinds = _kinds(peak)
    assert kinds["axis_line"]["available"]
    assert {"point", "bar", "line"} <= set(kinds)


def test_a_layers_plot_types_list_the_axis_line_once(table) -> None:
    spec = PlotSpec(layers=[KNEE, Layer("Layer", None, {})], figure_level="subject")
    caps = sp.capabilities(spec, sp.layer_table(table, spec), schema_keys=LEVELS)
    for layer in caps["layers"]:
        assert [k["kind"] for k in layer["kinds"]].count("axis_line") == 1, layer["name"]
