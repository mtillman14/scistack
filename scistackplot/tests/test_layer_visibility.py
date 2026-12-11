"""A hidden layer (``Layer.visible`` False, the Layers list's checkbox) is, to
everything that draws, loads or exports, a layer that is not there, and it
keeps every setting (plan-plot-studio-three-section-rail, Stage 1).

``model.slots.shown_layers`` is the one reader of the flag;
``compiled.compile_spec`` drops hidden layers before anything is compiled.
"""

from __future__ import annotations

from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, PlotKind, PlotSpec, Role, Slot
from scistackplot.model.slots import drawn_layers, shown_layers


@pytest.fixture
def frame() -> pd.DataFrame:
    rng = np.random.default_rng(0)
    return pd.DataFrame(
        {
            "subject": [f"{s:02d}" for s in range(1, 9)],
            "Mass": rng.normal(70, 5, 8),
            "Height": rng.normal(170, 8, 8),
            "Force": rng.normal(600, 40, 8),
            "Peak": 72.0,
        }
    )


HEIGHT = Layer(
    name="Height vs Mass",
    kind=PlotKind.CONNECTED,
    slots={"x": Slot("Mass"), "y": Slot("Height")},
    colour="#d62728",
    line_weight=2.0,
)
FORCE = Layer(name="Force vs Mass", kind=PlotKind.SCATTER, slots={"x": Slot("Mass"), "y": Slot("Force")}, marker_size=60.0)
PEAK = Layer(name="Peak", kind=PlotKind.AXIS_LINE, slots={"value": Slot("Peak")}, axis="x")


def _spec(*layers: Layer) -> PlotSpec:
    return PlotSpec(layers=list(layers), roles={"subject": Role.GROUP})


def _hidden(layer: Layer) -> Layer:
    return replace(layer, visible=False)


def test_a_hidden_layer_keeps_every_setting_through_a_round_trip() -> None:
    spec = _spec(HEIGHT, _hidden(FORCE))
    raw = spec.to_dict()
    assert "visible" not in raw["layers"][0], "written only when hidden"
    assert raw["layers"][1]["visible"] is False
    again = PlotSpec.from_dict(raw)
    assert again == spec
    assert again.layers[1].marker_size == 60.0 and not again.layers[1].visible


def test_a_hidden_layer_is_not_loaded_drawn_or_in_the_legend(frame) -> None:
    spec = _spec(HEIGHT, _hidden(FORCE))
    table = sp.layer_table(frame, spec)
    assert set(table.frame[sp.LAYER_FACTOR].astype(str)) == {"Height vs Mass"}
    figure = sp.resolve(spec, table)[0]
    assert figure.labels.y == "Height", "the hidden layer's variable is not in the axis title"
    compiled = sp.compile_spec(spec)
    assert [layer.name for layer in compiled.layers] == ["Height vs Mass"]
    assert compiled.hidden == ["Force vs Mass"]
    assert [layer.name for layer in compiled.source.layers] == ["Height vs Mass", "Force vs Mass"]
    assert compiled.plotted_variables() == ["Mass", "Height"]


def test_hiding_equals_removing_for_the_figure(frame) -> None:
    """The figure of a plot with a hidden layer is the figure of the plot
    without that layer."""
    with_hidden = _spec(HEIGHT, _hidden(FORCE), PEAK)
    without = _spec(HEIGHT, PEAK)
    a = sp.resolve(with_hidden, sp.layer_table(frame, with_hidden))[0]
    b = sp.resolve(without, sp.layer_table(frame, without))[0]
    pd.testing.assert_frame_equal(a.panels[0].frame, b.panels[0].frame)
    assert a.labels == b.labels
    assert len(a.panels[0].references) == len(b.panels[0].references) == 1


def test_hiding_the_first_layer_makes_the_next_one_the_lead(frame) -> None:
    spec = _spec(_hidden(HEIGHT), FORCE)
    assert [layer.name for layer in drawn_layers(spec.layers)] == ["Force vs Mass"]
    compiled = sp.compile_spec(spec)
    assert compiled.kind is PlotKind.SCATTER
    figure = sp.resolve(spec, sp.layer_table(frame, spec))[0]
    assert figure.labels.y == "Force"


def test_a_hidden_axis_line_draws_no_line(frame) -> None:
    spec = _spec(HEIGHT, _hidden(PEAK))
    figure = sp.resolve(spec, sp.layer_table(frame, spec))[0]
    assert figure.panels[0].references == []
    assert [layer.name for layer in shown_layers(spec.layers)] == ["Height vs Mass"]


def test_every_layer_hidden_is_an_empty_plot(frame) -> None:
    spec = _spec(_hidden(HEIGHT), _hidden(FORCE))
    compiled = sp.compile_spec(spec)
    assert compiled.is_empty and compiled.hidden == ["Height vs Mass", "Force vs Mass"]


def test_capabilities_list_a_hidden_layer_as_not_drawn(frame) -> None:
    spec = _spec(HEIGHT, _hidden(FORCE), _hidden(PEAK))
    layers = sp.capabilities(spec, sp.layer_table(frame, spec))["layers"]
    assert [(e["name"], e["visible"], e["drawn"], e["rows"]) for e in layers] == [
        ("Height vs Mass", True, True, 8),
        ("Force vs Mass", False, False, 0),
        ("Peak", False, False, 0),
    ]
    assert layers[0]["lead"] and not layers[1]["lead"]


def test_a_layer_sharing_a_hidden_layers_panel_takes_that_layers_placement() -> None:
    """No "There is no layer called …" for an anchor that is only hidden."""
    from scistackplot.model.compiled import shown_spec

    own = replace(FORCE, panel="Force vs Mass")  # a panel of its own
    third = Layer(name="Third", kind=PlotKind.SCATTER, slots={"x": Slot("Mass"), "y": Slot("Height")}, panel="Force vs Mass")
    shown = shown_spec(_spec(HEIGHT, _hidden(own), third))
    assert [(layer.name, layer.panel) for layer in shown.layers] == [("Height vs Mass", None), ("Third", "Third")]
    on_top = shown_spec(_spec(HEIGHT, _hidden(FORCE), replace(third, panel="Force vs Mass")))
    assert on_top.layers[1].panel is None, "the hidden anchor was on top of the first layer"
    same = _spec(HEIGHT, FORCE)
    assert shown_spec(same) is same, "nothing hidden: the same object"


def test_exported_code_leaves_a_hidden_layer_out_and_says_so(frame) -> None:
    spec = _spec(HEIGHT, _hidden(FORCE))
    code = sp.generate_plot_function(spec, sp.layer_table(frame, spec), function_name="plot_it")
    assert "# hidden in the preview, so not drawn here: layer(s) 'Force vs Mass'." in code
    body = code.split('"""')[-1]
    assert "Force" not in body.replace("'Force vs Mass'", ""), "no input, no column, no mark for it"
