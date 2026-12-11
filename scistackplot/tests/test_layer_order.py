"""Layers are drawn in the layer list's order: the top of the list first
(lowest), the last layer on top (plan-plot-studio-three-section-rail, Stage 1).

``render.base.draw_units`` is the one owner of that order for both renderers.
Before it, reduction groups were drawn one after another, so a layer could be
drawn under a layer listed before it; and matplotlib draws by artist type (a
scatter under every line) unless told otherwise.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, PlotKind, PlotSpec, Role, Slot
from scistackplot.render.base import draw_units


@pytest.fixture
def frame() -> pd.DataFrame:
    rng = np.random.default_rng(1)
    return pd.DataFrame(
        {
            "subject": [f"{s:02d}" for s in range(1, 9)],
            "Mass": rng.normal(70, 5, 8),
            "Height": rng.normal(170, 8, 8),
            "Force": rng.normal(170, 8, 8),
            "Reach": rng.normal(170, 8, 8),
        }
    )


def _layer(name: str, kind: PlotKind, y: str, **settings) -> Layer:
    return Layer(name=name, kind=kind, slots={"x": Slot("Mass"), "y": Slot(y)}, **settings)


A = _layer("A", PlotKind.CONNECTED, "Height", colour="#ff0000")
B = _layer("B", PlotKind.SCATTER, "Force", colour="#00ff00")
C = _layer("C", PlotKind.CONNECTED, "Reach", colour="#0000ff", line_weight=3.0)


def _units(frame, *layers: Layer) -> list[tuple[str, ...]]:
    spec = PlotSpec(layers=list(layers), roles={"subject": Role.GROUP})
    figure = sp.resolve(spec, sp.layer_table(frame, spec))[0]
    return [unit.layers for unit in draw_units(figure.panels[0], figure)]


@pytest.mark.parametrize(
    "layers",
    [(A, B, C), (C, B, A), (B, A, C), (B, C, A)],
    ids=lambda layers: "".join(layer.name for layer in layers),
)
def test_units_follow_the_list_whatever_the_order(frame, layers) -> None:
    assert _units(frame, *layers) == [(layer.name,) for layer in layers]


def _rgb(colour) -> tuple[int, int, int]:
    from matplotlib.colors import to_rgb

    return tuple(round(c * 255) for c in to_rgb(colour))


def _z_by_colour(figure) -> dict[tuple[int, int, int], float]:
    """``{mark colour: its highest zorder}`` over the first axes' marks."""
    (ax, *_rest) = figure.axes
    out: dict[tuple[int, int, int], float] = {}
    for line in ax.lines:
        key = _rgb(line.get_color())
        out[key] = max(out.get(key, 0.0), line.get_zorder())
    for collection in ax.collections:
        for face in collection.get_facecolor():
            key = _rgb(face[:3])
            out[key] = max(out.get(key, 0.0), collection.get_zorder())
    return out


@pytest.mark.parametrize("layers", [(A, B, C), (C, B, A), (B, A, C)], ids=lambda ls: "".join(l.name for l in ls))
def test_matplotlib_puts_the_last_layer_on_top(frame, layers) -> None:
    """A scatter listed after a line is drawn OVER it, and under a line
    listed after the scatter: z follows the list, not the artist type."""
    spec = PlotSpec(layers=list(layers), roles={"subject": Role.GROUP})
    figure = sp.render(frame, spec)
    z = _z_by_colour(figure)
    order = [z[_rgb(layer.colour)] for layer in layers]
    assert order == sorted(order) and len(set(order)) == len(order), (order, z)


def test_plotly_traces_come_in_list_order(frame) -> None:
    spec = PlotSpec(layers=[B, A, C], roles={"subject": Role.GROUP})
    figure = sp.render(frame, spec, backend="plotly")
    data = figure["data"] if isinstance(figure, dict) else figure.data
    colours = []
    for trace in data:
        colour = (trace.get("marker") or {}).get("color") or (trace.get("line") or {}).get("color")
        if isinstance(colour, str) and _rgb(colour) not in colours:
            colours.append(_rgb(colour))
    wanted = [_rgb(layer.colour) for layer in (B, A, C)]
    assert [c for c in colours if c in wanted] == wanted


def test_one_layer_is_drawn_as_it_always_was(frame) -> None:
    """No z change for a plot of one unit (the one-layer golden plots)."""
    spec = PlotSpec(layers=[B], roles={"subject": Role.GROUP})
    figure = sp.render(frame, spec)
    (ax, *_rest) = figure.axes
    assert all(c.get_zorder() == 1 for c in ax.collections)
