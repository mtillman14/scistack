"""One-layer specs for tests that build their spec from a keyword dict.

Many tests share a ``base = dict(measures=[...], kind=..., ...)`` and vary
one setting. Since plots are lists of layers (2026-12-09), this turns such a
dict into ``PlotSpec.of``: ``measures`` (exactly one) is the layer's variable,
``x_measure`` its x slot; a categorical SCATTER is a POINT, a LINE with an x
a CONNECTED scatter. Tests only: the library has ONE vocabulary (layers).
"""

from __future__ import annotations

from scistackplot import PlotKind, PlotSpec


def one_layer(**settings) -> PlotSpec:
    settings = dict(settings)
    measures = settings.pop("measures")
    if len(measures) != 1:
        raise ValueError(f"one_layer takes one measure; {measures} are several layers.")
    x = settings.pop("x_measure", None)
    kind = settings.pop("kind", None)
    if kind is not None:
        kind = PlotKind(kind)
        if x is None and kind is PlotKind.SCATTER:
            kind = PlotKind.POINT
        elif x is not None and kind is PlotKind.LINE:
            kind = PlotKind.CONNECTED
    return PlotSpec.of(measures[0], kind, x=x, **settings)


#: Mark settings that were ``StyleOptions`` fields and are a layer's own now.
LAYER_STYLE = {"marker_size", "sample_weight", "line_weight", "alpha", "mark_color"}


def style_settings(style: dict) -> dict:
    """``PlotSpec.of`` / ``with_settings`` keywords for a dict of style
    options: a mark setting goes on the layer (``mark_color`` is its
    ``colour``), the rest stays the figure's ``StyleOptions``."""
    from scistackplot import StyleOptions

    on_layer = {
        ("colour" if name == "mark_color" else name): value
        for name, value in style.items()
        if name in LAYER_STYLE
    }
    figure = {name: value for name, value in style.items() if name not in LAYER_STYLE}
    return {**on_layer, **({"style": StyleOptions(**figure)} if figure else {})}
