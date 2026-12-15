"""
Where the legend goes (user, 2026-12-15): ``StyleOptions.legend`` and
``legend_panel``, owned by ``scistackplot.reduce.legendplace``.

Left / right (a column) and above / below (rows) are outside the panels and
never over them; a corner is inside ONE panel's axes, the panel named by its
facet values. The saved image (matplotlib), the preview (plotly) and the
exported script read the same names. "auto", the default, is what every plot
did before (right, below when it cannot fit): ``test_mpl_legend_fit.py``.
"""

from __future__ import annotations

import pandas as pd
import pytest

from scistackplot import LongTable, PlotKind, PlotSpec, Role, StyleOptions, render_plotly, resolve
from scistackplot.model.roles import RoleError, validate
from scistackplot.reduce.legendplace import (
    LEGEND_AUTO,
    LEGEND_CORNERS,
    LEGEND_PLACES,
    LEGEND_ROWS,
    LEGEND_SIDES,
    legend_panel_index,
    legend_place_problem,
)

OUTSIDE = (*LEGEND_SIDES, *LEGEND_ROWS)


def _table() -> LongTable:
    rows = [
        {"subject": f"S{s}", "session": session, "joint": joint, "M": float(s + k + j)}
        for s in range(1, 5)
        for k, session in enumerate(["pre", "post"])
        for j, joint in enumerate(["hip", "knee", "ankle"])
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows),
        factors=["subject", "session", "joint"],
        measures=["M"],
        name="M",
        level_order={"session": ["pre", "post"], "joint": ["hip", "knee", "ankle"]},
        schema_levels=["subject", "session", "joint"],
    )


def _spec(place: str = LEGEND_AUTO, *, facet: bool = True, panel=None, title=None) -> PlotSpec:
    roles = {"session": Role.GROUP, "subject": Role.COLLAPSE}
    roles["joint"] = Role.FACET if facet else Role.COLLAPSE
    return PlotSpec.of(
        "M",
        PlotKind.BAR,
        roles=roles,
        groups=["session"],
        color="session",
        style=StyleOptions(legend=place, legend_panel=dict(panel or {}), title=title, width=8.0, height=5.0),
    )


# --- the owner -------------------------------------------------------------------


def test_the_places_are_automatic_two_sides_two_rows_and_four_corners():
    assert LEGEND_PLACES[0] == LEGEND_AUTO == StyleOptions().legend
    assert set(LEGEND_SIDES) == {"left", "right"}
    assert set(LEGEND_ROWS) == {"above", "below"}
    assert len(LEGEND_CORNERS) == 4
    assert len(LEGEND_PLACES) == 9
    assert all(legend_place_problem(place) is None for place in LEGEND_PLACES)
    assert legend_place_problem("middle") is not None


def test_a_place_that_does_not_exist_is_refused():
    with pytest.raises(RoleError, match="style.legend"):
        validate(_spec("middle"), _table())


def test_the_place_and_its_panel_survive_the_wire():
    spec = _spec("upper_left", panel={"joint": "knee"})
    back = PlotSpec.from_dict(spec.to_dict())
    assert back.style.legend == "upper_left"
    assert back.style.legend_panel == {"joint": "knee"}
    # A plot saved before the option reads as automatic.
    raw = _spec().to_dict()
    raw["style"].pop("legend")
    raw["style"].pop("legend_panel")
    old = PlotSpec.from_dict(raw)
    assert old.style.legend == LEGEND_AUTO and old.style.legend_panel == {}


def test_the_panel_is_the_one_named_else_the_first():
    keys = [{"joint": "hip"}, {"joint": "knee"}, {"joint": "ankle"}]
    assert legend_panel_index({"joint": "knee"}, keys) == 1
    assert legend_panel_index({}, keys) == 0
    assert legend_panel_index(None, keys) == 0
    # A panel this figure does not have, and an unfaceted figure.
    assert legend_panel_index({"joint": "wrist"}, keys) == 0
    assert legend_panel_index({"joint": "knee"}, [{}]) == 0


# --- the saved image ---------------------------------------------------------------


def _draw(spec):
    matplotlib = pytest.importorskip("matplotlib")
    matplotlib.use("Agg")
    from scistackplot import render_matplotlib

    (resolved,) = resolve(spec, _table())
    figure = render_matplotlib(resolved)
    figure.canvas.draw()
    return figure


def _panels_box(figure):
    renderer = figure.canvas.get_renderer()
    boxes = [ax.get_tightbbox(renderer) for ax in figure.axes if ax.get_visible()]
    return (
        min(b.x0 for b in boxes),
        min(b.y0 for b in boxes),
        max(b.x1 for b in boxes),
        max(b.y1 for b in boxes),
    )


@pytest.mark.parametrize("place", OUTSIDE)
def test_an_outside_legend_is_on_its_side_and_never_over_the_panels(place):
    import matplotlib.pyplot as plt
    from scistackplot.render.mpl import LEGEND_ATTR

    figure = _draw(_spec(place))
    try:
        described = getattr(figure, LEGEND_ATTR)
        assert described["where"] == place, described
        assert described["below"] == (place == "below")
        # The user chose it: not a step of the fit (the auto text size counts those).
        assert place not in described["steps"], described
        (drawn,) = figure.legends
        box = drawn.get_window_extent(figure.canvas.get_renderer())
        x0, y0, x1, y1 = _panels_box(figure)
        if place == "right":
            assert box.x0 >= x1 - 1, (box, x1)
        elif place == "left":
            assert box.x1 <= x0 + 1, (box, x0)
        elif place == "below":
            assert box.y1 <= y0 + 1, (box, y0)
        else:
            assert box.y0 >= y1 - 1, (box, y1)
        # Inside the figure on every side.
        assert box.x0 >= -1 and box.y0 >= -1
        assert box.x1 <= figure.bbox.x1 + 1 and box.y1 <= figure.bbox.y1 + 1
    finally:
        plt.close(figure)


def test_rows_above_and_below_and_a_column_at_the_sides():
    import matplotlib.pyplot as plt
    from scistackplot.render.mpl import LEGEND_ATTR

    for place in OUTSIDE:
        figure = _draw(_spec(place))
        try:
            columns = getattr(figure, LEGEND_ATTR)["columns"]
            # Two entries (pre, post): side by side in a row, stacked in a column.
            assert columns == (2 if place in LEGEND_ROWS else 1), (place, columns)
        finally:
            plt.close(figure)


def test_a_legend_above_sits_under_the_figure_title():
    import matplotlib.pyplot as plt

    figure = _draw(_spec("above", title="Joint moments"))
    try:
        renderer = figure.canvas.get_renderer()
        (drawn,) = figure.legends
        box = drawn.get_window_extent(renderer)
        title = figure._suptitle.get_window_extent(renderer)
        assert box.y1 <= title.y0 + 1, (box, title)
        assert box.y0 >= _panels_box(figure)[3] - 1
    finally:
        plt.close(figure)


@pytest.mark.parametrize("place", LEGEND_CORNERS)
def test_a_corner_legend_is_inside_the_named_panel(place):
    import matplotlib.pyplot as plt
    from scistackplot.render.mpl import LEGEND_ATTR

    figure = _draw(_spec(place, panel={"joint": "knee"}))
    try:
        described = getattr(figure, LEGEND_ATTR)
        assert described["where"] == place and described["panel"] == 1, described
        assert described["width_frac"] == 0 and described["height_frac"] == 0
        assert figure.legends == []
        holders = [ax for ax in figure.axes if ax.get_legend() is not None]
        assert len(holders) == 1
        (ax,) = holders
        renderer = figure.canvas.get_renderer()
        box = ax.get_legend().get_window_extent(renderer)
        frame = ax.get_window_extent(renderer)
        assert frame.x0 - 1 <= box.x0 and box.x1 <= frame.x1 + 1
        assert frame.y0 - 1 <= box.y0 and box.y1 <= frame.y1 + 1
        # In the corner asked for.
        centre_x, centre_y = (frame.x0 + frame.x1) / 2, (frame.y0 + frame.y1) / 2
        assert (box.x0 + box.x1) / 2 > centre_x if place.endswith("right") else (box.x0 + box.x1) / 2 < centre_x
        assert (box.y0 + box.y1) / 2 > centre_y if place.startswith("upper") else (box.y0 + box.y1) / 2 < centre_y
    finally:
        plt.close(figure)


def test_a_corner_legend_without_a_panel_goes_in_the_first_one():
    import matplotlib.pyplot as plt
    from scistackplot.render.mpl import LEGEND_ATTR

    for spec in (_spec("upper_right"), _spec("upper_right", panel={"joint": "wrist"}), _spec("upper_right", facet=False)):
        figure = _draw(spec)
        try:
            assert getattr(figure, LEGEND_ATTR)["panel"] == 0
            assert sum(ax.get_legend() is not None for ax in figure.axes) == 1
        finally:
            plt.close(figure)


# --- the preview -------------------------------------------------------------------


def _layout(spec) -> dict:
    (resolved,) = resolve(spec, _table())
    return render_plotly(resolved)["layout"]


def test_the_preview_puts_the_legend_on_the_side_asked_and_makes_room_there():
    auto = _layout(_spec())
    right = _layout(_spec("right"))
    assert right["legend"]["x"] == auto["legend"]["x"] and right["margin"] == auto["margin"]

    left = _layout(_spec("left"))
    assert left["legend"]["xref"] == "container" and left["legend"]["xanchor"] == "left"
    assert left["margin"]["l"] > auto["margin"]["l"] and left["margin"]["r"] < auto["margin"]["r"]

    below = _layout(_spec("below"))
    assert below["legend"]["orientation"] == "h" and below["legend"]["yanchor"] == "bottom"
    assert below["legend"]["yref"] == "container"
    assert below["margin"]["b"] > auto["margin"]["b"] and below["margin"]["r"] < auto["margin"]["r"]

    above = _layout(_spec("above", title="Joint moments"))
    assert above["legend"]["orientation"] == "h" and above["legend"]["y"] == 1.0
    assert above["margin"]["t"] > auto["margin"]["t"]
    # The title keeps the top of the margin, over the legend.
    assert above["title"]["yanchor"] == "top"


@pytest.mark.parametrize("place", LEGEND_CORNERS)
def test_the_preview_puts_a_corner_legend_inside_the_named_panels_domain(place):
    layout = _layout(_spec(place, panel={"joint": "knee"}))
    # Panel 1 (knee) of three in a row: its own x domain, not the figure's.
    domains = sorted(
        (tuple(axis["domain"]) for name, axis in layout.items() if name.startswith("xaxis") and "domain" in axis)
    )
    knee = domains[1]
    legend = layout["legend"]
    assert knee[0] <= legend["x"] <= knee[1], (legend, knee)
    assert legend["xanchor"] == ("right" if place.endswith("right") else "left")
    assert legend["yanchor"] == ("top" if place.startswith("upper") else "bottom")
    # No strip is kept for it at the right.
    assert layout["margin"]["r"] < _layout(_spec())["margin"]["r"]


# --- the exported script --------------------------------------------------------------


def test_the_exported_script_moves_the_legend_too():
    from scistackplot.export.codegen import generate_script

    table = _table()
    assert "move_legend" not in generate_script(_spec(), table)
    assert "move_legend" not in generate_script(_spec("right"), table)
    left = generate_script(_spec("left"), table)
    assert 'sns.move_legend(g, "center left"' in left and "rect=(_legend + 0.02, 0, 1, 1)" in left
    below = generate_script(_spec("below"), table)
    assert 'sns.move_legend(g, "lower center"' in below and "ncol=" in below
    above = generate_script(_spec("above"), table)
    assert 'sns.move_legend(g, "upper center"' in above
    corner = generate_script(_spec("lower_left", panel={"joint": "knee"}), table)
    assert "sns.move_legend(g, 'lower left', bbox_to_anchor=(0.02, 0.02)," in corner
    assert "('knee',)" in corner and "bbox_transform=_legend_ax.transAxes" in corner
    # Every one of them is a script Python can compile.
    for script in (left, below, above, corner):
        compile(script, "exported.py", "exec")
