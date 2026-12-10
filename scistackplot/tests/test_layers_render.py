"""Layers end to end in the library: the user's example (2026-12-09).

"Plot an x vs. y line, add an x vs. y point, and add a horizontal line, all
as separate layers on the same plot": a connected-scatter layer, a scatter
layer and an axis-line layer, through ``layer_table`` -> ``resolve`` ->
both renderers. One table, one reduction; each layer its own mark, colour
and weights (``render.base.layer_subsets``).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, PlotKind, PlotSpec, Role, Slot
from scistackplot.reduce.resolved import LAYER_ID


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


def _spec(*extra: Layer) -> PlotSpec:
    return PlotSpec(
        layers=[
            Layer(
                name="Height vs Mass",
                kind=PlotKind.CONNECTED,
                slots={"x": Slot("Mass"), "y": Slot("Height")},
                colour="#d62728",
                line_weight=2.0,
            ),
            Layer(
                name="Force vs Mass",
                kind=PlotKind.SCATTER,
                slots={"x": Slot("Mass"), "y": Slot("Force")},
                marker_size=60.0,
            ),
            *extra,
        ],
        roles={"subject": Role.GROUP},
    )


def _peak() -> Layer:
    return Layer(name="Peak", kind=PlotKind.AXIS_LINE, slots={"value": Slot("Peak")}, axis="x")


def test_each_layer_keeps_its_own_mark_and_settings(frame) -> None:
    spec = _spec()
    figure = sp.resolve(spec, sp.layer_table(frame, spec))[0]
    rows = figure.panels[0].frame
    # Rows say which layer they are, because the layers draw differently.
    assert set(rows[LAYER_ID]) == {"Height vs Mass", "Force vs Mass"}
    assert figure.color_factor == sp.LAYER_FACTOR
    # Axis titles name the variables, never the stack's own columns.
    assert figure.labels.x == "Mass" and figure.labels.y == "Height / Force"
    compiled = sp.compile_spec(spec)
    looks = compiled.for_layer("Height vs Mass")
    assert looks.kind is PlotKind.CONNECTED and looks.style.line_weight == 2.0
    assert compiled.colors[sp.LAYER_FACTOR]["Height vs Mass"] == "#d62728"


def test_both_renderers_draw_a_line_and_points(frame) -> None:
    spec = _spec()
    figure = sp.render(frame, spec, backend="plotly")
    data = figure["data"] if isinstance(figure, dict) else figure.data
    modes = [trace.get("mode") for trace in data]
    assert "lines+markers" in modes and "markers" in modes
    assert type(sp.render(frame, spec)).__name__ == "Figure"


def test_an_axis_line_layer_draws_across_the_other_layers(frame) -> None:
    spec = _spec(_peak())
    figure = sp.resolve(spec, sp.layer_table(frame, spec))[0]
    marks = figure.panels[0].references
    assert [(m.variable, m.axis, m.value) for m in marks] == [("Peak", "x", 72.0)]


def test_capabilities_report_every_layer(frame) -> None:
    spec = _spec(_peak())
    layers = sp.capabilities(spec, sp.layer_table(frame, spec))["layers"]
    assert [(e["name"], e["drawn"]) for e in layers] == [
        ("Height vs Mass", True),
        ("Force vs Mass", True),
        ("Peak", True),
    ]
    kinds = {k["kind"]: k for k in layers[1]["kinds"]}
    # A later layer may take any type (2026-12-10): one of another stack group
    # is reduced on its own and overlaid (compiled.reduction_groups).
    assert kinds["connected"]["available"] and kinds["bar"]["available"]
    assert [e["group"] for e in layers[:2]] == [0, 0], "both scatters reduce together"
    # ...and the lead may switch to a one-variable type, dropping its x.
    lead = {k["kind"]: k for k in layers[0]["kinds"]}
    assert lead["point"]["available"] and lead["point"]["drops_x"]


# --- a filter on a plotted variable (2026-12-09) ------------------------------
#
# Found migrating the tests: `Filter(column="StepLength", minimum=...)` was
# silently ignored once the stacked value column became "y". A filter naming a
# plotted variable now applies to that slot's rows as they load
# (`reduce.layers.slot_filter_steps`), so in a plot of several variables it
# narrows only the layers that plot it.


def _filtered(frame, spec):
    from scistackplot.reduce.resolve import apply_filters

    stacked = sp.layer_table(frame, spec)
    return apply_filters(stacked.frame, sp.compile_spec(spec))


def test_a_filter_on_one_variable_narrows_only_its_layer(frame) -> None:
    """A filter on a plotted variable bounds the stack's y of the layers
    plotting it; the other layers' rows pass."""
    spec = _spec().with_settings(filters=[sp.Filter(column="Force", minimum=600.0)])
    counts = _filtered(frame, spec).groupby(sp.LAYER_FACTOR).size().to_dict()
    assert counts["Height vs Mass"] == 8
    assert counts["Force vs Mass"] == int((frame["Force"] >= 600).sum()) < 8
    (only,) = sp.compile_spec(spec).filters
    assert (only.column, only.layers) == (sp.Y_MEASURE, ("Force vs Mass",))


def test_a_filter_on_x_drops_the_pair(frame) -> None:
    spec = _spec().with_settings(filters=[sp.Filter(column="Mass", maximum=70.0)])
    kept = _filtered(frame, spec)
    assert (kept[sp.X_MEASURE] <= 70.0).all()
    assert len(kept) == 2 * int((frame["Mass"] <= 70.0).sum())
    # Every layer plots Mass on x: no layer restriction.
    assert sp.compile_spec(spec).filters[0].layers is None


def test_the_stacked_table_is_cached_across_filter_changes(frame) -> None:
    """Filters are not stacking's: changing one reuses the stacked table."""
    source = sp.DataFrameSource(frame)
    one = source.layer_table(_spec().with_settings(filters=[sp.Filter(column="Force", minimum=600.0)]))
    two = source.layer_table(_spec().with_settings(filters=[sp.Filter(column="Force", minimum=700.0)]))
    assert one is two


def test_the_exported_code_filters_the_layers_rows(frame) -> None:
    from scistackplot.export.codegen import generate_plot_function

    spec = _spec().with_settings(filters=[sp.Filter(column="Force", minimum=600.0)])
    source = generate_plot_function(spec, sp.layer_table(frame, spec))
    assert "(~df['Layer'].isin(['Force vs Mass']) | (pd.to_numeric(df['y'], errors='coerce') >= 600.0))" in source


def test_adding_an_axis_line_is_not_served_from_the_cache(frame) -> None:
    source = sp.DataFrameSource(frame)
    before = source.layer_table(_spec())
    after = source.layer_table(_spec(_peak()))
    assert "Peak" not in before.measure_names and "Peak" in after.measure_names


def test_a_variables_alias_names_the_stacked_axis(frame) -> None:
    """Found 2026-12-09: titles looked up the alias of the stack's `y`, so a
    variable's alias never reached its axis. Each variable reads as its
    alias, one without reads as itself; Labels offers the variables."""
    spec = _spec().with_settings(aliases={"Height": sp.Alias(name="Height (cm)"), "Mass": sp.Alias(name="Body mass")})
    figure = sp.resolve(spec, sp.layer_table(frame, spec))[0]
    assert figure.labels.y == "Height (cm) / Force"
    assert figure.labels.x == "Body mass"
    measures = [e["factor"] for e in figure.labelable if e["role"] == "measure"]
    assert measures == ["Height", "Force", "Mass"]


def test_each_kind_entry_names_its_slots(frame) -> None:
    """The rail re-keys a layer onto these when its kind changes, so it never
    hard-codes which kinds take an x (``slots.slots_of`` is the owner)."""
    from scistackplot.model.slots import slots_of

    spec = _spec()
    report = sp.capabilities(spec, sp.layer_table(frame, spec))
    assert report["kinds"], "an x–y plot offers kinds"
    for entry in report["kinds"]:
        assert entry["slots"] == list(slots_of(PlotKind(entry["kind"]))), entry["kind"]
    for layer in report["layers"]:
        assert all("slots" in k for k in layer["kinds"]), "layer kinds inherit the entry"
