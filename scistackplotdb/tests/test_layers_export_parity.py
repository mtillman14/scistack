"""
What the exports produce for a plot of several layers equals what the preview
drew (layers plan, Stage 7).

The preview reads ``ScidbSource.layer_table`` (one owner of loading, stacking
and the x join); the exported endpoint rebuilds the same stack from one
``for_each`` input per slot (``codegen._layer_preamble``). Asserting on the
generated text would pass while the two drifted apart, so the generated
function is RUN on the frames ``for_each`` would hand it and its drawn points
are compared with the preview's. Also pinned: a multi-layer spec survives the
codegen round trip (``extract_spec``), and Save data keeps the layer each row
belongs to.
"""

from __future__ import annotations

import inspect

import pytest
from scistackplot import Layer, PlotKind, PlotSpec, Role, Slot, plot_data, resolve
from scistackplot.export.codegen import extract_spec
from scistackplot.model.compiled import LAYER_FACTOR
from scistackplot.reduce.resolved import X, Y

from scistackplotdb import ScidbSource, generate_endpoint

pytest.importorskip("seaborn")

KEYS = ["subject", "session", "trial"]
ROLES = {"subject": Role.GROUP, "session": Role.GROUP, "trial": Role.GROUP}


@pytest.fixture
def scaled(seeded):
    """A second trial-level scalar from a pipeline step (so it carries real
    provenance), plotted against the subject-level ``Mass``."""
    from scidb import for_each

    from conftest import Scaled, StepLength

    def double_it(value):
        return float(value) * 2.0

    for_each(double_it, inputs={"value": StepLength}, outputs=[Scaled], subject=[], session=[], trial=[])
    return seeded


def _xy(name: str, y: str, **variant) -> Layer:
    return Layer(
        name,
        PlotKind.SCATTER,
        {"y": Slot(y, variant=dict(variant)), "x": Slot("Mass")},
    )


def _two_xy_spec() -> PlotSpec:
    return PlotSpec(
        name="Step length vs mass",
        layers=[_xy("Raw", "StepLength"), _xy("Scaled", "Scaled")],
        roles=ROLES,
        groups=["trial", "session", "subject"],
        color="subject",
    )


def _inputs(source: ScidbSource, function) -> list:
    """The frames ``for_each(as_table=...)`` hands the endpoint: per input,
    the schema keys the variable is recorded at plus its own column, in
    signature order."""
    frames = []
    for param in inspect.signature(function).parameters:
        if param == "filename":
            frames.append("figure.png")
            continue
        variable = {"mass": "Mass", "steplength": "StepLength", "scaled": "Scaled"}[param]
        frame = source.get_table([variable]).frame
        # Only the keys the variable is recorded at: subject-level Mass has
        # no session / trial (the table's columns for them are empty).
        keys = [k for k in KEYS if k in frame.columns and frame[k].notna().any()]
        frames.append(frame[[*keys, variable]].reset_index(drop=True))
    return frames


def _drawn_points(figure) -> set[tuple[float, float]]:
    points = set()
    for ax in figure.axes:
        for collection in ax.collections:
            for x, y in collection.get_offsets():
                points.add((round(float(x), 6), round(float(y), 6)))
    return points


def _previewed_points(spec: PlotSpec, table) -> set[tuple[float, float]]:
    points = set()
    for plot in resolve(spec, table):
        for panel in plot.panels:
            for x, y in zip(panel.frame[X], panel.frame[Y]):
                points.add((round(float(x), 6), round(float(y), 6)))
    return points


def test_a_two_layer_xy_endpoint_draws_what_the_preview_drew(scaled):
    import matplotlib.pyplot as plt

    source = ScidbSource(scaled)
    spec = _two_xy_spec()
    table = source.layer_table(spec)
    code = generate_endpoint(spec, table)

    # One input per variable: Mass is read once though both layers' x use it.
    assert '"mass": Mass,' in code.foreach_source
    assert '"steplength": StepLength,' in code.foreach_source
    assert '"scaled": Scaled,' in code.foreach_source

    namespace: dict = {}
    exec(compile(code.function_source, "<generated>", "exec"), namespace)  # noqa: S102
    function = namespace[code.function_name]
    figure = function(*_inputs(source, function))
    try:
        drawn = _drawn_points(figure)
    finally:
        plt.close(figure)

    previewed = _previewed_points(spec, table)
    assert len(previewed) == 2 * len(source.get_table(["StepLength"]).frame), "both layers, every record"
    assert drawn == previewed


def test_a_multi_layer_spec_survives_the_codegen_round_trip(scaled):
    spec = PlotSpec(
        name="Pinned",
        layers=[_xy("Raw", "StepLength"), _xy("Scaled v1", "Scaled", **{"Code:double_it": "3f9c2ab"})],
        roles=ROLES,
        groups=["trial", "session", "subject"],
    )
    code = generate_endpoint(spec, ScidbSource(scaled).layer_table(spec))
    assert extract_spec(code.source) == spec


def test_save_data_keeps_each_rows_layer(scaled):
    source = ScidbSource(scaled)
    spec = _two_xy_spec()
    data = plot_data(spec, source.layer_table(spec))

    assert LAYER_FACTOR in data.columns
    assert data[LAYER_FACTOR].value_counts().to_dict() == {"Raw": 12, "Scaled": 12}
    # Two variables share the stacked value column, so it keeps its neutral
    # name and `Layer` says whose each row is; the shared x is named for its
    # variable (`compiled.export_names`).
    assert data.columns.tolist() == [*KEYS, LAYER_FACTOR, "y", "Mass"]
