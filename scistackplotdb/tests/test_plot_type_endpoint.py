"""A plot type's figure, added to the pipeline (.claude/plan-plot-types-first-class.md, stage 5).

The generated endpoint embeds the spec and calls ``scistackplot.render`` with
the plot type, so the pipeline draws with the renderer the preview used. This
runs the generated function through a real ``for_each`` and checks that, per
figure, the plot type is handed the same rows as in Plot Studio; that a
second slot is wired; that hooks-off is written; and that what cannot be
reproduced yet is refused with the reason.
"""

from __future__ import annotations

import pandas as pd
import pytest

from scistackplot import CustomCall, CustomPlot, Layer, PlotKind, PlotSpec, Role, Slot, resolve_custom
from scistackplotdb import (
    PlotTypeExportError,
    ScidbSource,
    generate_plot_type_endpoint,
)

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")

CALLS: list[dict] = []


def plot_endpoint_dots(y, ax, context=None, size: float = 5.0):
    """Records what it was handed."""
    CALLS.append({"y": y.copy(), "size": size})
    ax.plot(range(len(y)), y["y"].to_numpy(), "o", markersize=size)


def plot_endpoint_pairs(y, mass, ax):
    CALLS.append({"y": y.copy(), "mass": mass.copy()})


def _spec(function="plot_endpoint_dots", **custom) -> PlotSpec:
    return PlotSpec(layers=[Layer("StepLength", PlotKind.CUSTOM, {"y": Slot("StepLength")}, custom=CustomPlot(function=function, **custom))], roles={"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.COLLAPSE}, groups=["session"])


def _rows(frame: pd.DataFrame, columns: list[str]) -> list[tuple]:
    return sorted(tuple(str(v) for v in row) for row in frame[columns].itertuples(index=False))


def _run_generated(code, inputs, tmp_path):
    from scidb import PathOutput, for_each

    from conftest import StepLengthFigure

    namespace: dict = {}
    exec(compile(code.function_source, "<generated>", "exec"), namespace)
    fn = namespace[code.function_name]
    for_each(
        fn,
        inputs={**inputs, "filename": PathOutput(str(tmp_path / "{subject}.png"), name="out")},
        as_table=code.as_table,
        save=False,
        subject=[],
    )
    return fn


def test_the_pipeline_hands_the_plot_type_what_plot_studio_did(seeded, tmp_path):
    from conftest import StepLength

    source = ScidbSource(seeded)
    table = source.get_table(["StepLength"])
    spec = _spec(options={"size": 2})

    CALLS.clear()
    call = CustomCall(fn=plot_endpoint_dots, inputs={"y": table}, variables={"y": "StepLength"})
    studio = {
        str(figure.figure_key["subject"]): figure.custom.arguments({})["y"]
        for figure in resolve_custom(spec, call)
    }

    code = generate_plot_type_endpoint(spec, {"StepLength": table}, import_from=__name__)
    assert f"from {__name__} import plot_endpoint_dots" in code.function_source
    assert "render(tables, spec, plot_types=[plot_endpoint_dots])" in code.function_source
    assert code.iterate_keys == ["subject"]

    CALLS.clear()
    _run_generated(code, {"y": StepLength}, tmp_path)
    assert len(CALLS) == len(studio)
    assert all(c["size"] == 2.0 for c in CALLS), "the options travel with the spec"
    piped = {str(c["y"]["subject"].iloc[0]): c["y"] for c in CALLS}
    assert sorted(piped) == sorted(studio)
    for subject, frame in studio.items():
        columns = ["subject", "session", "y"]
        assert _rows(piped[subject], columns) == _rows(frame, columns), subject
    assert (tmp_path / "01.png").exists()


def test_a_second_slot_is_its_own_input(seeded, tmp_path):
    from conftest import Mass, StepLength

    source = ScidbSource(seeded)
    tables = {"StepLength": source.get_table(["StepLength"]), "Mass": source.get_table(["Mass"])}
    spec = PlotSpec(
        layers=[Layer("pairs", PlotKind.CUSTOM, {"y": Slot("StepLength"), "mass": Slot("Mass")}, custom=CustomPlot(function="plot_endpoint_pairs"))],
        roles={"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.COLLAPSE},
        groups=["session"],
    )
    code = generate_plot_type_endpoint(spec, tables, import_from=__name__)
    assert set(code.inputs) == {"y", "mass", "filename"}
    assert code.as_table == ["y", "mass"]
    CALLS.clear()
    _run_generated(code, {"y": StepLength, "mass": Mass}, tmp_path)
    assert CALLS and all(len(c["mass"]) == 1 for c in CALLS), "one subject's mass per figure"


def test_hooks_off_is_written_into_the_endpoint(seeded):
    from dataclasses import replace

    table = ScidbSource(seeded).get_table(["StepLength"])
    code = generate_plot_type_endpoint(replace(_spec(), hooks=False), {"StepLength": table}, import_from=__name__)
    assert f"{code.function_name}.figure_hooks = False" in code.function_source


def test_an_unimportable_plot_type_says_so(seeded):
    table = ScidbSource(seeded).get_table(["StepLength"])
    code = generate_plot_type_endpoint(_spec(), {"StepLength": table}, import_from=None)
    assert "could not be imported" in code.function_source


def test_a_grouping_variable_is_refused_with_the_reason(seeded):
    from scistackplot import FactorVariable

    table = ScidbSource(seeded).get_table(["StepLength"])
    spec = _spec()
    spec = PlotSpec.from_dict({
        **spec.to_dict(),
        "factor_variables": [FactorVariable(variable="Condition").to_dict()],
    })
    with pytest.raises(PlotTypeExportError, match="grouping variable"):
        generate_plot_type_endpoint(spec, {"StepLength": table}, import_from=__name__)
