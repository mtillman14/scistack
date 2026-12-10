"""Exporting a figure of a several-column variable (``ColName``) to the pipeline.

A field factor lives inside each record, so ``for_each`` cannot iterate it.
Both generators wrote ``ColName=[]`` into the call, and every run failed with
"'ColName' is not a schema column" (found 2026-12-03 writing the plotting
walkthrough on Best Player's ``GameStats``). The owner is
``endpoint.endpoint_iterate_keys``: a field factor narrowed to one column is
no fan-out (the step melts the record itself); several columns are refused
with the reason. These run the generated code through a real ``for_each``.
"""

from __future__ import annotations

import pytest

from scistackplot import CustomPlot, Filter, Layer, PlotKind, PlotSpec, Role, Slot

from scistackplotdb import (
    EndpointExportError,
    PlotTypeExportError,
    ScidbSource,
    endpoint_iterate_keys,
    generate_endpoint,
    generate_plot_type_endpoint,
)

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")

CALLS: list = []


def plot_field_marks(y, ax, context=None):
    CALLS.append(y.copy())
    ax.plot(range(len(y)), [len(v) for v in y["y"]], "o")


def _spec(columns, **kw) -> PlotSpec:
    return PlotSpec.of("Emg", roles=ROLES, groups=["session"], filters=[Filter("ColName", include=columns)], **kw)


ROLES = {"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.COLLAPSE}


def _custom_spec(columns) -> PlotSpec:
    """The plot type's slot is its data parameter, `y`."""
    return PlotSpec(
        layers=[Layer("Emg", PlotKind.CUSTOM, {"y": Slot("Emg")}, custom=CustomPlot("plot_field_marks"))],
        roles=ROLES, groups=["session"], filters=[Filter("ColName", include=columns)],
    )


def _run(code, inputs, tmp_path):
    from scidb import PathOutput, for_each

    from conftest import StepLengthFigure

    namespace: dict = {}
    exec(compile(code.function_source, "<generated>", "exec"), namespace)
    keys = {key: [] for key in code.iterate_keys}
    result = for_each(
        namespace[code.function_name],
        inputs={**inputs, "filename": PathOutput(str(tmp_path / "{subject}.png"), name="out")},
        as_table=code.as_table,
        save=False,
        **keys,
    )
    return result


def test_one_column_is_not_an_iteration_key(seeded):
    table = ScidbSource(seeded).get_table(["Emg"])
    assert "ColName" in [f.name for f in table.field_factors]
    assert endpoint_iterate_keys(_spec(["RTA"], kind=PlotKind.LINE), table) == ["subject"]


def test_several_columns_are_refused_naming_them(seeded):
    table = ScidbSource(seeded).get_table(["Emg"])
    with pytest.raises(EndpointExportError, match="one figure per ColName") as info:
        endpoint_iterate_keys(_spec(["RTA", "LMG"], kind=PlotKind.LINE), table)
    assert "RTA" in str(info.value) and "LMG" in str(info.value)


def test_a_built_in_figure_of_one_column_runs_in_the_pipeline(seeded, tmp_path):
    pytest.importorskip("seaborn")
    from conftest import Emg

    spec = _spec(["RTA"], kind=PlotKind.LINE)
    code = generate_endpoint(spec, ScidbSource(seeded).layer_table(spec))
    assert "ColName=[]" not in code.foreach_source
    assert code.as_table == ["emg"]
    _run(code, {"emg": Emg}, tmp_path)
    assert (tmp_path / "01.png").exists()


def test_a_plot_type_figure_of_one_column_runs_in_the_pipeline(seeded, tmp_path):
    from conftest import Emg

    table = ScidbSource(seeded).get_table(["Emg"])
    spec = _custom_spec(["RTA"])
    code = generate_plot_type_endpoint(spec, {"Emg": table}, import_from=__name__)
    assert code.iterate_keys == ["subject"]
    CALLS.clear()
    _run(code, {"y": Emg}, tmp_path)
    assert CALLS, "the plot type was called"
    assert all(set(frame["ColName"].astype(str)) == {"RTA"} for frame in CALLS)
    assert (tmp_path / "01.png").exists()


def test_a_plot_type_refusal_is_still_a_plot_type_export_error(seeded):
    table = ScidbSource(seeded).get_table(["Emg"])
    spec = _custom_spec(["RTA", "LMG"])
    with pytest.raises(EndpointExportError):
        generate_plot_type_endpoint(spec, {"Emg": table}, import_from=__name__)
    assert issubclass(PlotTypeExportError, EndpointExportError)
