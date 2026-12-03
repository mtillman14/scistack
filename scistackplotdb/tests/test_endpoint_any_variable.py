"""One generated plot function, any variable (plan stage 0 test 4 / stage 2).

A saved plot's pipeline function holds only the shared look and draws with
``scistackplot.render`` at run time for whichever variable scidb says fed it
(``context.inputs``). Run on StepLength and on Mass (another level), each
instance draws its own variable, from the rows the preview draws, with the
canvas's text overriding the look's.
"""

from __future__ import annotations

import pytest

from scistackplot import CANVAS_TEXT_FIELDS, CustomPlot, PlotKind, PlotSpec, Role
from scistackplotdb import ScidbSource
from scistackplotdb.figure_endpoint import (
    AgnosticExportError,
    generate_figure_endpoint,
    table_from_frame,
)

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")

DRAWN: list = []


def plot_endpoint_any(y, ax, context=None):
    DRAWN.append(list(y.iloc[:, -1]))
    ax.plot(range(len(y)), y.iloc[:, -1].to_numpy(), "o")


def _exec(code):
    namespace: dict = {"plot_endpoint_any": plot_endpoint_any}
    source = code.function_source.replace(
        "from test_endpoint_any_variable import plot_endpoint_any", ""
    )
    exec(compile(source, "<generated>", "exec"), namespace)
    return namespace[code.function_name]


def _run(fn, variable, name, tmp_path, **text):
    import scidb
    from scidb import PathOutput, for_each, load_figure

    for_each(
        fn,
        inputs={
            "df": getattr(__import__("conftest"), variable),
            "filename": PathOutput(str(tmp_path / "{name}" / "{subject}.png"), name=name),
            **text,
        },
        as_table=["df"],
        subject=[],
    )
    return load_figure(name, subject="01")


def test_generated_function_is_variable_agnostic(seeded, tmp_path):
    source = ScidbSource(seeded)
    table = source.get_table(["StepLength"])
    spec = PlotSpec(
        measures=["StepLength"],
        roles={"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.COLLAPSE},
        groups=["session"],
        kind=PlotKind.BOX,
    )
    code = generate_figure_endpoint(
        spec, table, input_variable="StepLength", function_name="plot_my_thing"
    )
    assert "display_params" in code.function_source
    assert "outputs=" not in code.foreach_source
    assert 'name="my_thing"' in code.foreach_source
    assert code.output_variable == ""
    assert code.path_template.startswith("plots/{name}/")
    fn = _exec(code)
    assert fn.display_params == CANVAS_TEXT_FIELDS

    a = _run(fn, "StepLength", "my_thing", tmp_path, title="Step length")
    b = _run(fn, "Mass", "my_thing_2", tmp_path, title="Mass", y_label="kg")
    assert a.data != b.data
    assert (tmp_path / "my_thing" / "01.png").exists()
    assert (tmp_path / "my_thing_2" / "01.png").exists()


def test_runtime_table_holds_the_preview_rows(seeded):
    """Parity: the table drawn at run time has the rows the preview draws."""
    from conftest import Mass, StepLength

    source = ScidbSource(seeded)
    for var in (StepLength, Mass):
        frame = var.load(as_df=True)
        frame = frame.rename(columns={"data": var.__name__})
        runtime = table_from_frame(frame, var.__name__)
        preview = source.get_table([var.__name__])
        keys = list(runtime.schema_levels)
        got = sorted(
            tuple(str(v) for v in r)
            for r in runtime.frame[[*keys, var.__name__]].itertuples(index=False)
        )
        want = sorted(
            tuple(str(v) for v in r)
            for r in preview.frame[[*keys, var.__name__]].dropna().itertuples(index=False)
        )
        assert got == want, var.__name__


def test_text_overrides_and_none_keeps_the_look(seeded):
    from scidb.figure_hooks import FigureInfo
    from scistackplotdb.figure_endpoint import draw

    from conftest import StepLength

    source = ScidbSource(seeded)
    table = source.get_table(["StepLength"])
    spec = PlotSpec(measures=["StepLength"], roles={"subject": Role.COLLAPSE,
                    "session": Role.GROUP, "trial": Role.COLLAPSE}, groups=["session"],
                    kind=PlotKind.BOX)
    spec = spec.__class__.from_dict({**spec.to_dict(), "style": {"x_label": "Session"}})
    from scistackplot import make_template

    look = make_template(spec)
    frame = StepLength.load(as_df=True).rename(columns={"data": "StepLength"})
    ctx = FigureInfo(inputs={"df": "StepLength"})
    fig = draw(look, {"df": frame}, ctx, fallback={"df": "StepLength"}, title="T", y_label=None)
    texts = {t.get_text() for t in fig.findobj(matplotlib.text.Text)}
    assert "T" in texts
    assert "Session" in texts  # x_label None -> the look's own


def test_plot_type_figure_is_agnostic_too(seeded, tmp_path):
    source = ScidbSource(seeded)
    table = source.get_table(["StepLength"])
    spec = PlotSpec(
        measures=["StepLength"],
        roles={"subject": Role.ITERATE, "session": Role.COLLAPSE, "trial": Role.COLLAPSE},
        kind=PlotKind.CUSTOM,
        custom=CustomPlot(function="plot_endpoint_any"),
    )
    code = generate_figure_endpoint(
        spec, table, input_variable="StepLength", function_name="plot_dots",
        tables={"StepLength": table}, import_from="test_endpoint_any_variable", first_slot="y",
    )
    namespace: dict = {"plot_endpoint_any": plot_endpoint_any}
    exec(compile(code.function_source.split("\n", 1)[1], "<generated>", "exec"), namespace)
    fn = namespace["plot_dots"]
    import scidb
    from scidb import PathOutput, for_each

    from conftest import Mass

    DRAWN.clear()
    for_each(
        fn,
        inputs={"y": Mass, "filename": PathOutput(str(tmp_path / "{subject}.png"), name="dots")},
        as_table=["y"],
        subject=[],
    )
    # Mass values (70 + subject), not step lengths (~1.2): the wired variable.
    assert DRAWN and all(v > 50 for values in DRAWN for v in values)


def test_unsupported_spec_is_refused_with_reason(seeded):
    source = ScidbSource(seeded)
    table = source.get_table(["StepLength"])
    spec = PlotSpec(measures=["StepLength"], kind=PlotKind.SCATTER, x_measure="Mass")
    with pytest.raises(AgnosticExportError, match="x variable"):
        generate_figure_endpoint(spec, table, input_variable="StepLength")
