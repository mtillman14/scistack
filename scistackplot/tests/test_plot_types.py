"""User plot types as first-class as the built-in kinds, stage 1.

``.claude/plan-plot-types-first-class.md``. A ``plot_`` function with an
``ax`` parameter is a plot type: its signature declares its data slots and
its options, an optional ``accepts`` attribute narrows where it is offered,
and it joins the same kind list as the built-ins. These tests pin what the
signature means, how option values are read and passed, that the value
column is named after the parameter, and that a script can draw one.
"""

from __future__ import annotations

from typing import Literal, Optional

import pandas as pd
import pytest

from spec_helpers import one_layer  # noqa: E402
from scistackplot import (
    BUILTIN_KINDS,
    CustomCall,
    CustomPlot,
    PlotKind,
    PlotSpec,
    Role,
    RoleError,
    capabilities,
    custom_capabilities,
    inspect_function,
    option_values,
    render,
    resolve_custom,
    restore_spec,
    template_source,
)
from scistackplot.export.custom import CHOICE, INTEGER, NUMBER, TEXT, TOGGLE, draw, type_label
from scistackplot.model.shape import Shape

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402


CALLS: list[dict] = []


def plot_dots(
    y,
    ax,
    context=None,
    size: float = 10.0,
    count: int = 3,
    filled: bool = True,
    label: str = "mean",
    side: Literal["left", "right"] = "right",
    limit: Optional[float] = None,
    palette: dict = None,  # no control: kept at its default
):
    """Dots for every sample, and a line at the mean."""
    CALLS.append({"y": y, "context": context, "size": size, "side": side, "count": count})
    ax.scatter(range(len(y)), y["y"], s=size)


def plot_pairs(y, x, ax):
    ax.scatter(x["x"], y["y"])


def plot_whole(y, filename):
    """Figure level: not a plot type."""
    return plt.figure()


def draw_dots(y, ax):
    """Takes ax but is not named plot_: not a plot type."""


def _spec(function="plot_dots", custom: "CustomPlot | None" = None, **changes) -> PlotSpec:
    """A plot-type layer: its slot is the function's data parameter ``y``."""
    from scistackplot import Layer, Slot

    layer = Layer(
        "StepLength",
        PlotKind.CUSTOM,
        {"y": Slot("StepLength")},
        custom=custom or CustomPlot(function=function),
    )
    base = dict(
        roles={"session": Role.GROUP, "trial": Role.COLLAPSE, "subject": Role.COLLAPSE},
        groups=["session"],
    )
    base.update(changes)
    return PlotSpec(layers=[layer], **base)


@pytest.fixture(autouse=True)
def _clear_calls():
    CALLS.clear()
    yield
    plt.close("all")


# ---------------------------------------------------------------------------
# The signature is the declaration
# ---------------------------------------------------------------------------


def test_parameters_without_a_default_are_data_slots():
    signature = inspect_function(plot_pairs)
    assert signature.data_params == ("y", "x")
    assert signature.is_plot_type


def test_parameters_with_a_default_are_options_with_controls():
    signature = inspect_function(plot_dots)
    controls = {o.name: o.control for o in signature.options}
    assert controls == {
        "size": NUMBER,
        "count": INTEGER,
        "filled": TOGGLE,
        "label": TEXT,
        "side": CHOICE,
        "limit": NUMBER,
    }
    assert signature.option("side").choices == ("left", "right")
    assert signature.option("limit").nullable
    assert signature.hidden_options == ("palette",)
    assert "context" not in controls and "ax" not in controls


def test_label_description_and_section_come_from_the_name_and_docstring():
    signature = inspect_function(plot_dots)
    assert signature.label == "Dots"
    assert signature.description == "Dots for every sample, and a line at the mean."
    assert signature.summary()["section"] is None
    library = inspect_function(plot_dots, name="emg_tools.plot_dots")
    assert library.function == "emg_tools.plot_dots"
    assert library.summary()["section"] == "emg_tools"
    assert type_label("lib.plot_rain_cloud") == "Rain cloud"


@pytest.mark.parametrize(
    "fn, expected", [(plot_dots, True), (plot_whole, False), (draw_dots, False)],
    ids=["plot_-with-ax", "no-ax", "not-plot_"],
)
def test_a_plot_type_is_a_plot_function_that_takes_ax(fn, expected):
    assert inspect_function(fn).is_plot_type is expected


def test_accepts_is_read_from_a_plain_attribute():
    def plot_box(y, ax):
        pass

    plot_box.accepts = {"shapes": ["scalar", "nonsense"], "needs_sample": True}
    accepts = inspect_function(plot_box).accepts
    assert accepts.shapes == frozenset({Shape.SCALAR})  # the unknown one is ignored
    assert accepts.needs_sample


# ---------------------------------------------------------------------------
# Option values
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name, value, expected",
    [("count", 2.0, 2), ("size", 2, 2.0), ("filled", False, False), ("side", "left", "left"),
     ("limit", None, None)],
)
def test_json_values_are_coerced_to_the_options_type(name, value, expected):
    option = inspect_function(plot_dots).option(name)
    assert option.coerce(value) == expected


@pytest.mark.parametrize(
    "name, value",
    [("count", True), ("count", 2.5), ("size", "big"), ("side", "up"), ("size", None)],
)
def test_a_value_of_the_wrong_type_is_refused(name, value):
    with pytest.raises(ValueError, match=name):
        inspect_function(plot_dots).option(name).coerce(value)


def test_stored_values_the_function_no_longer_takes_are_dropped_with_a_note():
    values, notes = option_values(
        inspect_function(plot_dots), {"size": 4, "gone": 1, "side": "up"}
    )
    assert values == {"size": 4.0}
    assert any("'gone'" in n for n in notes)
    assert any("side" in n and "'right'" in n for n in notes)


def test_options_survive_the_spec_round_trip():
    spec = _spec(custom=CustomPlot(function="plot_dots", options={"size": 4.0, "side": "left"}))
    again = PlotSpec.from_dict(spec.to_dict())
    assert again.layers[0].custom.options == {"size": 4.0, "side": "left"}
    restored = restore_spec(spec.to_dict())
    assert restored.spec.layers[0].custom.options == {"size": 4.0, "side": "left"}


def test_a_stored_option_that_is_not_json_scalar_is_dropped():
    raw = _spec().to_dict()
    raw["layers"][0]["custom"]["options"] = {"size": 4.0, "bad": [1, 2]}
    assert CustomPlot.from_dict(raw["layers"][0]["custom"]).options == {"size": 4.0}


# ---------------------------------------------------------------------------
# What one call receives
# ---------------------------------------------------------------------------


def _call(fn, table, variables=None) -> CustomCall:
    variables = variables or {"y": "StepLength"}
    return CustomCall(fn=fn, inputs={p: table for p in variables}, variables=variables)


def test_the_value_column_is_named_after_the_parameter(scalar_table):
    figure = resolve_custom(_spec(), _call(plot_dots, scalar_table))[0]
    y = figure.custom.arguments({})["y"]
    assert "y" in y.columns and "StepLength" not in y.columns


def test_options_set_on_the_spec_are_passed_and_the_rest_keep_their_defaults(scalar_table):
    spec = _spec(custom=CustomPlot(function="plot_dots", options={"size": 4, "side": "left"}))
    figure = resolve_custom(spec, _call(plot_dots, scalar_table))[0]
    kwargs = figure.custom.arguments({})
    assert kwargs["size"] == 4.0 and kwargs["side"] == "left"
    assert "count" not in kwargs  # the function's own default applies


def test_context_label_names_the_parameters_variable(scalar_table):
    figure = resolve_custom(_spec(), _call(plot_dots, scalar_table))[0]
    plt.close(draw(figure))
    context = CALLS[0]["context"]
    assert context.label("y") == "StepLength"


def test_a_parameter_named_like_a_schema_key_is_refused(scalar_table):
    def plot_by_session(session, ax):
        pass

    spec = _spec(function="plot_by_session")
    with pytest.raises(RoleError, match="Rename the parameter"):
        resolve_custom(spec, _call(plot_by_session, scalar_table, {"session": "StepLength"}))


# ---------------------------------------------------------------------------
# One kind list
# ---------------------------------------------------------------------------


def test_plot_types_join_the_builtin_kinds_in_one_list(scalar_table):
    spec = PlotSpec.of("StepLength", PlotKind.BOX, roles={"session": Role.GROUP, "trial": Role.COLLAPSE, "subject": Role.COLLAPSE}, groups=["session"])
    types = [inspect_function(plot_dots), inspect_function(plot_whole)]
    caps = capabilities(spec, scalar_table, plot_types=types)
    builtins = [e for e in caps["kinds"] if "function" not in e]
    users = [e for e in caps["kinds"] if "function" in e]
    assert {e["kind"] for e in builtins} <= {str(k) for k in BUILTIN_KINDS}
    assert [e["function"] for e in users] == ["plot_dots"]  # figure level is not listed
    assert users[0]["available"] and users[0]["type"]["label"] == "Dots"
    assert "custom" not in caps["available"]  # `available` names built-in kinds


def test_accepts_greys_a_type_out_with_the_reason(scalar_table, series_table):
    def plot_box(y, ax):
        pass

    plot_box.accepts = {"shapes": ["scalar"], "needs_sample": True}
    signature = inspect_function(plot_box)
    no_sample = PlotSpec.of("StepLength", roles={"session": Role.GROUP, "trial": Role.ITERATE, "subject": Role.ITERATE}, groups=["session"])
    entry = capabilities(no_sample, scalar_table, plot_types=[signature])["kinds"][-1]
    assert not entry["available"] and "Average over" in entry["reason"]

    series = PlotSpec.of("Signal", roles={"subject": Role.COLLAPSE})
    entry = capabilities(series, series_table, plot_types=[signature])["kinds"][-1]
    assert not entry["available"] and "1d" in entry["reason"]


def test_a_selected_plot_type_keeps_the_whole_grid(scalar_table):
    caps = custom_capabilities(_spec(), _call(plot_dots, scalar_table))
    kinds = caps["kinds"]
    assert any("function" not in e for e in kinds), "built-ins must stay selectable"
    assert [e["function"] for e in kinds if "function" in e] == ["plot_dots"]
    assert caps["custom"]["type"]["options"]
    assert caps["custom"]["option_values"] == {}


def test_a_figure_level_function_keeps_its_locked_grid(scalar_table):
    caps = custom_capabilities(
        _spec(function="plot_whole"),
        CustomCall(
            fn=plot_whole,
            inputs={"y": scalar_table},
            variables={"y": "StepLength"},
            constants={"filename": None},
        ),
    )
    assert [e["kind"] for e in caps["kinds"]] == ["custom"]


# ---------------------------------------------------------------------------
# Out of the GUI
# ---------------------------------------------------------------------------


def test_a_script_renders_a_plot_type(scalar_table):
    spec = _spec(custom=CustomPlot(function="plot_dots", options={"size": 2}))
    figure = render(scalar_table, spec, plot_types=[plot_dots])
    assert len(CALLS) == 1 and CALLS[0]["size"] == 2.0
    plt.close(figure)


def test_a_script_must_pass_the_function(scalar_table):
    with pytest.raises(ValueError, match=r"plot_types=\[plot_dots\]"):
        render(scalar_table, _spec(), plot_types=[])


def test_a_library_name_finds_the_function_by_its_bare_name(scalar_table):
    spec = _spec(custom=CustomPlot(function="emg_tools.plot_dots"))
    plt.close(render(scalar_table, spec, plot_types=[plot_dots]))
    assert len(CALLS) == 1


def test_a_second_slot_must_be_named(scalar_table):
    with pytest.raises(ValueError, match="'x'"):
        render(scalar_table, _spec(function="plot_pairs"), plot_types=[plot_pairs])


def test_a_plot_type_works_with_no_framework():
    fig, ax = plt.subplots()
    plot_dots(pd.DataFrame({"y": [1.0, 2.0]}), ax=ax)
    assert CALLS[0]["context"] is None


# ---------------------------------------------------------------------------
# The "New plot type" template
# ---------------------------------------------------------------------------


def test_the_template_is_a_working_plot_type(scalar_table):
    namespace: dict = {}
    exec(compile(template_source("plot_mine"), "<template>", "exec"), namespace)
    fn = namespace["plot_mine"]
    signature = inspect_function(fn)
    assert signature.is_plot_type and signature.data_params == ("y",)
    assert {o.name for o in signature.options} == {"marker_size", "show_mean", "style"}
    assert signature.accepts.shapes == frozenset({Shape.SCALAR})
    plt.close(render(scalar_table, _spec(function="plot_mine"), plot_types=[fn]))
    # and with a plain axes, no framework
    fig, ax = plt.subplots()
    fn(pd.DataFrame({"y": [1.0, 2.0, 3.0]}), ax)


@pytest.mark.parametrize("name", ["mine", "plot-mine", "plot_ mine"])
def test_the_template_needs_a_plot_name(name):
    with pytest.raises(ValueError, match="plot_"):
        template_source(name)
