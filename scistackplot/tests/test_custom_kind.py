"""Custom plot kinds, Stage 1: the spec (``.claude/plan-custom-plot-kinds.md``).

A ``plot_`` function draws a ``PlotKind.CUSTOM`` figure, named by
``PlotSpec.custom``. This file pins the rules that hold before anything is
drawn: the pairing of kind and function, that the kind grid never offers the
function, how it serialises, and how a preset treats it. Round-trip coverage
of every field is ``test_restore.py`` (``full_custom_spec``).
"""

from __future__ import annotations

import pytest

from scistackplot import (
    BUILTIN_KINDS,
    CustomPlot,
    LongTable,
    NoteKind,
    PlotKind,
    PlotSpec,
    Role,
    RoleError,
    apply_preset,
    capabilities,
    make_template,
    validate,
)
from scistackplot.model.roles import custom_kind_problem


def _custom(**changes) -> PlotSpec:
    base = dict(
        measures=["StepLength"],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        groups=["session"],
        kind=PlotKind.CUSTOM,
        custom=CustomPlot(function="plot_steps", inputs={"steps": "StepLength"}),
    )
    base.update(changes)
    return PlotSpec(**base)


def _box(**changes) -> PlotSpec:
    base = dict(
        measures=["StepLength"],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        groups=["session"],
        kind=PlotKind.BOX,
    )
    base.update(changes)
    return PlotSpec(**base)


# ---------------------------------------------------------------------------
# The kind and its function come together
# ---------------------------------------------------------------------------


def test_builtin_kinds_are_every_kind_but_custom():
    assert PlotKind.CUSTOM not in BUILTIN_KINDS
    assert set(BUILTIN_KINDS) | {PlotKind.CUSTOM} == set(PlotKind)


def test_a_custom_kind_with_its_function_is_accepted(scalar_table):
    assert custom_kind_problem(_custom()) is None
    validate(_custom(), scalar_table)


@pytest.mark.parametrize(
    "custom", [None, CustomPlot(function="")], ids=["no-block", "no-name"]
)
def test_a_custom_kind_without_a_function_is_refused(scalar_table, custom):
    spec = _custom(custom=custom)
    with pytest.raises(RoleError, match="plot_ function"):
        validate(spec, scalar_table)


def test_a_builtin_kind_naming_a_function_is_refused(scalar_table):
    spec = _box(custom=CustomPlot(function="plot_steps"))
    with pytest.raises(RoleError, match="plot_steps"):
        validate(spec, scalar_table)


# ---------------------------------------------------------------------------
# The kind grid
# ---------------------------------------------------------------------------


def test_without_plot_types_the_grid_lists_the_builtins_only(scalar_table):
    # User plot types join only when passed (test_plot_types.py).

    caps = capabilities(_box(), scalar_table)
    listed = {entry["kind"] for entry in caps["kinds"]}
    assert "custom" not in listed
    assert "custom" not in caps["available"]
    assert listed == {str(kind) for kind in BUILTIN_KINDS}


# ---------------------------------------------------------------------------
# Serialisation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("as_table", [True, False, ["steps"]])
def test_as_table_round_trips(as_table):
    spec = _custom(custom=CustomPlot(function="plot_steps", as_table=as_table))
    back = PlotSpec.from_json(spec.to_json())
    assert back.custom == spec.custom
    assert back.custom.as_table == as_table


def test_a_builtin_spec_writes_no_custom_block():
    assert "custom" not in _box().to_dict()


# ---------------------------------------------------------------------------
# Presets: the plot type is TEMPLATE, like the kind
# (.claude/plan-plot-types-first-class.md; it was DATA before 2026-12-02)
# ---------------------------------------------------------------------------


def plot_steps(steps, ax, size: float = 3.0):
    pass


def test_a_preset_carries_a_plot_type_and_its_options_to_another_variable():
    template = make_template(
        _custom(custom=CustomPlot(function="plot_steps", options={"size": 5.0}))
    )
    assert template["custom"]["function"] == "plot_steps"
    spec = apply_preset(template, _box()).spec
    assert spec.kind is PlotKind.CUSTOM
    assert spec.custom.function == "plot_steps"
    assert spec.custom.options == {"size": 5.0}


def test_a_builtin_preset_replaces_a_plot_type():
    spec = apply_preset(make_template(_box()), _custom()).spec
    assert spec.kind is PlotKind.BOX
    assert spec.custom is None


def test_a_preset_naming_no_plot_type_falls_back_with_a_note():
    """A preset saved while ``custom`` was DATA has the kind and no function."""
    template = make_template(_box())
    template["kind"] = "custom"
    result = apply_preset(template, _box())
    assert result.spec.kind is not PlotKind.CUSTOM and result.spec.custom is None
    assert [n.path for n in result.notes if n.kind is NoteKind.KIND_UNAVAILABLE] == ["kind"]


def test_a_preset_plot_type_is_checked_against_the_projects_types(scalar_table: LongTable):
    from scistackplot import inspect_function

    template = make_template(_custom())
    kept = apply_preset(template, _box(), table=scalar_table, plot_types=[inspect_function(plot_steps)])
    assert kept.spec.custom.function == "plot_steps"

    moved = apply_preset(
        template, _box(), table=scalar_table,
        plot_types=[inspect_function(plot_steps, name="emg_tools.plot_steps")],
    )
    assert moved.spec.custom.function == "emg_tools.plot_steps"
    assert any("emg_tools.plot_steps" in n.message for n in moved.notes)

    missing = apply_preset(template, _box(), table=scalar_table, plot_types=[])
    assert missing.spec.kind is not PlotKind.CUSTOM and missing.spec.custom is None
    assert any("not found" in n.message for n in missing.notes)


def test_a_preset_plot_type_the_target_cannot_take_falls_back(scalar_table: LongTable):
    from scistackplot import inspect_function

    def plot_series(y, ax):
        pass

    plot_series.accepts = {"shapes": ["1d"]}
    template = make_template(_custom(custom=CustomPlot(function="plot_series")))
    result = apply_preset(
        template, _box(), table=scalar_table, plot_types=[inspect_function(plot_series)]
    )
    assert result.spec.kind is not PlotKind.CUSTOM
    assert any("Series" in n.message for n in result.notes)
