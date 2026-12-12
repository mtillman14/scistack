"""The layered spec (plan .claude/plan-plot-studio-data-pane-cleanup.md, Stage 1).

A plot is a list of layers; a layer is a plot type and exactly one Variable
Variant per slot. These pin the spec's own rules: the shape round-trips, the
old shape is refused with one message, a slot holds one variant, layer names
are unique, and `model.slots` owns slots, families and axis lines.
"""

from __future__ import annotations

from dataclasses import replace

import pytest

from scistackplot.model import slots
from scistackplot.model.design import copy_design, design_diff
from scistackplot.model.design import unclassified_fields as design_unclassified
from scistackplot.model.presets import unclassified_fields as preset_unclassified
from scistackplot.model.spec import (
    OLD_SHAPE_KEYS,
    OLD_STYLE_KEYS,
    CustomPlot,
    Layer,
    LegacySpecError,
    PlotKind,
    PlotSpec,
    Slot,
)


def _line(name: str = "FilteredEMG", **variant: str) -> Layer:
    return Layer(name=name, kind=PlotKind.LINE, slots={"value": Slot("FilteredEMG", dict(variant))})


def _scatter() -> Layer:
    return Layer(
        name="Force vs Time",
        kind=PlotKind.SCATTER,
        slots={"x": Slot("Time"), "y": Slot("Force", {"filter.cut": "20"})},
    )


def _axis_line() -> Layer:
    return Layer(name="Peak", kind=PlotKind.AXIS_LINE, slots={"value": Slot("PeakTime")}, axis="y")


def test_a_layered_spec_round_trips() -> None:
    spec = PlotSpec(
        name="Overview",
        layers=[
            replace(_line(**{"Code:bandpass": "latest"}), summary=True, shade="gradient"),
            _scatter(),
            _axis_line(),
        ],
        figure_level="session",
    )
    assert PlotSpec.from_dict(spec.to_dict()) == spec
    assert PlotSpec.from_json(spec.to_json()) == spec


def test_frozen_and_follow_latest_survive_on_a_slot() -> None:
    layer = Layer(
        name="EMG",
        kind=PlotKind.LINE,
        slots={"value": Slot("EMG", {"Code:f": "latest"}, frozen={"Code:f": "v2"}, follow_latest=True)},
    )
    back = PlotSpec.from_dict(PlotSpec(layers=[layer]).to_dict())
    assert back.layers[0].slots["value"] == layer.slots["value"]


def test_the_axis_is_written_only_for_an_axis_line() -> None:
    assert "axis" not in _line().to_dict()
    assert _axis_line().to_dict()["axis"] == "y"


@pytest.mark.parametrize("key", OLD_SHAPE_KEYS)
def test_every_old_top_level_field_is_refused(key: str) -> None:
    with pytest.raises(LegacySpecError, match="older Plot Studio"):
        PlotSpec.from_dict({key: ["X"] if key == "measures" else None})


@pytest.mark.parametrize("key", OLD_STYLE_KEYS)
def test_every_style_field_that_moved_to_the_layer_is_refused(key: str) -> None:
    with pytest.raises(LegacySpecError, match=f"style.{key}"):
        PlotSpec.from_dict({"style": {key: 1}})


def test_custom_inputs_are_refused() -> None:
    raw = {"layers": [{"name": "a", "kind": "custom", "custom": {"function": "plot_x", "inputs": {"b": "B"}}}]}
    with pytest.raises(LegacySpecError, match="custom.inputs"):
        PlotSpec.from_dict(raw)


def test_a_slot_holds_exactly_one_variant() -> None:
    raw = {"layers": [{"name": "a", "kind": "line", "slots": {"value": {"variable": "X", "variant": {"p": ["1", "2"]}}}}]}
    with pytest.raises(ValueError, match="exactly ONE variant"):
        PlotSpec.from_dict(raw)


def test_layer_names_are_unique() -> None:
    raw = {"layers": [{"name": "a", "kind": "line"}, {"name": "a", "kind": "bar"}]}
    with pytest.raises(ValueError, match="unique"):
        PlotSpec.from_dict(raw)


def test_a_layer_needs_a_name_but_not_yet_a_kind() -> None:
    with pytest.raises(ValueError, match="no name"):
        PlotSpec.from_dict({"layers": [{"kind": "line"}]})
    # A blank layer ("+ Add layer"): its type comes with its first variable
    # (levels-first plan, Stage 2; tests/test_blank_layers.py).
    (blank,) = PlotSpec.from_dict({"layers": [{"name": "a"}]}).layers
    assert blank.kind is None


def test_the_empty_plot() -> None:
    empty = PlotSpec.empty()
    assert empty.is_empty
    assert empty.display_name() == "Empty plot"
    assert PlotSpec.from_dict(empty.to_dict()) == empty


def test_an_unnamed_plot_reads_as_its_layer_names() -> None:
    spec = PlotSpec(layers=[_line(), _scatter()])
    assert spec.display_name() == "FilteredEMG + Force vs Time"
    assert replace(spec, name="Mine").display_name() == "Mine"


def test_plotted_variables_are_every_slot_once_in_order() -> None:
    spec = PlotSpec(layers=[_line(), _scatter(), _line("FilteredEMG (2)")])
    assert spec.plotted_variables() == ["FilteredEMG", "Time", "Force"]


def test_joined_groupings_have_one_owner() -> None:
    """``CompiledSpec.joined_factor_variables`` is the one owner (found
    2026-12-09: a same-named PlotSpec METHOD read without a call was always
    truthy, so every exported plot said it was grouped by another variable)."""
    from scistackplot import compile_spec
    from scistackplot.model.spec import FactorVariable

    side, condition = FactorVariable("Gait", "Side"), FactorVariable("Condition")
    spec = PlotSpec.of("Gait", factor_variables=[side, condition])
    assert not hasattr(PlotSpec, "joined_factor_variables")
    assert compile_spec(spec).joined_factor_variables == [condition]


# ---- model.slots -----------------------------------------------------------


def test_slots_of_each_kind() -> None:
    assert slots.slots_of(PlotKind.SCATTER) == ("x", "y")
    assert slots.slots_of(PlotKind.CONNECTED) == ("x", "y")
    assert slots.slots_of(PlotKind.REGRESSION) == ("x", "y")
    for kind in (PlotKind.LINE, PlotKind.BAR, PlotKind.POINT, PlotKind.HISTOGRAM, PlotKind.HEATMAP, PlotKind.AXIS_LINE):
        assert slots.slots_of(kind) == ("value",)


def test_a_plot_function_s_slots_are_its_data_parameters_all_equal() -> None:
    assert slots.slots_of(PlotKind.CUSTOM, ["emg", "force"]) == ("emg", "force")
    with pytest.raises(ValueError, match="data parameters"):
        slots.slots_of(PlotKind.CUSTOM)


def test_kinds_that_stack_into_one_table_share_a_group() -> None:
    assert slots.stack_group(PlotKind.SCATTER) == slots.stack_group(PlotKind.CONNECTED) == slots.XY
    assert slots.stack_group(PlotKind.LINE) == slots.stack_group(PlotKind.BAND) == slots.SERIES
    assert slots.stack_group(PlotKind.POINT) == slots.stack_group(PlotKind.STRIP)
    # A kind in no shared group is its own: one type per figure.
    assert slots.stack_group(PlotKind.BOX) != slots.stack_group(PlotKind.VIOLIN)


def test_layers_of_other_stack_groups_are_reduced_apart_not_refused() -> None:
    """2026-12-10 (plan-plot-per-layer-reduction): a layer of another stack
    group, or one that reduces differently, starts its own reduction group;
    nothing is refused for it any more."""
    from scistackplot.model.compiled import reduction_groups

    point = Layer(name="Pts", kind=PlotKind.POINT, slots={"value": Slot("X")})
    connected = replace(_scatter(), name="Joined", kind=PlotKind.CONNECTED)
    assert slots.group_problem([_scatter(), connected, _axis_line()]) == {}
    assert slots.group_problem([_line(), point]) == {}

    def names(*layers):
        return [[layer.name for layer in group] for group in reduction_groups(PlotSpec(layers=list(layers)))]

    assert names(_scatter(), connected, _axis_line()) == [[_scatter().name, "Joined"]]
    assert names(_line(), point) == [[_line().name], ["Pts"]]
    # Same stack group, different Summary: reduced apart too.
    band = replace(_line(), name="Band", kind=PlotKind.BAND, summary=True)
    assert names(_line(), band) == [[_line().name], ["Band"]]
    # A later layer joins the FIRST group it fits, not only the last.
    assert names(_line(), point, replace(_line(), name="Again")) == [[_line().name, "Again"], ["Pts"]]
    # An axis line never sets the group, and needs a numeric axis to cross.
    assert list(slots.group_problem([point, _axis_line()])) == ["Peak"]
    assert list(slots.group_problem([_axis_line()])) == ["Peak"]


def test_axis_lines_are_not_drawn_layers() -> None:
    layers = [_line(), _axis_line()]
    assert slots.is_axis_line(layers[1])
    assert [layer.name for layer in slots.drawn_layers(layers)] == ["FilteredEMG"]


# ---- design sync and presets know every field --------------------------------


def test_every_plot_and_layer_field_is_classified_for_design_and_presets() -> None:
    assert design_unclassified() == ([], [])
    assert preset_unclassified() == ([], [])


def test_a_layer_s_display_settings_are_not_design() -> None:
    a = PlotSpec(layers=[_line()])
    restyled = PlotSpec(layers=[replace(_line(), colour="#ff0000", kind=PlotKind.BAND, line_weight=2.0)])
    revariant = PlotSpec(layers=[_line(**{"Code:f": "v2"})])
    assert design_diff(a, restyled) == []
    assert [d.path for d in design_diff(a, revariant)] == ["layers[FilteredEMG].slots"]


def test_design_sync_keeps_the_target_layer_s_look() -> None:
    source = PlotSpec(layers=[_line(**{"Code:f": "v2"})])
    target = PlotSpec(layers=[replace(_line(), colour="#ff0000", kind=PlotKind.BAND)])
    synced, _notes = copy_design(source, target)
    layer = synced.layers[0]
    assert layer.slots["value"].variant == {"Code:f": "v2"}
    assert (layer.colour, layer.kind) == ("#ff0000", PlotKind.BAND)


def test_custom_plot_has_no_inputs_field() -> None:
    assert "inputs" not in CustomPlot("plot_x").to_dict()
