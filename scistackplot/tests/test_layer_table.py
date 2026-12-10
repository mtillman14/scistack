"""Stage 2 of the layers plan: a layered spec's rows, for every source.

``reduce.layers.build_layer_table`` over hand-built one-variable tables, so
the rules hold with no database: each slot narrowed to ONE variant ("latest"
is one code version project-wide), a coarser x broadcast onto finer y, layers
stacked under a ``Layer`` factor, and a layer that cannot stack left out with
its reason rather than breaking the figure.
"""

from __future__ import annotations

import pandas as pd
import pytest

from scistackplot.model.compiled import LAYER_FACTOR, X_MEASURE, Y_MEASURE
from scistackplot.model.spec import Layer, PlotKind, PlotSpec, Slot
from scistackplot.model.table import LongTable
from scistackplot.reduce import omissions
from scistackplot.reduce.layers import ABSENT_NOT_RUN, build_layer_table
from scistackplot.reduce.variants import narrow_slot, short_label, slot_selection


def _force() -> LongTable:
    """Trial-level Force: subject 01 ran filt v1 and v2, subject 02 only v1."""
    rows = []
    for subject in ("01", "02"):
        for trial in ("1", "2"):
            rows.append({"subject": subject, "trial": trial, "Code:filt": "v1", "Force": 1.0})
            if subject == "01":
                rows.append({"subject": subject, "trial": trial, "Code:filt": "v2", "Force": 2.0})
    return LongTable.from_frame(
        pd.DataFrame(rows),
        factors=["Code:filt", "subject", "trial"],
        measures=["Force"],
        variant_factors=["Code:filt"],
        schema_levels=["subject", "trial"],
        name="Force",
    )


def _mass() -> LongTable:
    return LongTable.from_frame(
        pd.DataFrame([{"subject": "01", "Mass": 70.0}, {"subject": "02", "Mass": 80.0}]),
        factors=["subject"],
        measures=["Mass"],
        schema_levels=["subject"],
        name="Mass",
    )


def _session() -> LongTable:
    return LongTable.from_frame(
        pd.DataFrame([{"subject": "01", "session": "a", "Speed": 1.0}]),
        factors=["subject", "session"],
        measures=["Speed"],
        schema_levels=["subject", "session"],
        name="Speed",
    )


TABLES = {"Force": _force, "Mass": _mass, "Speed": _session}


def _table_for(variable: str, groupings: list) -> LongTable:
    return TABLES[variable]()


def _scatter(name: str = "Force vs Mass", **variant: str) -> Layer:
    return Layer(
        name=name,
        kind=PlotKind.SCATTER,
        slots={"x": Slot("Mass"), "y": Slot("Force", variant=dict(variant))},
    )


def test_latest_is_one_version_project_wide() -> None:
    narrowed = narrow_slot(_force(), Slot("Force"))
    assert narrowed.selection == {"Code:filt": "v2"}
    # Subject 02 never ran v2: listed, never drawn from v1.
    assert set(narrowed.frame["subject"]) == {"01"}
    assert narrowed.not_run["subject"].tolist() == ["02", "02"]
    assert narrowed.notes == ["filt v2: 2 location(s) were never run at it"]
    # One variant is not a factor: the variant column leaves.
    assert "Code:filt" not in narrowed.frame.columns


def test_a_pinned_version_draws_every_location_that_ran_it() -> None:
    narrowed = narrow_slot(_force(), Slot("Force", variant={"Code:filt": "v1"}))
    assert len(narrowed.frame) == 4 and not len(narrowed.not_run)


def test_a_saved_freeze_beats_the_slot_unless_it_follows_latest() -> None:
    frozen = Slot("Force", frozen={"Code:filt": "v1"})
    assert slot_selection(_force(), frozen) == {"Code:filt": "v1"}
    following = Slot("Force", frozen={"Code:filt": "v1"}, follow_latest=True)
    assert slot_selection(_force(), following) == {"Code:filt": "v2"}


def test_a_combination_never_run_says_so() -> None:
    narrowed = narrow_slot(_force(), Slot("Force", variant={"Code:filt": "v9"}))
    assert narrowed.frame.empty
    assert any("never run at filt v9 anywhere" in note for note in narrowed.notes)


def test_short_label_reads_function_then_level() -> None:
    assert short_label({"Code:filt": "v2", "filt.low_hz": "20"}) == "filt v2 · low_hz=20"


def test_layers_stack_under_a_layer_factor_with_x_broadcast() -> None:
    spec = PlotSpec(
        layers=[
            _scatter(),
            Layer(
                name="Force v1",
                kind=PlotKind.CONNECTED,
                slots={"x": Slot("Mass"), "y": Slot("Force", variant={"Code:filt": "v1"})},
            ),
        ]
    )
    table = build_layer_table(spec, _table_for)
    frame = table.frame
    assert table.measure_names == [Y_MEASURE, X_MEASURE]
    assert table.factor(LAYER_FACTOR).levels == ["Force vs Mass", "Force v1"]
    assert frame.groupby(LAYER_FACTOR).size().to_dict() == {"Force vs Mass": 2, "Force v1": 4}
    # Subject-level Mass on every trial, and it stays a subject-level measure.
    assert frame[frame["subject"] == "02"][X_MEASURE].unique().tolist() == [80.0]
    assert table.measure(X_MEASURE).keys == ["subject"]
    assert table.measure(Y_MEASURE).label == "Force" and table.measure(X_MEASURE).label == "Mass"


def test_a_coarser_y_is_broadcast_onto_finer_x() -> None:
    layer = Layer(
        name="Mass vs Force",
        kind=PlotKind.SCATTER,
        slots={"x": Slot("Force", variant={"Code:filt": "v1"}), "y": Slot("Mass")},
    )
    table = build_layer_table(PlotSpec(layers=[layer]), _table_for)
    # One row per trial (x's finer keys kept), each with its subject's Mass.
    assert len(table.frame) == 4 and table.schema_levels == ["subject", "trial"]
    assert table.frame.groupby("subject")[Y_MEASURE].first().to_dict() == {"01": 70.0, "02": 80.0}


def test_a_layer_of_another_group_is_its_own_table_not_left_out() -> None:
    """2026-12-10: the bar reduces apart from the scatter, so it gets its own
    stacked table (``LongTable.overlays``), never a "left out" note."""
    spec = PlotSpec(
        layers=[
            _scatter(),
            Layer(name="Bar", kind=PlotKind.BAR, slots={"value": Slot("Force")}),
            Layer(name="Peak", kind=PlotKind.AXIS_LINE, slots={"value": Slot("Mass")}),
        ]
    )
    table = build_layer_table(spec, _table_for)
    # The lead group: the scatter alone. One group of several declares its
    # Layer factor even with one level, so every layer is coloured apart.
    assert table.factor(LAYER_FACTOR).levels == ["Force vs Mass"]
    assert table.frame[LAYER_FACTOR].unique().tolist() == ["Force vs Mass"]
    (bar,) = table.overlays
    assert bar.frame[LAYER_FACTOR].unique().tolist() == ["Bar"]
    assert not any("reduced differently" in why for why in table.layer_notes.get("Bar", []))
    # An axis line is never a row, and rides on the lead group's table.
    assert "Peak" not in table.layer_notes
    assert "Mass" in table.measure_names and "Mass" not in bar.measure_names


def test_a_layer_at_other_keys_is_left_out() -> None:
    spec = PlotSpec(
        layers=[
            Layer(name="Force", kind=PlotKind.POINT, slots={"value": Slot("Force")}),
            Layer(name="Speed", kind=PlotKind.POINT, slots={"value": Slot("Speed")}),
        ]
    )
    table = build_layer_table(spec, _table_for)
    assert "count one observation as several" in table.layer_notes["Speed"][0]


def test_not_run_locations_reach_not_plotted_by_layer() -> None:
    table = build_layer_table(PlotSpec(layers=[_scatter()]), _table_for)
    items = omissions.no_record(table.absent, {}, Y_MEASURE)
    assert {(item.variable, item.reason) for item in items} == {("Force vs Mass", ABSENT_NOT_RUN)}
    assert items[0].to_dict()["label"] == "Not run at this variant"


def test_no_loadable_layer_is_an_error_naming_each_reason() -> None:
    with pytest.raises(ValueError, match="no layer to draw"):
        build_layer_table(PlotSpec.empty(), _table_for)
