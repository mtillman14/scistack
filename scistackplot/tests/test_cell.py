"""Collapsing each CELL of a 1-D measure to a scalar (``scistackplot.reduce.cell``).

The rule under test: a scalar-only kind selected for a vector-valued measure
means "reduce each cell to one value first", after which the measure is an
ordinary scalar and nothing downstream knows it was ever 1-D
(``docs/claude/measure-shape-and-collapse.md``).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from scistackplot import Y_MEASURE as Y
from scistackplot import layer_table
from scistackplot import (
    LongTable,
    PlotKind,
    PlotSpec,
    Role,
    Shape,
    Statistic,
    apply_cell_collapse,
    cell_collapse_note,
    cell_collapses,
    effective_shape,
)
from scistackplot.reduce.series_stats import cell_arrays, collapse_cells


def violin(measure: str, **kwargs) -> PlotSpec:
    return PlotSpec.of(measure, PlotKind.VIOLIN, **kwargs)


# --- the per-cell reduction -------------------------------------------------


def test_collapse_cells_is_the_mean_of_each_cell():
    arrays = [np.array([1.0, 2.0, 3.0]), np.array([10.0, 20.0])]
    assert collapse_cells(arrays, Statistic.MEAN).tolist() == [2.0, 15.0]


def test_collapse_cells_median():
    arrays = [np.array([1.0, 2.0, 100.0])]
    assert collapse_cells(arrays, Statistic.MEDIAN).tolist() == [2.0]


def test_collapse_cells_skips_nan_like_pandas():
    """``Series.mean()`` semantics: NaN samples are skipped, not propagated."""
    arrays = [np.array([1.0, np.nan, 3.0])]
    assert collapse_cells(arrays, Statistic.MEAN).tolist() == [2.0]
    assert pd.Series([1.0, np.nan, 3.0]).mean() == 2.0


def test_collapse_cells_handles_ragged_cells():
    arrays = [np.arange(3, dtype=float), np.arange(100, dtype=float)]
    assert collapse_cells(arrays, Statistic.MEAN).tolist() == [1.0, 49.5]


def test_an_empty_or_all_nan_cell_is_nan_not_an_error():
    arrays = [np.empty(0), np.array([np.nan, np.nan]), np.array([5.0])]
    values = collapse_cells(arrays, Statistic.MEAN)
    assert np.isnan(values[0]) and np.isnan(values[1])
    assert values[2] == 5.0


# --- when it fires ----------------------------------------------------------


def test_a_scalar_kind_on_a_1d_measure_collapses(series_table):
    assert cell_collapses(violin("Signal"), series_table)
    assert effective_shape(violin("Signal"), series_table) is Shape.SCALAR


@pytest.mark.parametrize("kind", [PlotKind.LINE, PlotKind.BAND])
def test_the_1d_kinds_do_not_collapse(series_table, kind):
    spec = PlotSpec.of("Signal", kind)
    assert not cell_collapses(spec, series_table)
    assert effective_shape(spec, series_table) is Shape.SERIES_1D
    stacked = layer_table(series_table, spec)
    assert apply_cell_collapse(spec, stacked) is stacked


def test_a_scalar_measure_is_never_collapsed(scalar_table):
    spec = violin("StepLength")
    assert not cell_collapses(spec, scalar_table)
    stacked = layer_table(scalar_table, spec)
    assert apply_cell_collapse(spec, stacked) is stacked


def test_a_relational_plot_does_not_collapse(series_table):
    """An x–y layer pairs samples; collapsing both variables is a different
    feature and must not happen behind the user's back."""
    spec = PlotSpec.of("Signal", PlotKind.SCATTER, x="Signal")
    assert not cell_collapses(spec, series_table)


def test_a_spec_naming_a_missing_measure_does_not_raise(series_table):
    """A spec outlives the table it was written against."""
    assert not cell_collapses(violin("Gone"), series_table)


# --- the derived table ------------------------------------------------------


def test_the_collapsed_table_holds_one_value_per_record(series_table):
    expected = [float(np.mean(cell)) for cell in series_table.frame["Signal"]]

    collapsed = apply_cell_collapse(violin("Signal"), series_table)

    assert collapsed.frame[Y].tolist() == pytest.approx(expected)
    assert len(collapsed.frame) == len(series_table.frame)
    assert collapsed.shape_of(Y) is Shape.SCALAR
    assert collapsed.measure(Y).exploded is False


def test_the_median_statistic_is_honoured(series_table):
    spec = violin("Signal", cell_statistic=Statistic.MEDIAN)
    expected = [float(np.median(cell)) for cell in series_table.frame["Signal"]]
    assert apply_cell_collapse(spec, series_table).frame[Y].tolist() == pytest.approx(
        expected
    )


def test_factors_and_their_levels_are_untouched(series_table):
    collapsed = apply_cell_collapse(violin("Signal"), series_table)
    assert collapsed.factor_names == series_table.factor_names
    assert collapsed.factor("subject").levels == series_table.factor("subject").levels
    assert collapsed.schema_levels == series_table.schema_levels


def test_the_source_table_is_not_mutated(series_table):
    before = series_table.frame["Signal"].iloc[0]
    apply_cell_collapse(violin("Signal"), series_table)
    assert series_table.shape_of("Signal") is Shape.SERIES_1D
    assert np.asarray(series_table.frame["Signal"].iloc[0]).size == np.asarray(
        before
    ).size


def test_the_index_column_goes_away_with_the_samples():
    """A within-observation axis has nothing to index once the samples are gone
    — left in place it would read as a factor with one level per position."""
    frame = pd.DataFrame(
        {"trial": ["1", "2"], "Signal": [[1.0, 2.0], [3.0, 4.0]]}
    )
    table = LongTable.from_frame(
        frame, factors=["trial"], measures=["Signal"], name="Signal"
    )
    table.index_column = "time"
    assert apply_cell_collapse(violin("Signal"), table).index_column is None


def test_an_empty_record_stays_as_a_nan_row():
    """Dropping it would change the level counts the factor summary reports, so
    'this trial recorded nothing' would read as 'this trial does not exist'."""
    frame = pd.DataFrame(
        {"trial": ["1", "2", "3"], "Signal": [[1.0, 3.0], [], [np.nan, np.nan]]}
    )
    table = LongTable.from_frame(
        frame, factors=["trial"], measures=["Signal"], name="Signal"
    )

    collapsed = apply_cell_collapse(violin("Signal"), table)

    assert len(collapsed.frame) == 3
    assert collapsed.frame["trial"].tolist() == ["1", "2", "3"]
    assert collapsed.frame[Y].iloc[0] == 2.0
    assert collapsed.frame[Y].iloc[1:].isna().all()


def test_every_layers_rows_are_collapsed():
    """Two layers share the ONE value column; the collapse must reduce all
    of it, not only the lead layer's rows."""
    from scistackplot import Layer, Slot

    frame = pd.DataFrame(
        {"subject": ["01"], "Raw": [[1.0, 3.0]], "Filtered": [[10.0, 20.0, 30.0]]}
    )
    table = LongTable.from_frame(frame, factors=["subject"], measures=["Raw", "Filtered"], name="Raw")
    spec = PlotSpec(
        layers=[
            Layer("Raw", PlotKind.VIOLIN, {"value": Slot("Raw")}),
            Layer("Filtered", PlotKind.VIOLIN, {"value": Slot("Filtered")}),
        ]
    )
    collapsed = apply_cell_collapse(spec, table)
    assert collapsed.frame[Y].tolist() == pytest.approx([2.0, 20.0])


def test_a_pre_exploded_table_collapses_by_grouping():
    """A source may supply a real within-observation axis and one row per
    sample. No shipped source does, which is why this is tested rather than
    left to raise: the failure would be a violin of every sample of every trial,
    which looks like a plausible figure."""
    frame = pd.DataFrame(
        {
            "trial": ["1", "1", "1", "2", "2"],
            "time": [0.0, 0.1, 0.2, 0.0, 0.1],
            "Signal": [1.0, 2.0, 3.0, 10.0, 20.0],
        }
    )
    table = LongTable.from_frame(
        frame,
        factors=["trial"],
        measures=["Signal"],
        index_column="time",
        name="Signal",
        schema_levels=["trial"],
    )
    table.measures[0].shape = Shape.SERIES_1D
    table.measures[0].exploded = True

    collapsed = apply_cell_collapse(violin("Signal"), table)

    assert collapsed.frame["trial"].tolist() == ["1", "2"]
    assert collapsed.frame[Y].tolist() == pytest.approx([2.0, 15.0])
    assert collapsed.shape_of(Y) is Shape.SCALAR


# --- narration --------------------------------------------------------------


def test_the_figure_says_its_points_are_summaries(series_table):
    """A violin of trial means and a violin of raw samples look identical."""
    note = cell_collapse_note(violin("Signal"), series_table)
    assert note and "mean" in note and "Signal" in note
    assert cell_collapse_note(PlotSpec.of("Signal", PlotKind.LINE), series_table) is None


def test_collapse_is_logged(series_table, caplog):
    import logging

    from scistackplot.reduce.cell import LAYER

    with caplog.at_level(logging.INFO, logger=LAYER):
        apply_cell_collapse(violin("Signal"), series_table)
    assert any("collapsed 1-D measure" in record.getMessage() for record in caplog.records)


def test_cell_arrays_and_collapse_agree_on_the_frame(series_table):
    """The two halves of the reduction, pinned together: whatever
    ``cell_arrays`` reads is what ``collapse_cells`` reduces."""
    arrays = cell_arrays(series_table.frame["Signal"])
    values = collapse_cells(arrays, Statistic.MEAN)
    collapsed = apply_cell_collapse(violin("Signal"), series_table)
    assert collapsed.frame[Y].tolist() == pytest.approx(values.tolist())


def test_roles_survive_the_collapse(series_table):
    """The derived table is only about the measure — a spec's role assignment
    passes through it untouched."""
    spec = violin("Signal", roles={"trial": Role.COLLAPSE, "subject": Role.GROUP})
    collapsed = apply_cell_collapse(spec, series_table)
    assert all(name in collapsed.frame.columns for name in spec.roles)


# --- all-NaN: the one case worth a WARN and a popup -------------------------


def _signal_table(values) -> LongTable:
    frame = pd.DataFrame({"trial": [str(i) for i in range(len(values))], "Signal": values})
    return LongTable.from_frame(frame, factors=["trial"], measures=["Signal"], name="Signal")


def test_some_empty_cells_log_at_debug_not_warn(caplog):
    """Some empty cells are ordinary data — 78 WARNs per session in scistack.log
    2026-10-19. The per-collapse count is DEBUG now."""
    import logging

    from scistackplot.reduce.cell import LAYER

    table = _signal_table([[1.0, 3.0], [], [np.nan]])
    with caplog.at_level(logging.DEBUG, logger=LAYER):
        apply_cell_collapse(violin("Signal"), table)
    gaps = [r for r in caplog.records if "collapsed to NaN" in r.getMessage()]
    assert gaps and all(r.levelno == logging.DEBUG for r in gaps)


@pytest.mark.parametrize(
    "values",
    [
        [np.nan, np.nan],                        # scalar float column
        [None, np.nan],                          # object column of scalars
        [[], [np.nan, np.nan]],                  # 1-D cells, empty or all-NaN
        [np.array([np.nan]), np.empty(0)],
    ],
)
def test_every_value_nan_warns(values, caplog):
    import logging

    from scistackplot.reduce.cell import LAYER, all_nan_warning

    frame = _signal_table(values).frame
    with caplog.at_level(logging.WARNING, logger=LAYER):
        message = all_nan_warning(frame, "Signal")
    assert message and "Signal" in message
    assert [r for r in caplog.records if r.levelno == logging.WARNING]


@pytest.mark.parametrize(
    "values",
    [
        [np.nan, 1.0],
        [None, 2.0],                             # object column, one real number
        [[], [np.nan, 4.0]],
        ["a", "b"],                              # unreadable is not NaN
    ],
)
def test_one_real_value_does_not_warn(values):
    from scistackplot.reduce.cell import all_nan_warning

    assert all_nan_warning(_signal_table(values).frame, "Signal") is None


def test_no_rows_is_not_all_nan():
    """Filtered to nothing is a different case, already explained by row_count."""
    from scistackplot.reduce.cell import all_nan_warning

    assert all_nan_warning(_signal_table([]).frame, "Signal") is None


def test_resolve_carries_the_warning_to_every_figure():
    """The plan owns it, so a fan-out's figures all carry it and a plan-cache
    HIT does not lose it; `to_dict` exposes it for the GUI popup."""
    from scistackplot import resolve

    frame = pd.DataFrame(
        {"subject": ["S1", "S1", "S2"], "trial": ["1", "2", "1"], "Signal": [[], [np.nan], [np.nan]]}
    )
    table = LongTable.from_frame(
        frame, factors=["subject", "trial"], measures=["Signal"], name="Signal"
    )
    spec = violin("Signal", roles={"subject": Role.ITERATE, "trial": Role.COLLAPSE})
    figures = resolve(spec, table)
    assert len(figures) == 2
    assert all(f.data_warnings and "Signal" in f.data_warnings[0] for f in figures)
    assert figures[0].to_dict()["data_warnings"] == figures[0].data_warnings

    ok = resolve(violin("Signal", roles={"trial": Role.COLLAPSE}), _signal_table([[1.0], [np.nan]]))
    assert all(not f.data_warnings for f in ok)
