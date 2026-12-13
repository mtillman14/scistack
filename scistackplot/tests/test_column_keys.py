"""Keys read from a table-valued variable's column names
(plan-layer-group-by-and-colour-by, stage 4f).

The user's check case (2026-12-12): ``JointAngles`` is a table with columns
LHIP, RHIP, LKNEE, RKNEE, LANKLE, RANKLE; ``SPM`` a table with columns HIP,
KNEE, ANKLE saying where the two sides differ. Wanted: three FIGURES, one
per joint; in each a mean ± spread line per side (L blue, R red), and the
x stretch where they differ shaded red. No schema change.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot
from scistackplot.reduce.column_keys import apply_column_keys
from scistackplot.reduce.layers import build_layer_table

KEYS = ["subject", "trial"]
SUBJECTS, TRIALS = ["01", "02"], ["1", "2"]
JOINTS, SIDES = ["HIP", "KNEE", "ANKLE"], ["L", "R"]
COLUMNS = [f"{side}{joint}" for joint in JOINTS for side in SIDES]
N = 11
JOINT = {column: column[1:] for column in COLUMNS}
SIDE = {column: column[0] for column in COLUMNS}
#: Per joint, the samples where the sides differ (a true / false mask).
DIFFERS = {"HIP": (2, 4), "KNEE": (5, 5), "ANKLE": (7, 9)}


def _trace(subject: str, trial: str, column: str) -> np.ndarray:
    """A flat trace whose height names its cell: 100*joint + 10*side +
    subject + trial/10, so every mean is worked out by hand."""
    height = 100 * JOINTS.index(JOINT[column]) + 10 * SIDES.index(SIDE[column])
    return np.full(N, height + SUBJECTS.index(subject) + TRIALS.index(trial) / 10)


def _angles() -> LongTable:
    rows = [
        {"subject": s, "trial": t, "ColName": column, "JointAngles": list(_trace(s, t, column))}
        for s in SUBJECTS for t in TRIALS for column in COLUMNS
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=[*KEYS, "ColName"], measures=["JointAngles"], name="JointAngles",
        schema_levels=KEYS, field_factors=["ColName"],
    )


def _spm() -> LongTable:
    """One record for the whole dataset: a mask per joint."""
    rows = []
    for joint, (first, last) in DIFFERS.items():
        mask = np.zeros(N)
        mask[first:last + 1] = 1
        rows.append({"ColName": joint, "SPM": list(mask)})
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=["ColName"], measures=["SPM"], name="SPM", schema_levels=[],
        field_factors=["ColName"],
    )


def table_for(variable, groupings):
    return _angles() if variable == "JointAngles" else _spm()


COLUMN_KEYS = {
    "JointAngles": {"Joint": JOINT, "Side": SIDE},
    "SPM": {"Joint": {joint: joint for joint in JOINTS}},
}


def _spec(**fields) -> PlotSpec:
    return PlotSpec(
        layers=[Layer("JointAngles", PlotKind.LINE, {"value": Slot("JointAngles")}, group_by=["Joint", "Side"], colour_by="Side")],
        column_keys=COLUMN_KEYS,
        figure_level="Joint",
        key_order=["Joint", "Side", "subject", "trial"],
        colors={"Side": {"L": "blue", "R": "red"}},
        **fields,
    )


# --- the owner ---------------------------------------------------------------------


def test_each_key_is_a_factor_column_read_from_the_column_names(caplog):
    with caplog.at_level(logging.INFO):
        table, notes = apply_column_keys(_angles(), COLUMN_KEYS["JointAngles"], "JointAngles")
    assert notes == []
    frame = table.frame
    assert list(frame["Joint"]) == [JOINT[c] for c in frame["ColName"]]
    assert list(frame["Side"]) == [SIDE[c] for c in frame["ColName"]]
    joint, side = table.factor("Joint"), table.factor("Side")
    assert (joint.levels, side.levels) == (JOINTS, SIDES)
    assert joint.derived_from == side.derived_from == "ColName"
    depths = table.factor_depths
    assert depths["trial"] < depths["Joint"] < depths["Side"], "innermost by default: columns are inside a record"
    assert "[column_keys] JointAngles: {'Joint': ['HIP', 'KNEE', 'ANKLE'], 'Side': ['L', 'R']} from ColName" in caplog.text
    assert sp.model.roles.hierarchy_keys(table) == ["subject", "trial", "Joint", "Side"]


def test_no_keys_is_the_table_itself():
    table = _angles()
    assert apply_column_keys(table, None, "JointAngles") == (table, [])
    assert apply_column_keys(table, {}, "JointAngles") == (table, [])


def test_a_column_with_no_level_is_left_out_and_named():
    partial = {"Joint": {c: JOINT[c] for c in COLUMNS if JOINT[c] != "ANKLE"}}
    table, notes = apply_column_keys(_angles(), partial, "JointAngles")
    assert set(table.frame["ColName"]) == {"LHIP", "RHIP", "LKNEE", "RKNEE"}
    assert notes == ["2 column(s) of JointAngles have no Joint and are left out: LANKLE, RANKLE."]


def test_a_key_named_like_a_schema_key_is_refused_and_the_rest_apply():
    table, notes = apply_column_keys(_angles(), {"subject": SIDE, "Side": SIDE}, "JointAngles")
    assert notes == ["subject is already a key of JointAngles: the key from its column names is not used."]
    assert table.has_factor("Side") and set(table.frame["subject"]) == set(SUBJECTS)


def test_a_variable_that_is_not_a_table_says_so():
    flat = LongTable.from_frame(
        pd.DataFrame([{"subject": "01", "Mass": 70.0}]), factors=["subject"], measures=["Mass"], name="Mass",
        schema_levels=["subject"],
    )
    table, notes = apply_column_keys(flat, {"Joint": {"a": "b"}}, "Mass")
    assert table is flat and "has no column names to read Joint from" in notes[0]


# --- the user's figure ------------------------------------------------------------


def test_one_figure_per_joint_a_mean_line_per_side(caplog):
    spec = _spec()
    with caplog.at_level(logging.DEBUG):
        table = build_layer_table(spec, table_for)
        figures = sp.resolve(spec, table)
    assert not table.layer_notes, table.layer_notes
    assert [str(f.figure_key["Joint"]) for f in figures] == JOINTS, "three figures, not panels"
    assert "fields=['ColName'] -> averaged (keys read from their names)" in caplog.text
    for figure in figures:
        joint = str(figure.figure_key["Joint"])
        (panel,) = figure.panels
        assert figure.color_factor == "Side" and [str(v) for v in figure.color_order] == SIDES
        assert "__y_low" in panel.frame.columns, "a mean with its spread"
        first = panel.frame[panel.frame["__x"] == 0]
        got = {str(side): round(float(y), 6) for side, y in zip(first["__color"], first["__y"])}
        expected = {
            side: round(float(np.mean([_trace(s, t, f"{side}{joint}")[0] for s in SUBJECTS for t in TRIALS])), 6)
            for side in SIDES
        }
        assert got == expected, "each side's line is the mean over subjects and trials of ITS column"
    drawn = sp.render_plotly(figures[0])
    data = (drawn if isinstance(drawn, dict) else drawn.to_dict())["data"]
    colours = {t["name"]: t["line"]["color"] for t in data if t.get("showlegend")}
    assert colours == {"L": "#0000ff", "R": "#ff0000"}


def test_leaving_side_out_of_group_by_averages_the_two_columns():
    spec = PlotSpec(
        layers=[Layer("JointAngles", PlotKind.LINE, {"value": Slot("JointAngles")}, group_by=["Joint"])],
        column_keys=COLUMN_KEYS, figure_level="Joint", key_order=["Joint", "Side", "subject", "trial"],
    )
    figures = sp.resolve(spec, build_layer_table(spec, table_for))
    for figure in figures:
        joint = str(figure.figure_key["Joint"])
        (panel,) = figure.panels
        first = panel.frame[panel.frame["__x"] == 0]
        assert len(first) == 1, "one mean line"
        assert round(float(first["__y"].iloc[0]), 6) == round(float(np.mean(
            [_trace(s, t, f"{side}{joint}")[0] for s in SUBJECTS for t in TRIALS for side in SIDES]
        )), 6)


def test_a_region_variable_sharing_the_key_by_name_is_shaded_in_its_own_figure(caplog):
    """SPM has columns HIP, KNEE, ANKLE and the identity key Joint. It
    carries the figure's key, so each figure gets its own column: no "pick
    one column" question."""
    spec = _spec()
    spec = PlotSpec.from_dict({
        **spec.to_dict(),
        "layers": [
            *[layer.to_dict() for layer in spec.layers],
            Layer("SPM", PlotKind.AXIS_LINE, {"value": Slot("SPM")}, span="mask", colour="red").to_dict(),
        ],
    })
    with caplog.at_level(logging.DEBUG):
        table = build_layer_table(spec, table_for)
        figures = sp.resolve(spec, table)
    assert not table.layer_notes, table.layer_notes
    assert "axis line SPM: 3 columns, one per ['Joint']: placed by it" in caplog.text
    for figure in figures:
        first, last = DIFFERS[str(figure.figure_key["Joint"])]
        regions = [(m.low, m.high, m.colour) for panel in figure.panels for m in panel.references]
        assert regions == [(first - 0.5, last + 0.5, "red")]


def test_the_rail_is_told_the_keys_like_any_other():
    spec = _spec()
    table = build_layer_table(spec, table_for)
    caps = sp.capabilities(spec, table, schema_keys=KEYS)
    assert [e["level"] for e in caps["figure_levels"]] == ["*", "Joint", "Side", "subject", "trial"]
    by_level = {e["level"]: e for e in caps["figure_levels"]}
    assert by_level["Joint"]["available"] and by_level["Joint"]["kind"] == "variable"
    (layer,) = caps["layers"]
    told = layer["group_by"]
    assert told["figure_keys"] == ["Joint"]
    assert [(o["key"], o["chosen"]) for o in told["offers"]] == [("Side", True), ("subject", False), ("trial", False)]
    assert told["marks_text"] == "Each line is the mean over subject, trial."


def test_without_a_figure_per_joint_the_keys_nest_innermost():
    """Nothing moved in the Grouping order: one figure of everything, the
    keys the last rows of the list."""
    spec = PlotSpec(
        layers=[Layer("JointAngles", PlotKind.LINE, {"value": Slot("JointAngles")})],
        column_keys=COLUMN_KEYS, figure_level="*",
    )
    table = build_layer_table(spec, table_for)
    assert sp.capabilities(spec, table, schema_keys=KEYS)["key_order"] == ["subject", "trial", "Joint", "Side"]
    (figure,) = sp.resolve(spec, table)
    assert sum(panel.frame["__series"].nunique() for panel in figure.panels) == len(SUBJECTS) * len(TRIALS) * len(COLUMNS)


def test_column_keys_survive_the_wire_and_split_the_table_cache():
    spec = _spec()
    assert PlotSpec.from_dict(spec.to_dict()).column_keys == COLUMN_KEYS
    assert PlotSpec.from_dict(PlotSpec(layers=[]).to_dict()).column_keys == {}


def test_a_table_evicted_between_asking_and_taking_is_rebuilt_not_a_key_error():
    """Request threads share one table cache and each insert evicts the
    oldest entry. ``key in memo`` then ``memo[key]`` raised KeyError when
    another thread's insert fell between the two: a 400 on
    /api/plot/resolve while keys were being typed (2026-12-12; every typed
    level is a new stacked table). The read is one ``get`` now."""
    from scistackplot.sources.frame import DataFrameSource

    class Racing(dict):
        """Says the key is there, then loses it before it is read."""

        def __contains__(self, key):
            there = super().__contains__(key)
            if there:
                super().pop(key)
            return there

    source = DataFrameSource(_angles())
    first = source.get_table(["JointAngles"])
    memo = Racing(source._current_table_cache())
    source._current_table_cache = lambda: memo
    again = source.get_table(["JointAngles"])
    assert again.frame.equals(first.frame)
