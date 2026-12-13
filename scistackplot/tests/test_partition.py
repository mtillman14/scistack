"""Which records share one mark: ``model.partition``
(plan-layer-group-by-and-colour-by, stage 4d-1).

A level ("One line per session") and a set of keys ("Group by subject,
session") are the same statement. These tests hold the two together in both
directions, for every level of a three-key dataset, so the level can be
replaced by the set (4d-2) without a mark moving.
"""

from __future__ import annotations

import itertools
import logging

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot
from scistackplot.model import levels, partition
from scistackplot.model.spec import WHOLE_DATASET

KEYS = ["subject", "session", "trial"]
DEPTHS = {"subject": 1, "session": 2, "trial": 3}
#: The figure's cut: one figure of everything, or one per subject.
CUTS = {WHOLE_DATASET: 0, "subject": 1}


@pytest.mark.parametrize("cut", CUTS.values(), ids=CUTS.keys())
@pytest.mark.parametrize("level", [None, WHOLE_DATASET, *KEYS, "not a key"])
def test_the_grouped_and_the_averaged_keys_partition_the_keys_inside_the_figure(level, cut):
    inside = partition.inside_keys(KEYS, DEPTHS, cut)
    group = partition.group_keys(level, KEYS, DEPTHS, cut)
    averaged = partition.averaged_keys(level, KEYS, DEPTHS, cut)
    assert sorted(group + averaged, key=KEYS.index) == inside
    assert not set(group) & set(averaged)


def test_a_level_is_the_keys_down_to_it():
    assert partition.group_keys("session", KEYS, DEPTHS, 0) == ["subject", "session"]
    assert partition.averaged_keys("session", KEYS, DEPTHS, 0) == ["trial"]
    # Inside one figure per subject, subject is the figure, not a split.
    assert partition.group_keys("session", KEYS, DEPTHS, 1) == ["session"]
    # The whole dataset: one mark per figure, everything averaged.
    assert partition.group_keys(WHOLE_DATASET, KEYS, DEPTHS, 0) == []
    assert partition.averaged_keys(WHOLE_DATASET, KEYS, DEPTHS, 0) == KEYS


def test_no_level_is_every_record():
    assert partition.group_keys(None, KEYS, DEPTHS, 0) == KEYS
    assert partition.averaged_keys(None, KEYS, DEPTHS, 0) == []


@pytest.mark.parametrize("cut", CUTS.values(), ids=CUTS.keys())
@pytest.mark.parametrize("level", KEYS)
def test_a_levels_set_lowers_back_to_that_level_with_no_re_nesting(level, cut):
    inside = partition.inside_keys(KEYS, DEPTHS, cut)
    group = partition.group_keys(level, KEYS, DEPTHS, cut)
    nesting, back = partition.lowered(group, inside)
    assert nesting == inside, "a level is a prefix: nothing moves"
    if group:
        assert back == level
    else:
        assert back is None, "one mark per figure: the caller names the figure's level"


@pytest.mark.parametrize(
    "group",
    [list(c) for n in range(1, len(KEYS) + 1) for c in itertools.combinations(KEYS, n)],
    ids=lambda g: "+".join(g),
)
def test_any_set_is_a_level_once_its_keys_are_nested_first(group):
    nesting, level = partition.lowered(group, KEYS)
    assert sorted(nesting) == sorted(KEYS)
    depths = {key: index + 1 for index, key in enumerate(nesting)}
    assert partition.group_keys(level, nesting, depths, 0) == [k for k in nesting if k in group]
    assert set(partition.averaged_keys(level, nesting, depths, 0)) == set(KEYS) - set(group)


def test_group_by_task_averaged_over_subject_needs_task_nested_first():
    """The set a level cannot say without reordering the figure's keys."""
    nesting, level = partition.lowered(["session"], KEYS)
    assert nesting == ["session", "subject", "trial"] and level == "session"


def test_an_unknown_key_in_a_set_is_ignored():
    assert partition.lowered(["session", "nope"], KEYS) == (["session", "subject", "trial"], "session")


def test_the_sentence():
    assert partition.mark_sentence("line", KEYS, []) == "One line per record: nothing is averaged."
    assert partition.mark_sentence("bar", ["subject"], ["session", "trial"]) == (
        "One bar per subject: the mean over session, trial."
    )


# --- The rail's report and the drawn figure agree with the set ---------------


@pytest.fixture
def table() -> LongTable:
    rows = [
        {"subject": s, "session": e, "trial": t, "Knee": list(np.linspace(0, 1, 5) + i)}
        for i, (s, e, t) in enumerate(itertools.product(["01", "02"], ["pre", "post"], ["1", "2", "3"]))
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=KEYS, measures=["Knee"], name="Knee", schema_levels=KEYS,
    )


def test_the_level_report_states_each_level_as_a_set(table):
    layer = Layer("Knee", PlotKind.LINE, {"value": Slot("Knee")}, level="session")
    report = levels.level_report(layer, KEYS, table.factor_depths, "subject", lead=True)
    assert report["group_by"] == ["session"] and report["averages"] == ["trial"]
    by_level = {entry["level"]: entry for entry in report["levels"]}
    assert by_level["trial"]["group_by"] == ["session", "trial"] and by_level["trial"]["averages"] == []
    for entry in report["levels"]:
        assert sorted(entry["group_by"] + entry["averages"], key=KEYS.index) == ["session", "trial"]


def test_without_a_plot_level_the_report_has_an_empty_set():
    layer = Layer("Knee", PlotKind.LINE, {"value": Slot("Knee")})
    assert levels.level_report(layer, KEYS, DEPTHS, None, lead=True)["group_by"] == []


@pytest.mark.parametrize("level, marks", [("trial", 6), ("session", 2)])
def test_the_figure_draws_one_mark_per_cell_of_the_set(table, level, marks, caplog):
    """One figure per subject: 2 sessions x 3 trials inside each. The set's
    cells are the marks drawn, and the log names the set."""
    spec = PlotSpec(
        layers=[Layer("Knee", PlotKind.LINE, {"value": Slot("Knee")}, level=level)], figure_level="subject",
    )
    with caplog.at_level(logging.DEBUG):
        figures = sp.resolve(spec, sp.layer_table(table, spec))
    assert len(figures) == 2
    depths = table.factor_depths
    group = partition.group_keys(level, KEYS, depths, depths["subject"])
    cells = table.frame[table.frame["subject"] == "01"].groupby(group).ngroups
    assert cells == marks
    # Counted panel by panel: the keys that are not the line itself are
    # panels, and a series id repeats from one panel to the next.
    drawn = sum(panel.frame["__series"].nunique() for panel in figures[0].panels)
    assert drawn == marks, [panel.key for panel in figures[0].panels]
    assert f"[partition] ['Knee']: marks per {group}" in caplog.text
