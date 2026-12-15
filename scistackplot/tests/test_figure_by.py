"""``PlotSpec.figure_by``: the keys that make the figures, as a SET
(``.claude/plan-plot-studio-key-board.md``, stage 1).

Why: a figure level is a cut in an order. "One figure per joint" for a key
read from column names moved ``joint`` to the front of the key order, which
took subject, session, task, trial and cycle out of the figures: 88 lines
pooled over everything (scistack-debug.log, 2026-12-14 14:55:51). A set
names its keys and touches no other.

The table is ``gait_helpers``: 44 records (trial x cycle), six columns each.
"""

from __future__ import annotations

from dataclasses import replace

import pytest

import scistackplot as sp
from scistackplot import PlotSpec, Role
from scistackplot.model.spec import WHOLE_DATASET
from scistackplot.reduce.layers import build_layer_table
from scistackplot.reduce.resolve import _plan

import gait_helpers as gait

ALL_KEYS = [*gait.SCHEMA_KEYS, "joint", "joint_side"]


def _roles(spec: PlotSpec) -> dict[str, Role]:
    plan = _plan(spec, build_layer_table(spec, gait.table_for))
    return {key: plan.roles[key] for key in ALL_KEYS}


def test_one_figure_per_joint_keeps_every_other_figure_key():
    """The log's case. 3 figures (one subject, session, task; three joints);
    trial, cycle and joint_side stay inside: 44 x 2 = 88 lines each."""
    spec = gait.spec(figure_by=gait.FIGURE_KEYS)
    figures = sp.resolve(spec, build_layer_table(spec, gait.table_for))
    assert [dict(f.figure_key) for f in figures] == [
        {"subject": "PLT003", "session": "E01", "task": "6MWT", "joint": joint} for joint in gait.JOINTS
    ]
    for figure in figures:
        (panel,) = figure.panels
        assert gait.lines_in(panel) == 88


def test_the_set_with_a_stored_group_by_is_the_wanted_figure():
    """Figures per joint, one line per joint_side, trial and cycle averaged:
    3 figures of 2 lines, each the mean of 44 records."""
    spec = gait.spec(
        gait.layer(group_by=[*gait.FIGURE_KEYS, "joint_side"]), figure_by=gait.FIGURE_KEYS
    )
    figures = sp.resolve(spec, build_layer_table(spec, gait.table_for))
    assert len(figures) == 3
    (panel,) = figures[0].panels
    assert gait.lines_in(panel) == 2
    first = panel.frame[panel.frame["__x"] == panel.frame["__x"].min()]
    # Nested, as every mean is: each trial's mean over its cycles
    # (10 t + (n + 1) / 2), then the mean of the five trials.
    trial_means = [10.0 * int(t) + (n + 1) / 2 for t, n in gait.CYCLES_PER_TRIAL.items()]
    mean = sum(trial_means) / len(trial_means)
    assert mean == 34.9
    # RHIP is column 0, LHIP column 3: their heights are 0 and 3000 above.
    assert sorted(round(float(y), 6) for y in first["__y"]) == [34.9, 3034.9]


@pytest.mark.parametrize("added", [key for key in ALL_KEYS if key not in ("subject", "session")])
def test_adding_a_key_to_the_figures_changes_no_other_keys_role(added):
    before = _roles(gait.spec(figure_by=["subject", "session"]))
    after = _roles(gait.spec(figure_by=["subject", "session", added]))
    assert after[added] is Role.ITERATE
    assert {k: v for k, v in after.items() if k != added} == {k: v for k, v in before.items() if k != added}


def test_a_set_that_is_a_prefix_draws_what_that_level_draws():
    as_set = gait.spec(figure_by=["subject", "session", "task", "trial"])
    as_level = gait.spec(figure_level="trial")
    assert _roles(as_set) == _roles(as_level)
    assert as_set.figure_level == "trial"


def test_the_set_is_lowered_where_the_spec_is_made():
    """``figure_level`` and ``key_order`` are derived from the set, so every
    reader of them sees it; the rest of the key order is kept behind it."""
    spec = gait.spec(figure_by=["task", "joint"], key_order=["cycle", "joint", "trial"])
    assert spec.figure_level == "joint"
    assert spec.key_order == ["task", "joint", "cycle", "trial"]
    assert gait.spec(figure_by=[]).figure_level == WHOLE_DATASET


def test_reordering_the_keys_cannot_change_which_keys_make_figures():
    """The log, 14:59:08: moving joint_side above joint in the Grouping
    order made 6 figures of 3. With a set stored it re-nests and no more."""
    spec = gait.spec(figure_by=gait.FIGURE_KEYS)
    moved = replace(spec, key_order=["joint_side", "cycle", *spec.key_order])
    assert moved.key_order[:4] == gait.FIGURE_KEYS
    assert moved.figure_level == "joint"
    assert _roles(moved)["joint_side"] is not Role.ITERATE
    assert len(sp.resolve(moved, build_layer_table(moved, gait.table_for))) == 3


def test_the_set_round_trips_and_empty_is_not_absent():
    spec = gait.spec(figure_by=gait.FIGURE_KEYS)
    again = PlotSpec.from_dict(spec.to_dict())
    assert again.figure_by == gait.FIGURE_KEYS and again == spec
    assert PlotSpec.from_dict(gait.spec(figure_by=[]).to_dict()).figure_by == []
    assert "figure_by" not in gait.spec(figure_level="trial").to_dict()
    assert PlotSpec.from_dict(gait.spec(figure_level="trial").to_dict()).figure_by is None


def test_a_level_that_disagrees_with_the_set_loses_and_is_logged(caplog):
    import logging

    with caplog.at_level(logging.WARNING):
        spec = gait.spec(figure_by=["subject"], figure_level="cycle")
    assert spec.figure_level == "subject"
    assert "the set wins" in caplog.text
