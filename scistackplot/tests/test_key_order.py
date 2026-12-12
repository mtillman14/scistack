"""A plot's own key order (``PlotSpec.key_order``; user decision L4).

Levels sort keys by their order, so a CROSSED key is put on top by
re-ordering the keys for that plot: with [subject, task, trial], "one figure
per task" is one figure per subject AND task; with the order [task, subject]
it is one figure per task holding every subject. That is everything the old
Factors section could say, with the same two level dropdowns.

Speed = 10*subject + task + 0.1*trial, so every mean is worked out by hand.
"""

from __future__ import annotations

import logging

import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Role, Slot, resolve
from scistackplot.model.levels import ordered_keys
from scistackplot.model.roles import complete_assignment, fanout_keys, hierarchy_keys

KEYS = ["subject", "task", "trial"]
SUBJECTS, TASKS, TRIALS = ["01", "02", "03"], ["run", "walk"], ["1", "2", "3", "4"]


@pytest.fixture
def table() -> LongTable:
    rows = [
        {"subject": s, "task": t, "trial": r, "Speed": 10 * i + j + 0.1 * k}
        for i, s in enumerate(SUBJECTS)
        for j, t in enumerate(TASKS)
        for k, r in enumerate(TRIALS)
    ]
    return LongTable.from_frame(pd.DataFrame(rows), factors=KEYS, measures=["Speed"], name="Speed", schema_levels=KEYS)


def _spec(order=None, *, figure="task", level="subject") -> PlotSpec:
    return PlotSpec(
        layers=[Layer("Speed", PlotKind.BAR, {"value": Slot("Speed")}, level=level)],
        figure_level=figure,
        key_order=list(order or []),
    )


def _heights(figure) -> list[float]:
    return [round(float(v), 6) for panel in figure.panels for v in panel.frame["__y"]]


def test_the_rule_named_keys_first_the_rest_as_they_were() -> None:
    assert ordered_keys(KEYS, ["task"]) == ["task", "subject", "trial"]
    assert ordered_keys(KEYS, ["trial", "task"]) == ["trial", "task", "subject"]
    assert ordered_keys(KEYS, []) == KEYS and ordered_keys(KEYS, None) == KEYS
    assert ordered_keys(KEYS, ["nope", "task", "task"]) == ["task", "subject", "trial"]


def test_the_order_round_trips_and_is_written_only_when_set() -> None:
    spec = _spec(["task", "subject"])
    assert spec.to_dict()["key_order"] == ["task", "subject"]
    assert PlotSpec.from_dict(spec.to_dict()) == spec
    assert "key_order" not in _spec().to_dict()


def test_without_an_order_one_figure_per_task_is_per_subject_and_task(table) -> None:
    """The dataset's order: subject is above task, so both make figures and
    a mark per subject (above the figure) is the figure's own records."""
    spec = _spec()
    stacked = sp.layer_table(table, spec)
    assert hierarchy_keys(stacked) == KEYS
    assert fanout_keys(spec, stacked) == ["subject", "task"]
    assert len(resolve(spec, stacked)) == len(SUBJECTS) * len(TASKS)


def test_task_above_subject_one_figure_per_task_holds_every_subject(table, caplog) -> None:
    spec = _spec(["task", "subject"])
    with caplog.at_level(logging.INFO):
        stacked = sp.layer_table(table, spec)
    assert "[key_order] plot uses ['task', 'subject', 'trial'] (default ['subject', 'task', 'trial'])" in caplog.text
    assert hierarchy_keys(stacked) == ["task", "subject", "trial"]
    assert stacked.schema_levels == ["task", "subject", "trial"]
    assert complete_assignment(spec, stacked).roles == {
        "task": Role.ITERATE, "subject": Role.GROUP, "trial": Role.COLLAPSE,
    }
    assert fanout_keys(spec, stacked) == ["task"]
    figures = resolve(spec, stacked)
    assert len(figures) == len(TASKS), "one figure per task, every subject in it"
    # A bar per subject: the mean of its four trials of that task.
    assert _heights(figures[0]) == [0.15, 10.15, 20.15]
    assert _heights(figures[1]) == [1.15, 11.15, 21.15]


def test_the_figures_run_in_the_new_order(table) -> None:
    """Trial-level bars, one figure per subject with task on top: the
    figures run task-major (run's subjects, then walk's)."""
    spec = _spec(["task", "subject"], figure="subject", level="trial")
    stacked = sp.layer_table(table, spec)
    assert fanout_keys(spec, stacked) == ["task", "subject"]
    figures = resolve(spec, stacked)
    assert len(figures) == 6
    assert [_heights(f)[0] for f in figures] == [0.0, 10.0, 20.0, 1.0, 11.0, 21.0]


def test_a_whole_dataset_figure_nests_x_in_the_new_order(table) -> None:
    spec = _spec(["task", "subject"], figure="*", level="subject")
    stacked = sp.layer_table(table, spec)
    assert complete_assignment(spec, stacked).roles == {
        "task": Role.GROUP, "subject": Role.GROUP, "trial": Role.COLLAPSE,
    }
    (figure,) = resolve(spec, stacked)
    # Subjects inside tasks: run's three bars, then walk's.
    assert figure.x_layers == ["task", "subject"]
    ticks = [tick for tick in figure.x_order if "gap" not in tick]
    assert [tick.split("\u241f") for tick in ticks] == [[task, subject] for task in TASKS for subject in SUBJECTS]
    by_tick = dict(zip(figure.panels[0].frame["__x"], _heights(figure)))
    assert [by_tick[tick] for tick in ticks] == [0.15, 10.15, 20.15, 1.15, 11.15, 21.15]


def test_the_rail_lists_the_levels_in_the_plots_order(table) -> None:
    spec = _spec(["task", "subject"])
    caps = sp.capabilities(spec, sp.layer_table(table, spec), schema_keys=KEYS)
    assert caps["key_order"] == ["task", "subject", "trial"]
    assert [e["level"] for e in caps["figure_levels"]] == ["*", "task", "subject", "trial"]
    assert [e["level"] for e in caps["mark_levels"]] == ["task", "subject", "trial"]
    (layer,) = caps["layers"]
    assert [(e["level"], e["averages"]) for e in layer["levels"]] == [
        ("task", ["subject", "trial"]), ("subject", ["trial"]), ("trial", []),
    ]
    # No order: the dataset's.
    plain = _spec()
    assert sp.capabilities(plain, sp.layer_table(table, plain), schema_keys=KEYS)["key_order"] == KEYS


def test_an_order_that_changes_nothing_keeps_the_same_table(table) -> None:
    from scistackplot.reduce.layers import reorder_keys

    stacked = sp.layer_table(table, _spec())
    assert reorder_keys(stacked, ["subject", "task"]) is stacked
    assert reorder_keys(stacked, []) is stacked
