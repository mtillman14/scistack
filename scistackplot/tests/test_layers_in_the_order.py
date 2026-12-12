"""Layers are a row of the plot's grouping order too
(``.claude/plan-plot-grouping-variables-as-keys.md``, Stage 3).

Two layers drawn together (same type, same level) are a grouping of their
own, the ``Layer`` factor. It is innermost by default: every tick holds one
mark per layer. ``PlotSpec.key_order`` naming ``Layer`` places it: the
groupings listed after it are inside each layer's cluster.

Speed = 10*subject + task + 0.1*trial and Slow = Speed / 2, so the mean of
a task over subjects and trials is 10.15 + task (Slow: half).
"""

from __future__ import annotations

import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot, resolve
from scistackplot.model.roles import complete_assignment
from scistackplot.reduce.layers import build_layer_table

KEYS = ["subject", "task", "trial"]
SUBJECTS, TASKS, TRIALS = ["01", "02", "03"], ["run", "walk"], ["1", "2", "3", "4"]
SEP = "␟"


def _own(variable: str) -> LongTable:
    rows = [
        {"subject": s, "task": t, "trial": r, "Speed": 10 * i + j + 0.1 * k}
        for i, s in enumerate(SUBJECTS)
        for j, t in enumerate(TASKS)
        for k, r in enumerate(TRIALS)
    ]
    frame = pd.DataFrame(rows)
    frame["Slow"] = frame["Speed"] / 2
    return LongTable.from_frame(frame[[*KEYS, variable]], factors=KEYS, measures=[variable], name=variable, schema_levels=KEYS)


def _spec(order: list[str]) -> PlotSpec:
    return PlotSpec(
        layers=[
            Layer("Speed", PlotKind.BAR, {"value": Slot("Speed")}),
            Layer("Slow", PlotKind.BAR, {"value": Slot("Slow")}),
        ],
        figure_level="*",
        mark_level="task",
        key_order=order,
    )


def _figure(spec: PlotSpec):
    table = build_layer_table(spec, lambda variable, groupings: _own(variable))
    (figure,) = resolve(spec, table)
    return table, figure


def _by_tick(figure) -> dict[str, float]:
    return {str(x): round(float(y), 6) for p in figure.panels for x, y in zip(p.frame["__x"], p.frame["__y"])}


def _ticks(figure) -> list[list[str]]:
    return [tick.split(SEP) for tick in figure.x_order if "gap" not in tick]


EXPECTED = {("run", "Speed"): 10.15, ("walk", "Speed"): 11.15, ("run", "Slow"): 5.075, ("walk", "Slow"): 5.575}


def test_two_bar_layers_at_one_level_sit_side_by_side_inside_each_tick() -> None:
    """The default: a cluster per task, a bar per layer in each."""
    table, figure = _figure(_spec(["task", "subject", "trial"]))
    assert figure.x_layers == ["task", "Layer"]
    assert _ticks(figure) == [[task, layer] for task in TASKS for layer in ("Speed", "Slow")]
    assert _by_tick(figure) == {f"{task}{SEP}{layer}": value for (task, layer), value in EXPECTED.items()}
    spec = _spec(["task", "subject", "trial"])
    assert complete_assignment(spec, table).color == "Layer", "each layer its own colour"


def test_the_order_puts_the_layers_outside_the_keys() -> None:
    """``Layer`` above task: a cluster per layer, a bar per task in each."""
    spec = _spec(["Layer", "task", "subject", "trial"])
    table, figure = _figure(spec)
    assert figure.x_layers == ["Layer", "task"]
    assert _ticks(figure) == [[layer, task] for layer in ("Speed", "Slow") for task in TASKS]
    assert _by_tick(figure) == {f"{layer}{SEP}{task}": value for (task, layer), value in EXPECTED.items()}
    assert complete_assignment(spec, table).color == "Layer", "still one colour per layer"


def test_layers_listed_below_the_grouped_keys_are_innermost() -> None:
    _, figure = _figure(_spec(["task", "Layer", "subject", "trial"]))
    assert figure.x_layers == ["task", "Layer"]


def test_layers_between_two_grouped_keys() -> None:
    """subject > Layer > task, a bar per task: subjects outside, tasks inside each layer."""
    spec = PlotSpec(
        layers=_spec([]).layers, figure_level="*", mark_level="task",
        key_order=["subject", "Layer", "task", "trial"],
    )
    _, figure = _figure(spec)
    assert figure.x_layers == ["subject", "Layer", "task"]
    values = _by_tick(figure)
    # Subject 01 (index 0), Speed, run: the mean of its four trials.
    assert values[f"01{SEP}Speed{SEP}run"] == 0.15
    assert values[f"03{SEP}Slow{SEP}walk"] == round((20 + 1 + 0.15) / 2, 6)


def test_the_report_has_a_layers_row_where_the_order_puts_it() -> None:
    for order, names in [
        (["task", "subject", "trial"], ["task", "subject", "trial", "Layer"]),
        (["Layer", "task", "subject", "trial"], ["Layer", "task", "subject", "trial"]),
        (["task", "Layer", "subject", "trial"], ["task", "Layer", "subject", "trial"]),
    ]:
        spec = _spec(order)
        table, _ = _figure(spec)
        caps = sp.capabilities(spec, table, schema_keys=KEYS)
        assert [row["name"] for row in caps["nesting"]] == names, order
        assert {row["name"]: row["kind"] for row in caps["nesting"]}["Layer"] == "layers"
        assert "Layer" not in caps["key_order"], "the layers are not a level"
        assert "Layer" not in [e["level"] for e in caps["figure_levels"]]


def test_one_layer_has_no_layers_row() -> None:
    spec = PlotSpec(layers=_spec([]).layers[:1], figure_level="*", mark_level="task", key_order=["task", "subject"])
    table = build_layer_table(spec, lambda variable, groupings: _own(variable))
    caps = sp.capabilities(spec, table, schema_keys=KEYS)
    assert [row["name"] for row in caps["nesting"]] == ["task", "subject", "trial"]
