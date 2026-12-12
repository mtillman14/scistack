"""The heel-strike figure on a real scidb database
(plan-axis-line-columns-events-colour; user, 2026-12-12).

``FilteredEmg`` per trial as a line; ``Segmented`` per CYCLE, a wide record
holding a segment trace, the heel strike's sample index and a ``Side`` label,
as vertical lines: the ``startHSidx`` column only, every cycle of the trial,
L one colour and R another. The unit-level cases are
``scistackplot/tests/test_axis_line_columns_events_colour.py``; this one
holds the source's side of it (the melt, the text column carried as the
line's own grouping).
"""

from __future__ import annotations

import numpy as np
import pytest
from scidb import BaseVariable, configure_database
from scidb.store.database import _local

from scistackplot import FactorVariable, Layer, PlotKind, PlotSpec, Slot, resolve
from scistackplotdb import ScidbSource

SCHEMA = ["subject", "trial", "cycle"]
SUBJECTS = ["01", "02"]
TRIALS = ["1", "2"]
#: cycle -> (heel strike sample index, side)
CYCLES = {"1": (3.0, "L"), "2": (9.0, "R"), "3": (15.0, "L"), "4": (21.0, "R")}


class FilteredEmg(BaseVariable):
    """1-D trace, trial level."""

    schema_version = 1


class Segmented(BaseVariable):
    """Cycle-level WIDE record: a trace, a number and a text label."""

    schema_version = 1


@pytest.fixture
def gait_db(tmp_path):
    database = configure_database(tmp_path / "gait.duckdb", SCHEMA)
    rng = np.random.default_rng(0)
    for subject in SUBJECTS:
        for trial in TRIALS:
            FilteredEmg.save(rng.normal(0.0, 1.0, size=30), subject=subject, trial=trial)
            for cycle, (strike, side) in CYCLES.items():
                Segmented.save(
                    {"segment": rng.normal(0.0, 1.0, size=6), "startHSidx": strike, "Side": side},
                    subject=subject, trial=trial, cycle=cycle,
                )
    yield database
    database.close()
    if hasattr(_local, "database"):
        delattr(_local, "database")


def _spec(colour_by=None, columns=("startHSidx",)) -> PlotSpec:
    return PlotSpec(
        layers=[
            Layer("FilteredEmg", PlotKind.LINE, {"value": Slot("FilteredEmg")}),
            Layer(
                "Heel strikes", PlotKind.AXIS_LINE,
                {"value": Slot("Segmented", columns=tuple(columns) if columns else None)},
                axis="x", colour_by=colour_by,
            ),
        ],
        figure_level="trial",
    )


def _marks(figure):
    return [mark for panel in figure.panels for mark in panel.references]


def test_every_cycles_heel_strike_is_a_line_on_its_trial(gait_db):
    spec = _spec()
    table = ScidbSource(gait_db).layer_table(spec)
    assert not table.layer_notes.get("Heel strikes"), table.layer_notes
    figures = resolve(spec, table)
    assert len(figures) == len(SUBJECTS) * len(TRIALS)
    for figure in figures:
        assert sorted(m.value for m in _marks(figure)) == sorted(v for v, _ in CYCLES.values())


def test_the_lines_are_coloured_by_the_tables_own_side_column(gait_db):
    spec = _spec(colour_by=FactorVariable("Segmented", "Side"))
    table = ScidbSource(gait_db).layer_table(spec)
    assert not table.layer_notes.get("Heel strikes"), table.layer_notes
    for figure in resolve(spec, table):
        assert {m.value: m.color_level for m in _marks(figure)} == {v: side for v, side in CYCLES.values()}
        colours = figure.reference_colors["Side"]
        assert set(colours) == {"L", "R"} and colours["L"] != colours["R"]


def test_the_lines_are_coloured_by_a_schema_key(gait_db):
    spec = _spec(colour_by="cycle")
    table = ScidbSource(gait_db).layer_table(spec)
    for figure in resolve(spec, table):
        assert {m.color_level for m in _marks(figure)} == set(CYCLES)


def test_with_no_column_picked_the_layer_says_to_pick_one(gait_db):
    spec = _spec(columns=None)
    table = ScidbSource(gait_db).layer_table(spec)
    (note,) = table.layer_notes["Heel strikes"]
    assert "Pick the one holding the line positions under Columns" in note


def test_a_key_below_the_variables_level_says_it_cannot_colour(gait_db):
    """Trial-level events coloured by ``cycle``: the column exists on every
    scidb table and is empty above its level."""
    spec = PlotSpec(
        layers=[
            Layer("Segmented", PlotKind.LINE, {"value": Slot("Segmented", columns=("segment",))}),
            Layer(
                "Trace as events", PlotKind.AXIS_LINE, {"value": Slot("FilteredEmg")},
                axis="x", colour_by="cycle",
            ),
        ],
        figure_level="cycle",
    )
    table = ScidbSource(gait_db).layer_table(spec)
    notes = table.layer_notes.get("Trace as events") or []
    assert any("is not recorded per cycle" in note for note in notes), notes
