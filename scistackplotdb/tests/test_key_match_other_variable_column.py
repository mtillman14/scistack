"""Keys compared against a COLUMN OF ANOTHER VARIABLE, on a real database.

The user's case (2026-12-13): ``SegmentedEMG_TimeNormalized`` holds one column
per sided muscle (LHAM, RHAM) for every gait cycle, and which leg a cycle is
lives in ``SegmentedEMG.side``, a text column of a different variable at the
same location. Wanted: the L line from LHAM on left cycles only, the R line
from RHAM on right cycles only, with the colour still on ``MuscleSide``.

Here ``SidedEmg`` (LHAM, RHAM per trial) is the plotted variable and
``Gait.Side`` (trial 1 is "L", trial 2 is "R") is the other variable's
column. The column is joined only so the pair can read it
(``factor_variables``); it is in no Group by, so it splits no mark.
Every height is worked out by hand from the values saved below.
"""

from __future__ import annotations

import logging

from conftest import SESSIONS, SUBJECTS, TRIALS
from scidb import BaseVariable
from scistackplot import DerivedKey, Layer, PlotKind, PlotSpec, Slot, resolve
from scistackplot.model.spec import FactorVariable

from scistackplotdb import ScidbSource


class SidedEmg(BaseVariable):
    """Trial-level wide record: one number per sided muscle."""

    schema_version = 1


#: column -> value on (trial 1, trial 2). Trial 1 is a left cycle, trial 2 a right one.
VALUES = {"LHAM": (1.0, 3.0), "RHAM": (10.0, 30.0)}
SIDE = FactorVariable("Gait", "Side")
DERIVED = {"MuscleSide": DerivedKey(None, {"LHAM": "L", "RHAM": "R"})}


def _save(db) -> None:
    for subject in SUBJECTS:
        for session in SESSIONS:
            for index, trial in enumerate(TRIALS):
                SidedEmg.save(
                    {column: pair[index] for column, pair in VALUES.items()},
                    subject=subject, session=session, trial=trial,
                )


def _spec(**fields) -> PlotSpec:
    return PlotSpec(
        layers=[Layer("SidedEmg", PlotKind.BAR, {"value": Slot("SidedEmg")}, group_by=["MuscleSide"], colour_by="MuscleSide")],
        derived_keys=DERIVED,
        figure_level="*",
        **fields,
    )


def _bars(spec: PlotSpec, source: ScidbSource) -> dict[str, float]:
    table = source.layer_table(spec)
    assert not table.layer_notes, table.layer_notes
    (figure,) = resolve(spec, table)
    (panel,) = figure.panels
    assert figure.color_factor == "MuscleSide"
    return {str(colour): round(float(y), 6) for colour, y in zip(panel.frame["__color"], panel.frame["__y"])}


def test_without_a_comparison_each_bar_averages_both_legs_cycles(with_gait):
    _save(with_gait)
    assert _bars(_spec(), ScidbSource(with_gait)) == {"L": 2.0, "R": 20.0}


def test_each_muscle_on_its_own_legs_cycles_from_another_variables_column(with_gait, caplog):
    _save(with_gait)
    spec = _spec(factor_variables=[SIDE], key_matches=[("MuscleSide", SIDE.factor_name)])
    with caplog.at_level(logging.INFO):
        bars = _bars(spec, ScidbSource(with_gait))
    # LHAM on trial 1 (the L trial) is 1; RHAM on trial 2 (the R trial) is 30.
    assert bars == {"L": 1.0, "R": 30.0}
    rows = len(SUBJECTS) * len(SESSIONS) * len(TRIALS) * len(VALUES)
    assert f"keys compared (MuscleSide = Side): {rows} -> {rows // 2} row(s)" in caplog.text


def test_each_muscle_on_the_other_legs_cycles(with_gait):
    _save(with_gait)
    spec = _spec(factor_variables=[SIDE], key_matches=[("MuscleSide", SIDE.factor_name, "ne")])
    # LHAM on trial 2 is 3; RHAM on trial 1 is 10.
    assert _bars(spec, ScidbSource(with_gait)) == {"L": 3.0, "R": 10.0}


def test_the_joined_column_alone_changes_nothing(with_gait):
    """Joined for the comparison only: with no pair the bars are the plain ones."""
    _save(with_gait)
    assert _bars(_spec(factor_variables=[SIDE]), ScidbSource(with_gait)) == {"L": 2.0, "R": 20.0}


def test_a_label_column_is_not_reported_as_numbers_gone_missing(with_gait, caplog):
    """``Gait.Side`` holds text in every record: a label, not a sparse number."""
    _save(with_gait)
    spec = _spec(factor_variables=[SIDE], key_matches=[("MuscleSide", SIDE.factor_name)])
    with caplog.at_level(logging.DEBUG):
        _bars(spec, ScidbSource(with_gait))
    assert "Gait.Side holds a number in only" not in caplog.text
    assert "hold text in every record (label column(s), not sparse numbers)" in caplog.text


def test_compare_offers_a_derived_key_and_a_joined_column(with_gait):
    """Compare's reference is a level of anything a layer is grouped by: a
    derived key (MuscleSide) and a joined column (Gait.Side) are offered like
    a schema key, and comparing to MuscleSide L puts the L bar at 0."""
    from scistackplot import capabilities
    from scistackplot.model.spec import Comparison

    _save(with_gait)
    source = ScidbSource(with_gait)
    layer = Layer("SidedEmg", PlotKind.BAR, {"value": Slot("SidedEmg")}, group_by=["MuscleSide", "Side"], colour_by="MuscleSide")
    spec = PlotSpec(layers=[layer], derived_keys=DERIVED, factor_variables=[SIDE], figure_level="*")
    offer = capabilities(spec, source.layer_table(spec), schema_keys=["subject", "session", "trial"])["comparison"]
    assert offer["available"], offer["reason"]
    assert offer["layers"] == [{"name": "MuscleSide", "levels": ["L", "R"]}, {"name": "Side", "levels": ["L", "R"]}]

    layer = Layer("SidedEmg", PlotKind.BAR, {"value": Slot("SidedEmg")}, group_by=["MuscleSide"], colour_by="MuscleSide", comparison=Comparison(layer="MuscleSide", level="L"))
    spec = PlotSpec(layers=[layer], derived_keys=DERIVED, figure_level="*")
    (figure,) = resolve(spec, source.layer_table(spec))
    bars = {str(row["__x"]): row["__y"] for row in figure.panels[0].frame.to_dict("records")}
    assert bars == {"L": 0.0, "R": 18.0}
