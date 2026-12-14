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
from scistackplot.model.spec import FactorVariable, Role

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


def test_the_joined_column_is_called_by_its_qualified_name(with_gait):
    """On a real database: the factor is ``Side``, and everything a person
    reads calls it ``Gait.Side`` (``sources.base.with_grouping_labels``)."""
    from scistackplot import capabilities

    _save(with_gait)
    spec = _spec(factor_variables=[SIDE], key_matches=[("MuscleSide", SIDE.factor_name)])
    table = ScidbSource(with_gait).layer_table(spec)
    assert table.factor("Side").name == "Side"
    assert table.display_of("Side") == "Gait.Side"
    assert capabilities(spec, table)["key_labels"] == {"Side": "Gait.Side"}
    (figure,) = resolve(spec, table)
    caption = {entry["key"]: entry["value"] for entry in figure.caption}
    assert caption["Only where"] == "MuscleSide = Gait.Side"


# --- a comparison KEY on the same two keys (2026-12-13) -----------------------------
# ``IpsiContra`` names both halves of ``MuscleSide = Gait.Side`` instead of
# keeping one: "Ipsi" where the muscle is on the trial's own leg, "Contra"
# where it is on the other. scistackplot/tests/test_comparison_keys.py pins
# the owner on a hand-built table; these pin it on a real database, where
# the right side is a column of ANOTHER variable joined by the source.

IPSI = DerivedKey("MuscleSide", {"equal": "Ipsi", "differ": "Contra"}, compare_with=SIDE.factor_name)
WITH_IPSI = {**DERIVED, "IpsiContra": IPSI}


def _keyed_spec(group_by, *, figure_level="*", colour_by="IpsiContra", **fields) -> PlotSpec:
    fields.setdefault("factor_variables", [SIDE])
    return PlotSpec(
        layers=[
            Layer(
                "SidedEmg", PlotKind.BAR, {"value": Slot("SidedEmg")},
                group_by=list(group_by), colour_by=colour_by,
            )
        ],
        derived_keys=WITH_IPSI,
        figure_level=figure_level,
        **fields,
    )


def test_a_bar_per_outcome_of_the_comparison(with_gait, caplog):
    _save(with_gait)
    spec = _keyed_spec(["IpsiContra"])
    with caplog.at_level(logging.INFO):
        table = ScidbSource(with_gait).layer_table(spec)
    assert not table.layer_notes, table.layer_notes
    (figure,) = resolve(spec, table)
    (panel,) = figure.panels
    assert figure.color_factor == "IpsiContra" and figure.color_order == ["Ipsi", "Contra"]
    bars = {str(colour): round(float(y), 6) for colour, y in zip(panel.frame["__color"], panel.frame["__y"])}
    # Ipsi: LHAM on trial 1 (1) and RHAM on trial 2 (30) -> 15.5.
    # Contra: RHAM on trial 1 (10) and LHAM on trial 2 (3) -> 6.5.
    assert bars == {"Ipsi": 15.5, "Contra": 6.5}
    rows = len(SUBJECTS) * len(SESSIONS) * len(TRIALS) * len(VALUES)
    assert (
        f"IpsiContra = (MuscleSide compared with Side): {rows // 2} Ipsi, {rows // 2} Contra, 0 left out"
        in caplog.text
    )
    assert table.factor("IpsiContra").compared_with == "Side"


def test_one_panel_per_column_coloured_ipsi_or_contra(with_gait):
    """The user's figure: one figure per trial (the cycle here), a panel per
    column, and each panel's one bar painted by whether its muscle is on the
    trial's own leg. The colours swap between the L trial and the R trial;
    the panels do not."""
    _save(with_gait)
    spec = _keyed_spec(
        ["ColName", "IpsiContra"], figure_level="trial", key_order=["trial", "subject", "session"],
        # Figure > "One panel per", ColName ticked: a tick in "One line per"
        # alone keeps the columns on the same axes (2026-12-13).
        roles={"ColName": Role.FACET},
    )
    table = ScidbSource(with_gait).layer_table(spec)
    assert not table.layer_notes, table.layer_notes
    figures = resolve(spec, table)
    assert [str(f.figure_key["trial"]) for f in figures] == list(TRIALS)
    drawn = {}
    for figure in figures:
        assert [panel.key for panel in figure.panels] == [{"ColName": "LHAM"}, {"ColName": "RHAM"}]
        drawn[str(figure.figure_key["trial"])] = {
            str(panel.key["ColName"]): {
                str(colour): round(float(y), 6)
                for colour, y in zip(panel.frame["__color"], panel.frame["__y"])
            }
            for panel in figure.panels
        }
    assert drawn == {
        "1": {"LHAM": {"Ipsi": 1.0}, "RHAM": {"Contra": 10.0}},  # an L trial
        "2": {"LHAM": {"Contra": 3.0}, "RHAM": {"Ipsi": 30.0}},  # an R trial
    }


def test_the_key_says_so_when_the_other_variables_column_is_not_joined(with_gait, caplog):
    _save(with_gait)
    spec = _keyed_spec(["MuscleSide"], colour_by="MuscleSide", factor_variables=[])
    with caplog.at_level(logging.WARNING):
        table = ScidbSource(with_gait).layer_table(spec)
    assert not table.has_factor("IpsiContra")
    notes = [note for layer_notes in table.layer_notes.values() for note in layer_notes]
    assert any(
        note.startswith("IpsiContra compares MuscleSide with Side, and SidedEmg has no Side: IpsiContra is not used.")
        for note in notes
    ), notes
    # The bars are the plain ones: the key that could not be read changed nothing.
    (figure,) = resolve(spec, table)
    (panel,) = figure.panels
    assert {str(c): round(float(y), 6) for c, y in zip(panel.frame["__color"], panel.frame["__y"])} == {"L": 2.0, "R": 20.0}


def test_the_rail_is_told_the_comparison_key_and_its_joined_side(with_gait):
    from scistackplot import capabilities

    _save(with_gait)
    spec = _keyed_spec(["ColName", "IpsiContra"])
    table = ScidbSource(with_gait).layer_table(spec)
    report = capabilities(spec, table)
    assert report["key_labels"] == {"Side": "Gait.Side"}
    info = next(f for f in report["factors"] if f["name"] == "IpsiContra")
    assert (info["derived_from"], info["compared_with"], info["levels"]) == ("MuscleSide", "Side", ["Ipsi", "Contra"])
    (layer,) = report["layers"]
    offers = {o["key"]: o["chosen"] for o in layer["group_by"]["offers"]}
    assert offers["ColName"] is True and offers["IpsiContra"] is True and offers["MuscleSide"] is False
    assert layer["group_by"]["unpainted"] is None


def test_a_where_on_the_same_keys_beside_the_key_is_reported(with_gait):
    _save(with_gait)
    spec = _keyed_spec(["IpsiContra"], key_matches=[("MuscleSide", SIDE.factor_name)])
    table = ScidbSource(with_gait).layer_table(spec)
    (figure,) = resolve(spec, table)
    (warning,) = figure.data_warnings
    assert warning.startswith("IpsiContra has one level here (Ipsi): the filter where= MuscleSide = Side keeps only")
    (panel,) = figure.panels
    assert {str(c): round(float(y), 6) for c, y in zip(panel.frame["__color"], panel.frame["__y"])} == {"Ipsi": 15.5}
