"""A table's columns stay a key once keys are read from their names.

The user's report (2026-12-13): with ``Muscle`` and ``MuscleSide`` read from
the column names of ``EMG`` (LHAM, RHAM, LRF, RRF), "one panel per ColName"
was gone. The column factor was averaged within each mark and nothing could
say otherwise: "One line per" did not offer it, and a panel placement stored
for it was overruled (``ColName is arranged as facet but the Group by
averages it``).

The rule now (``levels.split_fields``, ``roles.figure_level_roles``):

* the column factor is offered in a layer's "One line per", innermost;
* NOT ticked (and for a layer with nothing stored) the columns are averaged
  within each mark, which is what was drawn before;
* ticked, each column is its own mark: a panel each by default, as a table's
  columns are without derived keys, or on the same axes when placed there.

A trace is flat at 100*muscle + 10*(column side) + cycle, so every number
below is worked out by hand.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import DerivedKey, Layer, LongTable, PlotKind, PlotSpec, Slot
from scistackplot.model.levels import group_by_report, keyed_fields, split_fields
from scistackplot.model.spec import Role
from scistackplot.reduce.derived_keys import apply_derived_keys
from scistackplot.reduce.layers import build_layer_table

TRIALS, CYCLES = ["1", "2"], ["1", "2", "3", "4"]
MUSCLES, SIDES = ["HAM", "RF"], ["L", "R"]
COLUMNS = [f"{side}{muscle}" for muscle in MUSCLES for side in SIDES]  # LHAM RHAM LRF RRF
#: The order the panels are drawn in: the columns' natural sort.
PANELS = sorted(COLUMNS)  # LHAM LRF RHAM RRF
N = 5
MUSCLE = {column: column[1:] for column in COLUMNS}
MUSCLE_SIDE = {column: column[0] for column in COLUMNS}
DERIVED_KEYS = {"Muscle": DerivedKey(None, MUSCLE), "MuscleSide": DerivedKey(None, MUSCLE_SIDE)}


def _height(column: str, cycle: str) -> float:
    return 100 * MUSCLES.index(MUSCLE[column]) + 10 * SIDES.index(MUSCLE_SIDE[column]) + int(cycle)


def _emg() -> LongTable:
    rows = [
        {"subject": "01", "trial": t, "cycle": c, "ColName": column, "EMG": [_height(column, c)] * N}
        for t in TRIALS for c in CYCLES for column in COLUMNS
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=["subject", "trial", "cycle", "ColName"], measures=["EMG"],
        name="EMG", schema_levels=["subject", "trial", "cycle"], field_factors=["ColName"],
    )


def table_for(variable, groupings):
    return _emg()


def _spec(group_by, *, derived_keys=DERIVED_KEYS, colour_by=None, **fields) -> PlotSpec:
    fields.setdefault("figure_level", "cycle")
    return PlotSpec(
        layers=[Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, group_by=group_by, colour_by=colour_by)],
        derived_keys=derived_keys,
        **fields,
    )


def _figures(spec):
    table = build_layer_table(spec, table_for)
    assert not table.layer_notes, table.layer_notes
    return table, sp.resolve(spec, table)


def _first_figure(spec):
    """The figure of trial 1, cycle 1."""
    table, figures = _figures(spec)
    figure = next(f for f in figures if str(f.figure_key["trial"]) == "1" and str(f.figure_key["cycle"]) == "1")
    return table, figure


def _heights(panel) -> list[float]:
    """The height of each line of a panel at x = 0, in drawn order."""
    first = panel.frame[panel.frame["__x"] == 0]
    return [round(float(y), 6) for y in first["__y"]]


def _report(spec) -> dict:
    table = build_layer_table(spec, table_for)
    (layer,) = sp.capabilities(spec, table, schema_keys=["subject", "trial", "cycle"])["layers"]
    return layer["group_by"]


# --- the owner ---------------------------------------------------------------------


def test_the_column_factor_of_a_keyed_table_is_a_field_a_group_by_may_name():
    keyed, _ = apply_derived_keys(_emg(), DERIVED_KEYS, "EMG")
    assert keyed_fields(keyed) == ["ColName"]
    assert keyed_fields(_emg()) == [], "no key read from the column names: nothing to name"


def test_a_key_read_from_another_key_does_not_make_the_columns_a_field_to_name():
    """``Phase`` from ``trial`` keys the trial, not the columns."""
    keyed, _ = apply_derived_keys(_emg(), {"Phase": DerivedKey("trial", {"1": "early", "2": "late"})}, "EMG")
    assert keyed.has_factor("Phase")
    assert keyed_fields(keyed) == []


def test_split_fields_are_the_keyed_columns_a_stored_set_names(caplog):
    keyed, _ = apply_derived_keys(_emg(), DERIVED_KEYS, "EMG")
    with caplog.at_level(logging.DEBUG):
        assert split_fields(["Muscle", "ColName"], keyed) == ("ColName",)
    assert "[partition] group by ['Muscle', 'ColName']: one mark per ['ColName'] too" in caplog.text
    assert split_fields(["Muscle"], keyed) == ()
    assert split_fields([], keyed) == ()
    assert split_fields(None, keyed) == ()
    assert split_fields(["ColName"], _emg()) == (), "not a keyed table: its columns are panels by their own rule"


# --- what is drawn -----------------------------------------------------------------


#: Figure > "One panel per", ColName ticked (the one way to ask for panels).
PANEL_EACH = {"ColName": Role.FACET}


def test_one_line_per_column_alone_keeps_the_lines_on_the_same_axes():
    """Ticking ColName in "One line per" splits the lines and says nothing
    about panels: where a key goes is "One panel per" alone (2026-12-13)."""
    _, figure = _first_figure(_spec(["ColName"]))
    (panel,) = figure.panels
    assert sorted(_heights(panel)) == [1.0, 11.0, 101.0, 111.0]


def test_one_panel_per_column_when_the_group_by_names_the_columns(caplog):
    """The user's panels: one figure per cycle, one panel per ColName, one
    line in each: that column's own trace, not a mean of several."""
    spec = _spec(["ColName"], roles=PANEL_EACH)
    with caplog.at_level(logging.DEBUG):
        table, figure = _first_figure(spec)
    assert [panel.key for panel in figure.panels] == [{"ColName": column} for column in PANELS]
    for panel, column in zip(figure.panels, PANELS):
        assert _heights(panel) == [_height(column, "1")], column
    # By hand, cycle 1: LHAM 1, LRF 101, RHAM 11, RRF 111.
    assert [_heights(panel) for panel in figure.panels] == [[1.0], [101.0], [11.0], [111.0]]
    assert "one mark per column, on the same axes unless a panel each is stored" in caplog.text
    assert "ColName is arranged as" not in caplog.text


def test_every_figure_has_every_columns_panel():
    _, figures = _figures(_spec(["ColName"], roles=PANEL_EACH))
    assert len(figures) == len(TRIALS) * len(CYCLES)
    for figure in figures:
        cycle = str(figure.figure_key["cycle"])
        assert [_heights(panel) for panel in figure.panels] == [[_height(column, cycle)] for column in PANELS]


def test_the_columns_share_the_axes_when_placed_there():
    """Figure > Panels, ColName unticked: ``roles[ColName] = group``."""
    _, figure = _first_figure(_spec(["ColName"], roles={"ColName": Role.GROUP}))
    (panel,) = figure.panels
    assert panel.key == {}
    assert sorted(_heights(panel)) == [1.0, 11.0, 101.0, 111.0], "four lines, one per column, on one pair of axes"


def test_the_columns_are_averaged_when_the_group_by_leaves_them_out(caplog):
    """Group by Muscle alone, nothing said about panels: one line per
    muscle, the mean of its two columns."""
    spec = _spec(["Muscle"])
    with caplog.at_level(logging.DEBUG):
        _, figure = _first_figure(spec)
    (panel,) = figure.panels
    # HAM: (1 + 11) / 2 = 6. RF: (101 + 111) / 2 = 106.
    assert sorted(_heights(panel)) == [6.0, 106.0]
    assert "averaged (keys read from their names)" in caplog.text


@pytest.mark.parametrize("group_by", [None, ["Muscle"], ["Muscle", "MuscleSide"]])
def test_a_panel_per_column_is_enough_whatever_one_line_per_says(group_by, caplog):
    """The user's report (2026-12-13): "One panel per" had ColName ticked and
    one panel was drawn, because "One line per" did not name it. A panel key
    always splits the marks (``partition.split_set``): the panel tick alone
    draws a panel per column, each with that column's own line."""
    spec = _spec(group_by, roles={"ColName": Role.FACET})
    with caplog.at_level(logging.DEBUG):
        _, figure = _first_figure(spec)
    assert [panel.title for panel in figure.panels] == PANELS
    assert [_heights(panel) for panel in figure.panels] == [[_height(column, "1")] for column in PANELS]
    assert "arranged as facet but the Group by averages it" not in caplog.text
    told = _report(spec)
    assert told["panel_keys"] == ["ColName"], "split by the figure's panels"
    assert "ColName" not in [o["key"] for o in told["offers"]], "so not a choice in One line per"


def test_the_panels_list_is_the_backends_and_names_every_key_inside_the_figure():
    """Figure > "One panel per" reads ONE list (``capabilities.panel_keys``):
    every key inside the figure and the columns, ticked where it is a panel."""
    def rows(spec):
        table = build_layer_table(spec, lambda *_: _emg())
        return [(row["key"], row["panel"]) for row in sp.capabilities(spec, table, schema_keys=["subject", "trial", "cycle"])["panel_keys"]]

    assert rows(_spec(["Muscle"])) == [("Muscle", False), ("MuscleSide", False), ("ColName", False)]
    assert rows(_spec(["Muscle"], roles={"ColName": Role.FACET})) == [("Muscle", False), ("MuscleSide", False), ("ColName", True)]
    assert rows(_spec(["Muscle"], roles={"MuscleSide": Role.FACET})) == [("Muscle", False), ("MuscleSide", True), ("ColName", False)]
    # Ticked in "One line per" with nothing said about panels: on the same axes.
    assert rows(_spec(["ColName"])) == [("Muscle", False), ("MuscleSide", False), ("ColName", False)]
    assert rows(_spec(["ColName"], roles={"ColName": Role.GROUP})) == [("Muscle", False), ("MuscleSide", False), ("ColName", False)]


def test_a_layer_with_nothing_stored_draws_what_it_drew_before():
    """No Group by: every record a line, split by the keys read from the
    names. The column factor adds nothing and takes nothing away."""
    _, figure = _first_figure(_spec(None))
    assert sum(len(_heights(panel)) for panel in figure.panels) == len(COLUMNS)
    assert sorted(h for panel in figure.panels for h in _heights(panel)) == [1.0, 11.0, 101.0, 111.0]
    assert all("ColName" not in panel.key for panel in figure.panels)


def test_one_panel_per_column_each_line_coloured_by_a_key_read_from_its_name():
    """Tick ColName and MuscleSide, colour by MuscleSide: half the panels
    are one colour and half the other."""
    spec = _spec(["ColName", "MuscleSide"], colour_by="MuscleSide", roles=PANEL_EACH)
    _, figure = _first_figure(spec)
    assert figure.color_factor == "MuscleSide"
    assert [panel.key for panel in figure.panels] == [{"ColName": column} for column in PANELS]
    painted = {}
    for panel, column in zip(figure.panels, PANELS):
        colours = {str(c) for c in panel.frame["__color"]}
        assert len(colours) == 1, (column, colours)
        painted[column] = colours.pop()
        assert _heights(panel) == [_height(column, "1")]
    assert painted == {"LHAM": "L", "RHAM": "R", "LRF": "L", "RRF": "R"}


def test_columns_and_a_key_read_from_them_in_separate_panels_together():
    """ColName in panels and Muscle in panels: a panel per (Muscle, column)
    that exists, never an empty one for LHAM x RF."""
    spec = _spec(["Muscle", "ColName"], roles={"Muscle": Role.FACET, **PANEL_EACH})
    _, figure = _first_figure(spec)
    keys = [(str(panel.key["Muscle"]), str(panel.key["ColName"])) for panel in figure.panels]
    assert sorted(keys) == sorted((MUSCLE[column], column) for column in COLUMNS)


def test_a_figure_per_key_read_from_the_names_holds_only_its_own_columns():
    spec = _spec(["Muscle", "ColName"], figure_level="Muscle", key_order=["Muscle", "subject", "trial", "cycle"], roles=PANEL_EACH)
    _, figures = _figures(spec)
    assert [str(f.figure_key["Muscle"]) for f in figures] == MUSCLES
    for figure in figures:
        muscle = str(figure.figure_key["Muscle"])
        assert [str(panel.key["ColName"]) for panel in figure.panels] == [c for c in COLUMNS if MUSCLE[c] == muscle]
        for panel in figure.panels:
            column = str(panel.key["ColName"])
            # One line: the column's mean over both trials' four cycles.
            assert _heights(panel) == [float(np.mean([_height(column, c) for c in CYCLES]))]


def test_a_bar_per_column():
    """A plot type on schema keys follows the same rule."""
    scalars = _emg().frame.assign(EMG=lambda f: f["EMG"].map(lambda v: v[0]))
    table = LongTable.from_frame(
        scalars, factors=["subject", "trial", "cycle", "ColName"], measures=["EMG"],
        name="EMG", schema_levels=["subject", "trial", "cycle"], field_factors=["ColName"],
    )
    spec = PlotSpec(
        layers=[Layer("EMG", PlotKind.BAR, {"value": Slot("EMG")}, group_by=["ColName"])],
        derived_keys=DERIVED_KEYS, figure_level="trial", roles=PANEL_EACH,
    )
    built = build_layer_table(spec, lambda variable, groupings: table)
    figure = sp.resolve(spec, built)[0]
    assert [panel.key for panel in figure.panels] == [{"ColName": column} for column in PANELS]
    for panel, column in zip(figure.panels, PANELS):
        # One bar: the column's mean over the trial's four cycles.
        assert [round(float(y), 6) for y in panel.frame["__y"]] == [float(np.mean([_height(column, c) for c in CYCLES]))]


def test_a_table_with_no_key_read_from_its_names_keeps_a_panel_per_column():
    """Nothing to do with derived keys: a table's columns are panels, and a
    Group by that names ColName (it cannot be ticked there) changes nothing."""
    for group_by in (None, ["trial"], ["ColName"]):
        spec = _spec(group_by, derived_keys={}, figure_level="trial")
        _, figures = _figures(spec)
        assert [panel.key for panel in figures[0].panels] == [{"ColName": column} for column in PANELS], group_by


# --- what the rail is told ---------------------------------------------------------


def test_the_column_factor_is_offered_innermost_and_not_ticked():
    told = _report(_spec(["Muscle"]))
    assert [(o["key"], o["chosen"]) for o in told["offers"]] == [
        ("Muscle", True), ("MuscleSide", False), ("ColName", False),
    ]
    assert told["averages"] == ["MuscleSide", "ColName"]
    assert told["marks_text"] == "One line per Muscle: the mean over MuscleSide, ColName."
    assert told["every_record"] is False


def test_a_ticked_column_factor_is_reported_as_splitting_the_marks():
    """On the same axes it is a choice of "One line per"; as a panel each
    (Figure > Panels) it is the panels' and not offered."""
    told = _report(_spec(["ColName"]))
    assert [(o["key"], o["chosen"]) for o in told["offers"]] == [
        ("Muscle", False), ("MuscleSide", False), ("ColName", True),
    ]
    assert told["keys"] == ["ColName"] and told["panel_keys"] == []
    assert told["marks_text"] == "One line per ColName: the mean over Muscle, MuscleSide."
    assert all(o["available"] for o in told["offers"])
    panelled = _report(_spec(["ColName"], roles=PANEL_EACH))
    assert panelled["panel_keys"] == ["ColName"] and panelled["keys"] == []
    assert [o["key"] for o in panelled["offers"]] == ["Muscle", "MuscleSide"]


def test_every_key_ticked_is_every_record():
    told = _report(_spec(["Muscle", "MuscleSide", "ColName"]))
    assert told["every_record"] is True and told["averages"] == []
    assert told["marks_text"] == "One line per record: nothing is averaged."


def test_a_layer_with_nothing_stored_is_told_its_columns_are_averaged():
    """No level says "one mark per column", so the chip starts unticked."""
    told = _report(_spec(None))
    assert told["stored"] is False
    assert ("ColName", False) in [(o["key"], o["chosen"]) for o in told["offers"]]
    assert "ColName" in told["averages"]


def test_the_column_factor_is_not_offered_without_a_key_read_from_the_names():
    told = _report(_spec(["trial"], derived_keys={}, figure_level="subject"))
    assert "ColName" not in [o["key"] for o in told["offers"]]


def test_a_colour_key_left_out_is_still_named_when_the_columns_are_ticked():
    """Coloured by MuscleSide, split by ColName only: each column has one
    MuscleSide, but colour paints only a key the marks are split by, and the
    rail offers to tick it."""
    told = _report(_spec(["ColName"], colour_by="MuscleSide"))
    assert told["unpainted"] == "MuscleSide"
    assert "Tick MuscleSide to colour by it." in told["marks_text"]


def test_group_by_report_offers_fields_after_the_keys():
    layer = Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, group_by=["trial", "ColName"])
    depths = {"subject": 1, "trial": 2, "cycle": 3}
    report = group_by_report(layer, list(depths), depths, "subject", "trial", lead=True, fields=["ColName"])
    assert [(o["key"], o["chosen"]) for o in report["offers"]] == [("trial", True), ("cycle", False), ("ColName", True)]
    assert report["keys"] == ["trial", "ColName"] and report["averages"] == ["cycle"]
    # Read from a level (nothing stored): the field is never part of a level's set.
    unset = Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")})
    report = group_by_report(unset, list(depths), depths, "subject", None, lead=True, fields=["ColName"])
    assert [(o["key"], o["chosen"]) for o in report["offers"]] == [("trial", True), ("cycle", True), ("ColName", False)]


@pytest.mark.parametrize("group_by", [["ColName"], ["Muscle", "ColName"], ["Muscle"]])
def test_the_spec_survives_the_wire(group_by):
    spec = _spec(group_by)
    again = PlotSpec.from_dict(spec.to_dict())
    assert again.layers[0].group_by == group_by
    _, before = _figures(spec)
    _, after = _figures(again)
    assert [[_heights(p) for p in f.panels] for f in before] == [[_heights(p) for p in f.panels] for f in after]


def test_a_stored_role_that_overrules_the_columns_panels_is_said_in_the_log(caplog):
    """2026-12-13: "One panel per" showed ColName ticked and one panel was
    drawn. The one state found that does that is a role stored for the column
    factor other than FACET / GROUP while the Group by names it: the stored
    role wins (as every stored role does), so the log has to say so."""
    from scistackplot.model.roles import complete_assignment

    spec = PlotSpec(
        layers=[Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, group_by=["subject", "trial", "cycle", "Muscle", "MuscleSide", "ColName"])],
        derived_keys=DERIVED_KEYS, figure_level="cycle", roles={"ColName": Role.COLLAPSE},
    )
    table = build_layer_table(spec, lambda *_: _emg())
    with caplog.at_level(logging.WARNING):
        roles = complete_assignment(spec, table).roles
    assert roles["ColName"] is Role.COLLAPSE, "a stored role still wins"
    assert "ColName splits the marks (group by default) but the plot stores the role collapse" in caplog.text
    caplog.clear()
    plain = PlotSpec(layers=spec.layers, derived_keys=DERIVED_KEYS, figure_level="cycle")
    with caplog.at_level(logging.WARNING):
        assert complete_assignment(plain, build_layer_table(plain, lambda *_: _emg())).roles["ColName"] is Role.GROUP
    assert "stores the role" not in caplog.text
