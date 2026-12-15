"""Comparison keys: a derived key with two levels, read off two keys agreeing.

The user's plot (2026-12-13): ``EMG`` has a column per sided muscle (LHAM,
RHAM, LRF, RRF), recorded per gait cycle; ``side`` (a column of another
variable) says which leg each cycle is, and ``MuscleSide`` is read from the
column names. Wanted: one figure per cycle, one panel per column, each line
coloured by whether the muscle is on the cycle's own leg ("Ipsi") or the
other ("Contra"). Colouring by ``MuscleSide`` cannot say that: RHAM is the
wanted trace on an R cycle and the unwanted one on an L cycle.

    IpsiContra = MuscleSide compared with side: {equal: Ipsi, differ: Contra}

The owner is ``reduce.derived_keys.apply_derived_keys``; "two keys agree" is
``reduction.MatchKeys.same``, which the ``where=`` filter reads too.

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
from scistackplot.model.derived import COMPARISON_LEVELS, DIFFER, EQUAL, ProjectKey, in_use, where_key
from scistackplot.model.levels import keyed_fields
from scistackplot.model.spec import Role
from scistackplot.reduce.derived_keys import apply_derived_keys
from scistackplot.reduce.layers import build_layer_table
from scistackplot.reduce.reduction import MatchKeys
from scistackplot.reduce.resolve import comparison_key_warnings, key_match_warnings

KEYS = ["subject", "trial", "cycle"]
TRIALS, CYCLES = ["1", "2"], ["1", "2", "3", "4"]
MUSCLES, SIDES = ["HAM", "RF"], ["L", "R"]
COLUMNS = [f"{side}{muscle}" for muscle in MUSCLES for side in SIDES]
PANELS = sorted(COLUMNS)  # the order the panels are drawn in
N = 5
MUSCLE = {column: column[1:] for column in COLUMNS}
MUSCLE_SIDE = {column: column[0] for column in COLUMNS}

IPSI = DerivedKey("MuscleSide", {EQUAL: "Ipsi", DIFFER: "Contra"}, compare_with="side")
DERIVED_KEYS = {
    "Muscle": DerivedKey(None, MUSCLE),
    "MuscleSide": DerivedKey(None, MUSCLE_SIDE),
    "IpsiContra": IPSI,
}


def _cycle_side(cycle: str) -> str:
    """Odd cycles are left-leg cycles, even ones right."""
    return "L" if int(cycle) % 2 else "R"


def _height(column: str, cycle: str) -> float:
    return 100 * MUSCLES.index(MUSCLE[column]) + 10 * SIDES.index(MUSCLE_SIDE[column]) + int(cycle)


def _expected(column: str, cycle: str) -> str:
    return "Ipsi" if MUSCLE_SIDE[column] == _cycle_side(cycle) else "Contra"


def _emg(side=_cycle_side) -> LongTable:
    """As the source hands it over with ``side`` joined."""
    rows = [
        {
            "subject": "01", "trial": t, "cycle": c, "side": side(c),
            "ColName": column, "EMG": [_height(column, c)] * N,
        }
        for t in TRIALS for c in CYCLES for column in COLUMNS
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=["subject", "trial", "side", "cycle", "ColName"], measures=["EMG"],
        name="EMG", schema_levels=["subject", "trial", "side", "cycle"], field_factors=["ColName"],
    )


def table_for(variable, groupings):
    return _emg()


def _spec(group_by=("ColName", "IpsiContra"), *, colour_by="IpsiContra", derived_keys=None, **fields) -> PlotSpec:
    fields.setdefault("figure_level", "cycle")
    # Figure > "One panel per", ColName ticked: the one way to ask for a
    # panel per column (a tick in "One line per" keeps the same axes).
    fields.setdefault("roles", {"ColName": sp.Role.FACET})
    return PlotSpec(
        layers=[
            Layer(
                "EMG", PlotKind.LINE, {"value": Slot("EMG")},
                group_by=list(group_by) if group_by is not None else None, colour_by=colour_by,
            )
        ],
        derived_keys=DERIVED_KEYS if derived_keys is None else derived_keys,
        **fields,
    )


def _figure_of(spec, trial: str, cycle: str):
    table = build_layer_table(spec, table_for)
    assert not table.layer_notes, table.layer_notes
    figures = sp.resolve(spec, table)
    return next(
        f for f in figures
        if str(f.figure_key.get("trial")) == trial and str(f.figure_key.get("cycle")) == cycle
    )


def _painted(panel) -> dict[str, float]:
    """``{colour level: height at x = 0}`` of a panel's lines."""
    first = panel.frame[panel.frame["__x"] == 0]
    return {str(colour): round(float(y), 6) for colour, y in zip(first["__color"], first["__y"])}


# --- the definition ----------------------------------------------------------------


def test_a_comparison_key_is_a_derived_key_with_a_second_key():
    assert IPSI.is_comparison and not IPSI.from_columns
    assert IPSI.to_dict() == {
        "source": "MuscleSide", "levels": {"equal": "Ipsi", "differ": "Contra"}, "compare_with": "side",
    }
    assert DerivedKey.from_dict(IPSI.to_dict()) == IPSI
    assert COMPARISON_LEVELS == ("equal", "differ")


def test_a_mapping_key_is_stored_as_it_was():
    """No ``compare_with`` in the dict of a key that has none: what a project
    stores and what a saved plot stored before are unchanged."""
    plain = DerivedKey(None, MUSCLE)
    assert plain.to_dict() == {"source": None, "levels": MUSCLE}
    assert not plain.is_comparison and plain.from_columns
    assert DerivedKey.from_dict({"source": "subject", "levels": {"s1": "young"}}).compare_with is None
    assert DerivedKey.from_dict({"source": None, "levels": {}, "compare_with": ""}).compare_with is None


def test_a_comparison_key_survives_the_wire_inside_a_plot():
    spec = _spec()
    again = PlotSpec.from_dict(spec.to_dict())
    assert again.derived_keys == DERIVED_KEYS
    assert again.derived_keys["IpsiContra"].compare_with == "side"


def test_a_used_where_key_brings_the_keys_it_reads():
    """``in_use``: naming ``IpsiContra`` is enough; ``MuscleSide`` (which its
    formula reads) comes with it, before it. ``side`` is a key of the data."""
    project = {
        "Muscle": ProjectKey("Muscle", derived=DerivedKey(None, MUSCLE)),
        "MuscleSide": ProjectKey("MuscleSide", derived=DerivedKey(None, MUSCLE_SIDE)),
        "IpsiContra": ProjectKey("IpsiContra", derived=IPSI),
    }
    keys, joined, missing = in_use(project, ["IpsiContra"])
    assert list(keys) == ["MuscleSide", "IpsiContra"] and joined == [] and missing == []
    assert in_use(project, []) == ({}, [], []), "nothing named: nothing used"
    assert in_use(project, ["Gone", "Muscle"]) == ({"Muscle": project["Muscle"].derived}, [], ["Gone"])


def test_a_variable_key_is_joined_and_a_where_key_that_reads_it_joins_it_too():
    side = sp.model.spec.FactorVariable("Cycles", "side")
    project = {
        "side": ProjectKey("side", grouping=side),
        "MuscleSide": ProjectKey("MuscleSide", derived=DerivedKey(None, MUSCLE_SIDE)),
        "IpsiContra": ProjectKey("IpsiContra", derived=IPSI),
    }
    assert in_use(project, ["side"]) == ({}, [side], [])
    keys, joined, _ = in_use(project, ["IpsiContra"])
    assert list(keys) == ["MuscleSide", "IpsiContra"] and joined == [side]


def test_a_stored_where_key_is_the_comparison_it_states():
    """``where_key``: the store's ``{left, op, right, literal}`` and outcome
    names as a ``DerivedKey``. ``!=`` exchanges the two outcomes' names."""
    equal = where_key({"left": "MuscleSide", "op": "==", "right": "side", "literal": False}, {"true": "Ipsi", "false": "Contra"})
    assert equal == IPSI
    differ = where_key({"left": "MuscleSide", "op": "!=", "right": "side", "literal": False}, {"true": "Contra", "false": "Ipsi"})
    assert differ == IPSI
    one = where_key({"left": "side", "op": "==", "right": "L", "literal": True}, {"true": "Left", "false": None})
    assert one == DerivedKey("side", {EQUAL: "Left"}, compare_with="L", literal=True) and one.reads == ("side",)


def test_a_key_compared_with_a_text(caplog):
    """``side == "L"``: the second side is a text, not a column."""
    left = DerivedKey("MuscleSide", {EQUAL: "Left", DIFFER: "Right"}, compare_with="L", literal=True)
    with caplog.at_level(logging.INFO):
        keyed, notes = apply_derived_keys(_emg(), {"MuscleSide": DerivedKey(None, MUSCLE_SIDE), "Leg": left}, "EMG")
    assert notes == []
    frame = keyed.frame
    assert set(frame.loc[frame["MuscleSide"] == "L", "Leg"]) == {"Left"}
    assert set(frame.loc[frame["MuscleSide"] != "L", "Leg"]) == {"Right"}
    assert keyed.factor("Leg").levels == ["Left", "Right"]
    assert "Leg = (MuscleSide compared with 'L')" in caplog.text
    assert DerivedKey.from_dict(left.to_dict()) == left, "the text survives the wire"


@pytest.mark.parametrize(
    ("definition", "said"),
    [
        (DerivedKey(None, {EQUAL: "a", DIFFER: "b"}, compare_with="side"), "only one (side) is named"),
        (DerivedKey("side", {EQUAL: "a", DIFFER: "b"}, compare_with="side"), "compares side with itself"),
        (DerivedKey("K", {EQUAL: "a", DIFFER: "b"}, compare_with="side"), "K cannot be compared with itself"),
        (DerivedKey("MuscleSide", {"L": "a"}, compare_with="side"), "named for equal and differ only, not L"),
        (DerivedKey("MuscleSide", {EQUAL: "x", DIFFER: "x"}, compare_with="side"), "both outcomes the same name (x)"),
    ],
    ids=["one-key", "itself", "its-own-name", "other-levels", "same-label"],
)
def test_a_malformed_comparison_is_refused_with_a_note(definition, said, caplog):
    assert said in definition.problem("K")
    keys = {"MuscleSide": DerivedKey(None, MUSCLE_SIDE), "K": definition}
    with caplog.at_level(logging.WARNING):
        keyed, notes = apply_derived_keys(_emg(), keys, "EMG")
    assert not keyed.has_factor("K")
    assert keyed.has_factor("MuscleSide"), "the other keys still apply"
    assert any(said in note for note in notes), notes
    assert said in caplog.text


def test_a_well_formed_definition_has_no_problem():
    assert IPSI.problem("IpsiContra") is None
    assert DerivedKey(None, MUSCLE).problem("Muscle") is None
    assert DerivedKey("MuscleSide", {}, compare_with="side").problem("K") is None, "switched off"
    assert DerivedKey("MuscleSide", {EQUAL: "Ipsi"}, compare_with="side").problem("K") is None, "one outcome named"


# --- the owner: what it does to a table ---------------------------------------------


def test_every_row_is_named_by_whether_its_two_keys_agree(caplog):
    with caplog.at_level(logging.INFO):
        keyed, notes = apply_derived_keys(_emg(), DERIVED_KEYS, "EMG")
    assert notes == []
    frame = keyed.frame
    assert len(frame) == len(TRIALS) * len(CYCLES) * len(COLUMNS), "no row dropped"
    for row in frame.itertuples():
        assert row.IpsiContra == _expected(row.ColName, row.cycle), (row.ColName, row.cycle)
    # By hand: cycle 1 is an L cycle, so LHAM and LRF are Ipsi, RHAM and RRF Contra.
    first = frame[(frame["trial"] == "1") & (frame["cycle"] == "1")].set_index("ColName")["IpsiContra"].to_dict()
    assert first == {"LHAM": "Ipsi", "RHAM": "Contra", "LRF": "Ipsi", "RRF": "Contra"}
    # Half of the 32 rows each way.
    assert "[derived_keys] EMG: IpsiContra = (MuscleSide compared with side): 16 Ipsi, 16 Contra, 0 left out" in caplog.text
    assert "'IpsiContra': (['Ipsi', 'Contra'], 'from MuscleSide compared with side')" in caplog.text


def test_the_factor_says_what_it_was_compared_from_and_nests_innermost():
    keyed, _ = apply_derived_keys(_emg(), DERIVED_KEYS, "EMG")
    info = keyed.factor("IpsiContra")
    assert info.levels == ["Ipsi", "Contra"], "equal first: Ipsi takes the first colour"
    assert (info.derived_from, info.compared_with) == ("MuscleSide", "side")
    depths = keyed.factor_depths
    assert depths["IpsiContra"] > depths["MuscleSide"] and depths["IpsiContra"] > depths["side"]
    assert sp.model.roles.hierarchy_keys(keyed)[-1] in ("IpsiContra", "MuscleSide", "Muscle")
    described = {f["name"]: f for f in keyed.describe()["factors"]}
    assert described["IpsiContra"]["compared_with"] == "side"
    assert described["Muscle"]["compared_with"] is None


def test_the_level_order_is_equal_then_differ_whatever_the_data_holds_first():
    """Every cycle an R cycle: the first rows are LHAM (Contra), and the
    order is still Ipsi then Contra."""
    keyed, _ = apply_derived_keys(_emg(side=lambda cycle: "R"), DERIVED_KEYS, "EMG")
    assert keyed.frame["IpsiContra"].iloc[0] == "Contra"
    assert keyed.factor("IpsiContra").levels == ["Ipsi", "Contra"]


def test_the_definition_order_does_not_matter():
    """Listed BEFORE the key it compares: still applied after it."""
    keys = {"IpsiContra": IPSI, "MuscleSide": DerivedKey(None, MUSCLE_SIDE)}
    keyed, notes = apply_derived_keys(_emg(), keys, "EMG")
    assert notes == [] and keyed.has_factor("IpsiContra")
    assert set(keyed.frame["IpsiContra"]) == {"Ipsi", "Contra"}


def test_the_sides_may_be_given_either_way_round():
    swapped = {**DERIVED_KEYS, "IpsiContra": DerivedKey("side", IPSI.levels, compare_with="MuscleSide")}
    one, _ = apply_derived_keys(_emg(), DERIVED_KEYS, "EMG")
    other, _ = apply_derived_keys(_emg(), swapped, "EMG")
    assert one.frame["IpsiContra"].tolist() == other.frame["IpsiContra"].tolist()


def test_two_stored_keys_can_be_compared_as_text():
    """Nothing derived on either side: ``trial`` against ``cycle``, a number
    against text."""
    frame = pd.DataFrame({"subject": ["1"] * 4, "trial": [1, 1, 2, 2], "cycle": ["1", "2", "1", "2"], "y": [1.0, 2.0, 3.0, 4.0]})
    table = LongTable.from_frame(frame, factors=["subject", "trial", "cycle"], measures=["y"], schema_levels=["subject", "trial", "cycle"])
    keys = {"First": DerivedKey("trial", {EQUAL: "same number", DIFFER: "other"}, compare_with="cycle")}
    keyed, notes = apply_derived_keys(table, keys, "y")
    assert notes == []
    assert keyed.frame["First"].tolist() == ["same number", "other", "other", "same number"]
    depths = keyed.factor_depths
    assert depths["cycle"] < depths["First"] < depths["cycle"] + 1, "just inside the deeper side"


def test_a_row_missing_either_key_has_no_level_and_is_left_out(caplog):
    table = _emg(side=lambda cycle: None if cycle == "4" else _cycle_side(cycle))
    with caplog.at_level(logging.INFO):
        keyed, notes = apply_derived_keys(table, DERIVED_KEYS, "EMG")
    lost = len(TRIALS) * len(COLUMNS)  # cycle 4 of both trials, every column
    assert len(keyed.frame) == len(table.frame) - lost
    assert "4" not in set(keyed.frame["cycle"])
    assert notes == [f"{lost} row(s) of EMG have no MuscleSide or no side, so no IpsiContra, and are left out."]
    assert f"{lost} left out (a key missing)" in caplog.text


def test_an_outcome_given_no_name_is_left_out_with_a_note():
    """Only "equal" named: the key is a labelled form of the where= filter."""
    keys = {**DERIVED_KEYS, "IpsiContra": DerivedKey("MuscleSide", {EQUAL: "Ipsi"}, compare_with="side")}
    keyed, notes = apply_derived_keys(_emg(), keys, "EMG")
    assert set(keyed.frame["IpsiContra"]) == {"Ipsi"}
    assert len(keyed.frame) == 16
    assert keyed.factor("IpsiContra").levels == ["Ipsi"]
    assert notes == [
        "16 row(s) of EMG where MuscleSide differs from side have no IpsiContra "
        "(that outcome is not named) and are left out."
    ]
    # The same rows the filter keeps.
    full, _ = apply_derived_keys(_emg(), DERIVED_KEYS, "EMG")
    kept = full.frame[MatchKeys("MuscleSide", "side").mask(full.frame)]
    assert keyed.frame[KEYS + ["ColName"]].values.tolist() == kept[KEYS + ["ColName"]].values.tolist()


def test_a_table_with_neither_key_is_some_other_variables(caplog):
    frame = pd.DataFrame({"subject": ["1", "2"], "Mass": [70.0, 80.0]})
    table = LongTable.from_frame(frame, factors=["subject"], measures=["Mass"], schema_levels=["subject"], name="Mass")
    with caplog.at_level(logging.DEBUG):
        keyed, notes = apply_derived_keys(table, {"IpsiContra": IPSI}, "Mass")
    assert keyed is table and notes == []
    assert "Mass has neither MuscleSide nor side: IpsiContra does not apply" in caplog.text


def test_a_table_with_one_of_the_two_keys_says_which_is_missing(caplog):
    """The usual cause: the column of another variable was never joined."""
    rows = _emg().frame.drop(columns="side")
    table = LongTable.from_frame(
        rows, factors=["subject", "trial", "cycle", "ColName"], measures=["EMG"], name="EMG",
        schema_levels=KEYS, field_factors=["ColName"],
    )
    with caplog.at_level(logging.WARNING):
        keyed, notes = apply_derived_keys(table, DERIVED_KEYS, "EMG")
    assert keyed.has_factor("MuscleSide") and not keyed.has_factor("IpsiContra")
    (note,) = notes
    assert note.startswith("IpsiContra compares MuscleSide with side, and EMG has no side: IpsiContra is not used.")
    assert note in caplog.text


def test_a_name_the_table_already_has_is_refused():
    keys = {"MuscleSide": DerivedKey(None, MUSCLE_SIDE), "trial": DerivedKey("MuscleSide", IPSI.levels, compare_with="side")}
    keyed, notes = apply_derived_keys(_emg(), keys, "EMG")
    assert notes == ["trial is already a key of EMG: the derived key of that name is not used."]
    assert set(keyed.frame["trial"]) == set(TRIALS)


def test_the_comparison_is_the_filters_own():
    """One statement of "two keys agree": the key's Ipsi rows are exactly the
    rows ``where= MuscleSide = side`` keeps, and Contra the rows ``≠`` keeps."""
    keyed, _ = apply_derived_keys(_emg(), DERIVED_KEYS, "EMG")
    frame = keyed.frame
    assert (frame["IpsiContra"] == "Ipsi").tolist() == MatchKeys("MuscleSide", "side").mask(frame).tolist()
    assert (frame["IpsiContra"] == "Contra").tolist() == MatchKeys("MuscleSide", "side", equal=False).mask(frame).tolist()
    assert MatchKeys("MuscleSide", "side").same(frame).tolist() == (frame["MuscleSide"] == frame["side"]).tolist()


def test_same_and_known_say_what_the_mask_is_made_of():
    frame = pd.DataFrame({"a": ["L", "L", None, 1], "b": ["L", "R", "L", "1"]})
    pair = MatchKeys("a", "b")
    assert pair.same(frame).tolist() == [True, False, False, True], "as text: 1 is '1'"
    assert pair.known(frame).tolist() == [True, True, False, True]
    # The filter keeps a row it knows nothing about; the key gives it no level.
    assert pair.mask(frame).tolist() == [True, False, True, True]


def test_comparing_the_columns_themselves_does_not_average_them():
    """A comparison key is not read from the column NAMES, so the columns
    stay a panel each (``levels.keyed_fields``)."""
    rows = _emg().frame.assign(want=lambda f: "LHAM")
    table = LongTable.from_frame(
        rows, factors=["subject", "trial", "side", "cycle", "want", "ColName"], measures=["EMG"], name="EMG",
        schema_levels=["subject", "trial", "side", "cycle"], field_factors=["ColName"],
    )
    keys = {"Wanted": DerivedKey("ColName", {EQUAL: "yes", DIFFER: "no"}, compare_with="want")}
    keyed, notes = apply_derived_keys(table, keys, "EMG")
    assert notes == [] and set(keyed.frame["Wanted"]) == {"yes", "no"}
    assert keyed_fields(keyed) == []


# --- the user's figure --------------------------------------------------------------


def test_one_panel_per_column_each_line_coloured_ipsi_or_contra():
    """One figure per cycle, one panel per ColName, one line in each: half
    the panels Ipsi and half Contra, and which half swaps with the leg."""
    spec = _spec()
    left = _figure_of(spec, "1", "1")  # an L cycle
    assert left.color_factor == "IpsiContra"
    assert left.color_order == ["Ipsi", "Contra"]
    assert [panel.key for panel in left.panels] == [{"ColName": column} for column in PANELS]
    drawn = {str(panel.key["ColName"]): _painted(panel) for panel in left.panels}
    # By hand, cycle 1: LHAM 1 and LRF 101 are the leg's own; RHAM 11 and RRF 111 the other's.
    assert drawn == {
        "LHAM": {"Ipsi": 1.0}, "LRF": {"Ipsi": 101.0},
        "RHAM": {"Contra": 11.0}, "RRF": {"Contra": 111.0},
    }
    right = _figure_of(spec, "1", "2")  # an R cycle: the colours swap, the panels do not
    assert [panel.key for panel in right.panels] == [{"ColName": column} for column in PANELS]
    drawn = {str(panel.key["ColName"]): _painted(panel) for panel in right.panels}
    assert drawn == {
        "LHAM": {"Contra": 2.0}, "LRF": {"Contra": 102.0},
        "RHAM": {"Ipsi": 12.0}, "RRF": {"Ipsi": 112.0},
    }


def test_every_cycle_paints_the_same_level_the_same_colour():
    """The point of the key: Ipsi is one colour on an L cycle and an R one."""
    from scistackplot import render_plotly

    spec = _spec()
    table = build_layer_table(spec, table_for)
    colours: dict[str, set[str]] = {"Ipsi": set(), "Contra": set()}
    for figure in sp.resolve(spec, table):
        assert figure.color_order == ["Ipsi", "Contra"]
        for trace in render_plotly(figure)["data"]:
            if trace.get("mode") == "lines" and trace.get("hovertext"):
                level = trace["hovertext"].split("IpsiContra=")[1].split(";")[0]
                colours[level].add(trace["line"]["color"].lower())
    assert len(colours["Ipsi"]) == 1 and len(colours["Contra"]) == 1, colours
    assert colours["Ipsi"] != colours["Contra"]


def test_the_tooltip_names_the_comparison_key():
    from scistackplot import render_plotly

    figure = _figure_of(_spec(), "1", "1")
    texts = {t["hovertext"] for t in render_plotly(figure)["data"] if t.get("mode") == "lines" and t.get("hovertext")}
    assert texts == {
        "ColName=LHAM; IpsiContra=Ipsi", "ColName=LRF; IpsiContra=Ipsi",
        "ColName=RHAM; IpsiContra=Contra", "ColName=RRF; IpsiContra=Contra",
    }


def test_one_line_per_level_is_the_mean_of_its_columns_on_those_cycles():
    """Split by IpsiContra alone, one figure per trial, the two L cycles:
    Ipsi is the mean of the L columns and Contra the mean of the R columns."""
    cycles = ["1", "3"]
    spec = _spec(
        ["IpsiContra"], figure_level="trial", key_order=["subject", "trial", "IpsiContra", "side", "cycle"],
        roles={},  # no panel per column: one pair of axes
        filters=[sp.model.spec.Filter("cycle", include=cycles)],
    )
    figure = _figure_of_trial(spec, "1")
    (panel,) = figure.panels
    pairs = [(column, c) for column in COLUMNS for c in cycles]
    expected = {
        level: float(np.mean([_height(column, c) for column, c in pairs if _expected(column, c) == level]))
        for level in ("Ipsi", "Contra")
    }
    # By hand. Ipsi: LHAM 1, 3 and LRF 101, 103 -> 52. Contra: RHAM 11, 13 and
    # RRF 111, 113 -> 62. (With cycles of both legs the two means are equal
    # by the table's symmetry, which would prove nothing.)
    assert expected == {"Ipsi": 52.0, "Contra": 62.0}
    assert _painted(panel) == expected


def _figure_of_trial(spec, trial: str):
    table = build_layer_table(spec, table_for)
    assert not table.layer_notes, table.layer_notes
    return next(f for f in sp.resolve(spec, table) if str(f.figure_key.get("trial")) == trial)


def test_one_figure_per_level():
    """Moved to the front of the key order (the rail does it when the key is
    picked as the figure level): two figures."""
    spec = _spec(
        ["IpsiContra", "Muscle"], colour_by="Muscle", figure_level="IpsiContra",
        key_order=["IpsiContra", "subject", "trial", "side", "cycle"], roles={},
    )
    table = build_layer_table(spec, table_for)
    figures = sp.resolve(spec, table)
    assert [str(f.figure_key["IpsiContra"]) for f in figures] == ["Ipsi", "Contra"]
    for figure in figures:
        (panel,) = figure.panels
        assert set(_painted(panel)) == set(MUSCLES)


def test_the_rail_is_offered_the_key_like_any_other():
    spec = _spec()
    table = build_layer_table(spec, table_for)
    caps = sp.capabilities(spec, table, schema_keys=KEYS)
    (layer,) = caps["layers"]
    told = layer["group_by"]
    offered = {o["key"]: o["chosen"] for o in told["offers"]}
    # The columns are a panel each here, so they are the panels' and not a
    # choice of "One line per" (partition.split_set).
    assert offered["IpsiContra"] is True and "ColName" not in offered
    assert told["panel_keys"] == ["ColName"]
    assert offered["MuscleSide"] is False and offered["Muscle"] is False
    assert told["unpainted"] is None, "coloured by a key the marks are split by"
    assert "IpsiContra" in [e["level"] for e in caps["figure_levels"]]
    info = next(f for f in caps["factors"] if f["name"] == "IpsiContra")
    assert info["compared_with"] == "side" and info["derived_from"] == "MuscleSide"
    assert info["levels"] == ["Ipsi", "Contra"]


def test_colouring_by_the_key_without_splitting_by_it_paints_nothing_and_says_so():
    spec = _spec(["ColName"])
    table = build_layer_table(spec, table_for)
    (layer,) = sp.capabilities(spec, table, schema_keys=KEYS)["layers"]
    assert layer["group_by"]["unpainted"] == "IpsiContra"
    assert "Tick IpsiContra to colour by it." in layer["group_by"]["marks_text"]


# --- beside the where= filter -------------------------------------------------------


def test_a_filter_on_the_same_two_keys_leaves_one_level_and_says_so(caplog):
    spec = _spec(key_matches=[("MuscleSide", "side")])
    table = build_layer_table(spec, table_for)
    with caplog.at_level(logging.WARNING):
        (message,) = comparison_key_warnings(table.frame, spec)
    assert message == (
        "IpsiContra has one level here (Ipsi): the filter where= MuscleSide = side keeps only the rows "
        "where the two keys agree. Remove that filter (Figure, Filters) to see both levels of IpsiContra."
    )
    assert message in caplog.text
    assert message in key_match_warnings(table.frame, spec)
    figure = _figure_of(spec, "1", "1")
    assert message in figure.data_warnings
    drawn = {str(panel.key["ColName"]): _painted(panel) for panel in figure.panels}
    assert drawn == {"LHAM": {"Ipsi": 1.0}, "LRF": {"Ipsi": 101.0}}, "only the leg's own columns are left"


def test_the_filter_the_other_way_round_and_the_differ_filter_are_recognised():
    spec = _spec(key_matches=[("side", "MuscleSide", "ne")])
    table = build_layer_table(spec, table_for)
    (message,) = comparison_key_warnings(table.frame, spec)
    assert "IpsiContra has one level here (Contra)" in message and "where the two keys differ" in message


def test_no_warning_without_the_filter_or_for_another_pair():
    table = build_layer_table(_spec(), table_for)
    assert comparison_key_warnings(table.frame, _spec()) == []
    other = _spec(key_matches=[("Muscle", "side")])
    assert comparison_key_warnings(build_layer_table(other, table_for).frame, other) == []
    plain = _spec(derived_keys={"MuscleSide": DerivedKey(None, MUSCLE_SIDE)}, colour_by=None, group_by=["MuscleSide"],
                  key_matches=[("MuscleSide", "side")])
    assert comparison_key_warnings(build_layer_table(plain, table_for).frame, plain) == []


def _drawn(figure) -> dict:
    return {str(panel.key["ColName"]): _painted(panel) for panel in figure.panels}


@pytest.mark.parametrize("kept, sign", [("Ipsi", ()), ("Contra", ("ne",))])
def test_a_named_where_keeps_exactly_the_rows_the_unnamed_one_did(kept, sign, caplog):
    """A NAMED ``where=`` is a comparison key plus a filter on its level
    (plan-named-where-filters). The user's case: a panel per column, only
    the Ipsi rows, so an L muscle's panel shows L cycles only.

    Cycle 1 is an L cycle: Ipsi keeps LHAM and LRF, Contra keeps RHAM and RRF.
    Cycle 2 is an R cycle: the other way round."""
    named = _spec(filters=[sp.model.spec.Filter("IpsiContra", include=[kept])])
    unnamed = _spec(key_matches=[("MuscleSide", "side", *sign)])
    for cycle, left in (("1", True), ("2", False)):
        with caplog.at_level(logging.DEBUG):
            by_name = _figure_of(named, "1", cycle)
        assert _drawn(by_name) == _drawn(_figure_of(unnamed, "1", cycle))
        own_leg = (kept == "Ipsi") == left
        assert set(_drawn(by_name)) == ({"LHAM", "LRF"} if own_leg else {"RHAM", "RRF"}), (kept, cycle)
        # The caption names the filter by the key's name.
        said = {row["key"]: row["value"] for row in by_name.caption}
        assert said["Only where"] == f"IpsiContra = {kept}"
    assert f"[where] only where: ['IpsiContra = {kept}']" in caplog.text


def test_the_caption_says_a_filter_on_a_comparison_key_only():
    """A filter on any other key is not a ``where=``; both kinds are listed
    together, the unnamed pair first."""
    plain = _spec(filters=[sp.model.spec.Filter("Muscle", include=["HAM"])])
    assert "Only where" not in {row["key"] for row in _figure_of(plain, "1", "1").caption}
    both = _spec(
        filters=[sp.model.spec.Filter("IpsiContra", include=["Ipsi"])], key_matches=[("Muscle", "Muscle")],
    )
    assert sp.reduce.reduction.only_where(both) == ["Muscle = Muscle", "IpsiContra = Ipsi"]
    assert sp.reduce.reduction.only_where(_spec()) == []


# --- a layer's own filter (plan-named-where-filters, stage 2) ------------------------


def _two_layers(where) -> PlotSpec:
    """The same variable twice: "All" draws every row, "Own leg" has its own filter."""
    def layer(name, **fields):
        return Layer(name, PlotKind.LINE, {"value": Slot("EMG")}, group_by=["ColName"], **fields)

    return PlotSpec(
        layers=[layer("All"), layer("Own leg", where=where, panel="All")],
        derived_keys=DERIVED_KEYS, figure_level="cycle", roles={"ColName": sp.Role.FACET},
    )


def _layers_drawn(figure) -> dict[str, list[str]]:
    """``{panel: the layers with a line in it}`` (a line's series is its layer here)."""
    return {
        str(panel.key["ColName"]): sorted({str(name) for name in panel.frame["__series"]})
        for panel in figure.panels
    }


def test_a_layers_own_filter_leaves_the_other_layers_rows_alone(caplog):
    """"Own leg" keeps the Ipsi rows; "All" keeps every row. Cycle 1 is an L
    cycle, so the L muscles' panels hold both layers and the R muscles' only
    "All". Cycle 2 (an R cycle) is the other way round."""
    spec = _two_layers([sp.model.spec.Filter("IpsiContra", include=["Ipsi"])])
    with caplog.at_level(logging.DEBUG):
        first = _figure_of(spec, "1", "1")
    assert _layers_drawn(first) == {
        "LHAM": ["All", "Own leg"], "LRF": ["All", "Own leg"], "RHAM": ["All"], "RRF": ["All"],
    }
    assert _layers_drawn(_figure_of(spec, "1", "2")) == {
        "LHAM": ["All"], "LRF": ["All"], "RHAM": ["All", "Own leg"], "RRF": ["All", "Own leg"],
    }
    assert "[compile] layer Own leg: its own filter on 'IpsiContra'" in caplog.text
    said = {row["key"]: row["value"] for row in first.caption}
    assert said["Only where"] == "Own leg: IpsiContra = Ipsi", "the caption says which layer"
    # Nothing filtered: both layers everywhere.
    assert set(map(tuple, _layers_drawn(_figure_of(_two_layers([]), "1", "1")).values())) == {("All", "Own leg")}


def test_a_lone_layers_own_filter_is_the_figures_filter():
    by_layer = _spec()
    by_layer = sp.PlotSpec.from_dict({
        **by_layer.to_dict(),
        "layers": [{**by_layer.to_dict()["layers"][0], "where": [{"column": "IpsiContra", "include": ["Contra"]}]}],
    })
    assert by_layer.layers[0].where == [sp.model.spec.Filter("IpsiContra", include=["Contra"])], "it survives the wire"
    assert "where" not in _spec().to_dict()["layers"][0], "written only when set"
    by_figure = _spec(filters=[sp.model.spec.Filter("IpsiContra", include=["Contra"])])
    assert _drawn(_figure_of(by_layer, "1", "1")) == _drawn(_figure_of(by_figure, "1", "1"))
    assert set(_drawn(_figure_of(by_layer, "1", "1"))) == {"RHAM", "RRF"}


def test_the_key_can_be_filtered_like_any_key():
    """Figure > Filters on the key itself: only the Ipsi rows."""
    spec = _spec(filters=[sp.model.spec.Filter("IpsiContra", include=["Ipsi"])])
    figure = _figure_of(spec, "1", "1")
    assert {str(panel.key["ColName"]) for panel in figure.panels} == {"LHAM", "LRF"}
