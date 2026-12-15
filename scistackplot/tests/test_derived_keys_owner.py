"""``reduce.derived_keys.apply_derived_keys``, the one owner of what a
derived key does to a table (plan-derived-keys-and-group-by-structure, A1):
keys read from a table's column names AND keys read from another key's
levels, by one rule. The figures drawn from them are in
``test_derived_keys.py``."""

from __future__ import annotations

import logging

import pandas as pd

import scistackplot as sp
from scistackplot import LongTable
from scistackplot.model.derived import DerivedKey, ProjectKey, in_use
from scistackplot.reduce.derived_keys import apply_derived_keys, derived_fields

KEYS = ["subject", "session", "trial"]
SUBJECTS, SESSIONS, TRIALS = ["s01", "s02", "s03", "s04"], ["pre", "post"], ["1", "2"]
COHORT = DerivedKey("subject", {"s01": "young", "s02": "young", "s03": "old", "s04": "old"})
PHASE = DerivedKey("session", {"pre": "baseline", "post": "after"})
MUSCLE = DerivedKey(None, {"LHAM": "HAM", "RHAM": "HAM", "LRF": "RF", "RRF": "RF"})
MUSCLE_SIDE = DerivedKey(None, {"LHAM": "L", "RHAM": "R", "LRF": "L", "RRF": "R"})


def _scalar() -> LongTable:
    rows = [
        {"subject": s, "session": e, "trial": t, "Step": float(i)}
        for i, (s, e, t) in enumerate((s, e, t) for s in SUBJECTS for e in SESSIONS for t in TRIALS)
    ]
    return LongTable.from_frame(pd.DataFrame(rows), factors=KEYS, measures=["Step"], name="Step", schema_levels=KEYS)


def _emg(columns=("LHAM", "RHAM", "LRF", "RRF")) -> LongTable:
    rows = [
        {"subject": s, "session": "pre", "trial": "1", "ColName": c, "EMG": 1.0}
        for s in SUBJECTS for c in columns
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=[*KEYS, "ColName"], measures=["EMG"], name="EMG",
        schema_levels=KEYS, field_factors=["ColName"],
    )


# --- a key read from another key's levels ------------------------------------------


def test_a_key_from_a_schema_key_is_a_factor_just_above_its_source(caplog):
    with caplog.at_level(logging.INFO):
        table, notes = apply_derived_keys(_scalar(), {"Cohort": COHORT}, "Step")
    assert notes == []
    frame = table.frame
    assert list(frame["Cohort"]) == [COHORT.levels[s] for s in frame["subject"]]
    cohort = table.factor("Cohort")
    assert cohort.levels == ["young", "old"], "the order the mapping first names them"
    assert cohort.derived_from == "subject"
    depths = table.factor_depths
    assert depths["Cohort"] < depths["subject"] < depths["session"], "a cohort holds subjects"
    assert sp.model.roles.hierarchy_keys(table) == ["Cohort", "subject", "session", "trial"]
    assert "[derived_keys] Step: {'Cohort': (['young', 'old'], 'from subject')}; 16 of 16 row(s) kept" in caplog.text
    assert derived_fields(table) == {"subject"}


def test_the_source_stays_a_key_and_nothing_is_averaged_by_defining_one():
    plain = _scalar()
    table, _ = apply_derived_keys(plain, {"Cohort": COHORT}, "Step")
    assert list(table.frame["Step"]) == list(plain.frame["Step"])


def test_a_key_from_a_middle_key_sits_between_its_neighbours():
    table, _ = apply_derived_keys(_scalar(), {"Phase": PHASE}, "Step")
    depths = table.factor_depths
    assert depths["subject"] < depths["Phase"] < depths["session"] < depths["trial"]
    assert table.factor("Phase").levels == ["baseline", "after"]


def test_two_keys_from_one_source_nest_in_the_order_given():
    age = DerivedKey("subject", {"s01": "20s", "s02": "30s", "s03": "60s", "s04": "70s"})
    table, _ = apply_derived_keys(_scalar(), {"Cohort": COHORT, "Age": age}, "Step")
    depths = table.factor_depths
    assert depths["Cohort"] < depths["Age"] < depths["subject"]


def test_a_level_with_no_derived_level_is_left_out_and_named():
    partial = DerivedKey("subject", {"s01": "young", "s03": "old"})
    table, notes = apply_derived_keys(_scalar(), {"Cohort": partial}, "Step")
    assert set(table.frame["subject"]) == {"s01", "s03"}
    assert notes == ["2 level(s) of subject have no Cohort and are left out: s02, s04."]


def test_a_key_whose_source_the_table_lacks_does_not_apply(caplog):
    """A per-subject variable has no session: Phase says nothing about it."""
    rows = [{"subject": s, "Mass": 70.0} for s in SUBJECTS]
    table = LongTable.from_frame(pd.DataFrame(rows), factors=["subject"], measures=["Mass"], name="Mass", schema_levels=["subject"])
    with caplog.at_level(logging.DEBUG):
        out, notes = apply_derived_keys(table, {"Phase": PHASE, "Cohort": COHORT}, "Mass")
    assert notes == [] and not out.has_factor("Phase") and out.has_factor("Cohort")
    assert "Mass has no session: Phase does not apply" in caplog.text


def test_a_key_naming_none_of_the_tables_levels_does_not_apply(caplog):
    other = DerivedKey("subject", {"x1": "a", "x2": "b"})
    table = _scalar()
    with caplog.at_level(logging.DEBUG):
        out, notes = apply_derived_keys(table, {"Other": other}, "Step")
    assert out is table and notes == []
    assert "Other names none of its level(s) of subject" in caplog.text


def test_a_definition_with_no_levels_is_switched_off(caplog):
    table = _scalar()
    with caplog.at_level(logging.DEBUG):
        out, notes = apply_derived_keys(table, {"Cohort": DerivedKey("subject", {})}, "Step")
    assert out is table and notes == []
    assert "Cohort has no levels (switched off)" in caplog.text


def test_a_name_that_is_already_a_key_is_refused_and_the_rest_apply():
    table, notes = apply_derived_keys(_scalar(), {"session": COHORT, "Cohort": COHORT}, "Step")
    assert notes == ["session is already a key of Step: the derived key of that name is not used."]
    assert table.has_factor("Cohort") and set(table.frame["session"]) == set(SESSIONS)


def test_no_keys_is_the_table_itself():
    table = _scalar()
    assert apply_derived_keys(table, None, "Step") == (table, [])
    assert apply_derived_keys(table, {}, "Step") == (table, [])


# --- a key read from column names ----------------------------------------------------


def test_keys_from_column_names_nest_innermost(caplog):
    with caplog.at_level(logging.INFO):
        table, notes = apply_derived_keys(_emg(), {"Muscle": MUSCLE, "MuscleSide": MUSCLE_SIDE}, "EMG")
    assert notes == []
    assert list(table.frame["Muscle"]) == [MUSCLE.levels[c] for c in table.frame["ColName"]]
    assert table.factor("Muscle").derived_from == table.factor("MuscleSide").derived_from == "ColName"
    depths = table.factor_depths
    assert depths["trial"] < depths["Muscle"] < depths["MuscleSide"]
    assert "'Muscle': (['HAM', 'RF'], 'from column names')" in caplog.text


def test_one_column_name_key_serves_every_variable_with_those_columns():
    """A project defines Muscle once. A raw and a time-normalised EMG both
    have the columns, so both get the key; a variable with other columns is
    left exactly as it is."""
    keys = {"Muscle": MUSCLE}
    raw, _ = apply_derived_keys(_emg(), keys, "EMG")
    normalised, _ = apply_derived_keys(_emg(), keys, "EMG_TimeNormalized")
    assert raw.has_factor("Muscle") and normalised.has_factor("Muscle")
    forces = _emg(columns=("Fx", "Fy", "Fz"))
    out, notes = apply_derived_keys(forces, keys, "Forces")
    assert out is forces and notes == []


def test_a_column_the_key_does_not_name_is_left_out_and_named():
    table, notes = apply_derived_keys(_emg(columns=("LHAM", "RHAM", "time")), {"Muscle": MUSCLE}, "EMG")
    assert set(table.frame["ColName"]) == {"LHAM", "RHAM"}
    assert notes == ["1 column(s) of EMG have no Muscle and are left out: time."]


def test_a_column_name_key_says_nothing_about_a_variable_with_no_columns():
    table = _scalar()
    out, notes = apply_derived_keys(table, {"Muscle": MUSCLE}, "Step")
    assert out is table and notes == []


def test_both_kinds_apply_to_one_table():
    table, notes = apply_derived_keys(_emg(), {"Cohort": COHORT, "Muscle": MUSCLE}, "EMG")
    assert notes == []
    assert sp.model.roles.hierarchy_keys(table) == ["Cohort", "subject", "session", "trial", "Muscle"]


# --- the value -----------------------------------------------------------------------


def test_a_definition_round_trips_through_a_dict():
    for key in (COHORT, MUSCLE, DerivedKey("subject", {})):
        assert DerivedKey.from_dict(key.to_dict()) == key
    assert DerivedKey.from_dict({"source": "", "levels": {1: 2}}) == DerivedKey(None, {"1": "2"})
    assert DerivedKey.from_dict(None) == DerivedKey()


def test_a_plot_has_the_project_keys_it_names_and_no_other():
    """The project owns every definition; a plot names the ones it uses
    (``PlotSpec.uses``). The plot's own copy and the merge rule are gone
    (.claude/plan-derived-keys-window.md)."""
    project = {"Cohort": ProjectKey("Cohort", derived=COHORT), "Muscle": ProjectKey("Muscle", derived=MUSCLE)}
    keys, groupings, missing = in_use(project, ["Cohort", "Gone"])
    assert keys == {"Cohort": COHORT} and groupings == [] and missing == ["Gone"]
    assert in_use(None, None) == ({}, [], []) and in_use(project, []) == ({}, [], [])
    # A key that is not named adds no column.
    table = _emg()
    assert apply_derived_keys(table, keys, "EMG")[0].has_factor("Cohort")
    assert not apply_derived_keys(table, keys, "EMG")[0].has_factor("Muscle")



# --- which of a project's keys apply to one plot (model.derived.relevance) ---------


def test_a_key_that_cannot_mean_anything_for_the_plotted_data_is_said_with_its_reason():
    """User, 2026-12-15: a plot of joint angles listed the EMG's per-muscle
    keys in "Not used". A column-name key applies when the plot has one of
    its columns; a typed or where key when what it reads applies."""
    from scistackplot.model.derived import DerivedKey, ProjectKey, relevance, where_key

    project = {
        "joint": ProjectKey("joint", derived=DerivedKey(None, {"LHIP": "HIP", "RHIP": "HIP"})),
        "muscle": ProjectKey("muscle", derived=DerivedKey(None, {"LHAM": "HAM", "RHAM": "HAM"})),
        "muscle_side": ProjectKey("muscle_side", derived=DerivedKey(None, {"LHAM": "L", "RHAM": "R"})),
        "joint_side": ProjectKey("joint_side", derived=DerivedKey(None, {"LHIP": "L", "RHIP": "R"})),
        "Cohort": ProjectKey("Cohort", derived=DerivedKey("subject", {"s01": "young"})),
        "Visit": ProjectKey("Visit", derived=DerivedKey("visit", {"1": "first"})),
        "cycle_side": ProjectKey("cycle_side", grouping=object()),
        "joint_laterality": ProjectKey(
            "joint_laterality", derived=where_key({"left": "joint_side", "op": "==", "right": "cycle_side"}, {"true": "Ipsi", "false": "Contra"})
        ),
        "muscle_laterality": ProjectKey(
            "muscle_laterality", derived=where_key({"left": "muscle_side", "op": "==", "right": "cycle_side"}, {"true": "Ipsi", "false": "Contra"})
        ),
        "LeftOnly": ProjectKey("LeftOnly", derived=where_key({"left": "joint_side", "op": "==", "right": "L", "literal": True}, {"true": "Left"})),
    }
    angles = relevance(project, {"LHIP", "RHIP", "LKNEE", "RKNEE"}, {"subject", "trial", "cycle"})
    assert {name for name, why in angles.items() if why is None} == {
        "joint", "joint_side", "Cohort", "cycle_side", "joint_laterality", "LeftOnly",
    }
    assert angles["muscle"] == "none of the columns it names is plotted"
    assert angles["muscle_laterality"] == "it is read from muscle_side: none of the columns it names is plotted"
    assert angles["Visit"] == "it is read from visit: this data has no key visit"
    # The same project beside the EMG: the other half applies.
    emg = relevance(project, {"LHAM", "RHAM"}, {"subject", "trial", "cycle"})
    assert emg["muscle"] is None and emg["muscle_laterality"] is None and emg["joint"] is not None
    # Both variables in one plot (a layer added): every column-name key applies.
    both = relevance(project, {"LHIP", "RHIP", "LHAM", "RHAM"}, {"subject", "trial", "cycle"})
    assert all(why is None for name, why in both.items() if name != "Visit")
    # Not known (no catalog read, a blank plot): nothing is ruled out.
    assert all(why is None for why in relevance(project, None, None).values())
    assert relevance({}, set(), set()) == {} and relevance(None, None, None) == {}
