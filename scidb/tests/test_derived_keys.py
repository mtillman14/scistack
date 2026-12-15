"""A project's derived keys (``scidb.store.derived_keys``;
.claude/plan-derived-keys-and-group-by-structure.md, stage A2): keys whose
levels are read off another key's levels or off a table's column names,
stored once per project for plots and statistics to share."""

from __future__ import annotations

import pytest
import scifor as _scifor

from scidb import (
    DerivedKeyRefused,
    configure_database,
    delete_derived_key,
    derived_key,
    derived_key_kind,
    derived_keys,
    formula_keys,
    parse_where,
    rename_derived_key,
    set_derived_key,
    set_variable_key,
    set_where_key,
)

KEYS = ["subject", "trial"]
MUSCLE = {"LHAM": "HAM", "RHAM": "HAM", "LRF": "RF", "RRF": "RF"}
SIDE = {"LHAM": "L", "RHAM": "R", "LRF": "L", "RRF": "R"}


@pytest.fixture
def path(tmp_path):
    _scifor.set_schema([])
    yield tmp_path / "derived.duckdb"
    _scifor.set_schema([])


def _open(path):
    _scifor.set_schema([])
    return configure_database(path, KEYS)


def _log(db) -> list[tuple]:
    return db._duck.fetchall('SELECT key_name, "level", derived, removed FROM _derived_key__log ORDER BY 1, 2')


def test_a_new_database_has_none(path):
    db = _open(path)
    assert derived_keys(db) == []
    assert derived_key("Muscle", db) is None
    db.close()


def test_a_key_from_column_names_is_stored_and_read_back_in_the_order_written(path, caplog):
    db = _open(path)
    with caplog.at_level("INFO"):
        stored = set_derived_key("Muscle", MUSCLE, db=db)
    assert stored == {"name": "Muscle", "source": None, "levels": MUSCLE}
    assert derived_keys(db) == [stored]
    assert list(derived_key("Muscle", db)["levels"]) == list(MUSCLE), "the order typed is the order read"
    assert "[derived_keys] set Muscle from column names: 4 level(s) -> ['HAM', 'RF']" in caplog.text
    db.close()


def test_a_key_from_another_keys_levels_carries_its_source(path):
    db = _open(path)
    set_derived_key("Cohort", {"s01": "young", "s02": "young", "s03": "old"}, source="subject", db=db)
    set_derived_key("Muscle", MUSCLE, db=db)
    assert [(k["name"], k["source"]) for k in derived_keys(db)] == [("Cohort", "subject"), ("Muscle", None)]
    db.close()


def test_it_survives_closing_the_database(path):
    db = _open(path)
    set_derived_key("Muscle", MUSCLE, db=db)
    set_derived_key("MuscleSide", SIDE, db=db)
    db.close()
    db = _open(path)
    assert {k["name"]: k["levels"] for k in derived_keys(db)} == {"Muscle": MUSCLE, "MuscleSide": SIDE}
    db.close()


def test_setting_a_key_again_replaces_its_whole_definition(path):
    db = _open(path)
    set_derived_key("Muscle", MUSCLE, db=db)
    # RRF is dropped, LRF renamed, a new column added, the source unchanged.
    set_derived_key("Muscle", {"LHAM": "HAM", "RHAM": "HAM", "LRF": "QUAD", "LTA": "TA"}, db=db)
    assert derived_key("Muscle", db)["levels"] == {"LHAM": "HAM", "RHAM": "HAM", "LRF": "QUAD", "LTA": "TA"}
    db.close()


def test_writes_are_appended_and_an_unchanged_level_adds_no_row(path):
    db = _open(path)
    set_derived_key("Muscle", MUSCLE, db=db)
    before = len(_log(db))
    assert before == 4
    set_derived_key("Muscle", MUSCLE, db=db)
    assert len(_log(db)) == before, "nothing changed, nothing appended"
    set_derived_key("Muscle", {**MUSCLE, "RRF": "QUAD"}, db=db)
    assert len(_log(db)) == before + 1, "one changed level, one row"
    db.close()


def test_deleting_a_key_removes_every_level_and_keeps_the_log(path, caplog):
    db = _open(path)
    set_derived_key("Muscle", MUSCLE, db=db)
    set_derived_key("MuscleSide", SIDE, db=db)
    with caplog.at_level("INFO"):
        assert delete_derived_key("Muscle", db) == 4
    assert [k["name"] for k in derived_keys(db)] == ["MuscleSide"]
    assert "[derived_keys] deleted Muscle: 4 row(s)" in caplog.text
    assert sum(1 for row in _log(db) if row[0] == "Muscle" and row[3]) == 4, "tombstones, not deletions"
    assert delete_derived_key("Muscle", db) == 0, "deleting a key that is not stored is not an error"
    # A deleted key can be defined again.
    set_derived_key("Muscle", {"LHAM": "HAM"}, db=db)
    assert derived_key("Muscle", db)["levels"] == {"LHAM": "HAM"}
    db.close()


@pytest.mark.parametrize(
    "name, levels, source, reason",
    [
        ("", MUSCLE, None, "needs a name"),
        ("  ", MUSCLE, None, "needs a name"),
        ("subject", MUSCLE, None, "is a schema key"),
        ("Cohort", {"s01": "young"}, "Cohort", "cannot be derived from itself"),
        ("Cohort", {"s01": "young"}, " ", "source is a key name"),
        ("Muscle", {}, None, "needs at least one level"),
        ("Muscle", {"LHAM": ""}, None, "every level needs a derived level"),
        ("Muscle", {"": "HAM"}, None, "every level needs a derived level"),
    ],
)
def test_a_definition_that_cannot_mean_anything_is_refused(path, caplog, name, levels, source, reason):
    db = _open(path)
    with caplog.at_level("WARNING"), pytest.raises(DerivedKeyRefused, match=reason):
        set_derived_key(name, levels, source=source, db=db)
    assert "[derived_keys] refused" in caplog.text
    assert derived_keys(db) == [], "a refused definition stores nothing"
    db.close()


def test_names_and_levels_are_stored_as_trimmed_text(path):
    db = _open(path)
    stored = set_derived_key(" Trial block ", {1: "early", " 2 ": " late "}, source=" trial ", db=db)
    assert stored == {"name": "Trial block", "source": "trial", "levels": {"1": "early", "2": "late"}}
    assert derived_keys(db) == [stored]
    db.close()


# --- where keys and variable keys (.claude/plan-derived-keys-window.md) ----------------


def _with_sides(db):
    set_derived_key("MuscleSide", SIDE, db=db)
    set_variable_key("SegmentedEMG", "side", variant={"Code:load": "latest"}, db=db)


def test_the_four_kinds_are_told_apart_in_one_place(path):
    db = _open(path)
    _with_sides(db)
    set_derived_key("Cohort", {"s01": "young"}, source="subject", db=db)
    set_where_key("IpsiContra", "MuscleSide == side", true="Ipsi", false="Contra", db=db)
    assert {entry["name"]: derived_key_kind(entry) for entry in derived_keys(db)} == {
        "Cohort": "typed", "IpsiContra": "where", "MuscleSide": "columns", "side": "variable",
    }
    db.close()


def test_a_where_key_is_stored_with_its_formula_and_outcome_names(path, caplog):
    db = _open(path)
    _with_sides(db)
    with caplog.at_level("INFO"):
        stored = set_where_key("IpsiContra", "  MuscleSide==side ", true="Ipsi", false="Contra", db=db)
    assert stored == {
        "name": "IpsiContra",
        "where": {"left": "MuscleSide", "op": "==", "right": "side", "literal": False},
        "formula": "MuscleSide == side",
        "levels": {"true": "Ipsi", "false": "Contra"},
    }
    assert "[derived_keys] set IpsiContra where MuscleSide == side: true -> Ipsi, false -> Contra" in caplog.text
    db.close()
    db = _open(path)  # it is in the file, not in memory
    assert derived_key("IpsiContra", db) == stored
    db.close()


def test_outcomes_are_called_true_and_false_unless_named(path):
    db = _open(path)
    _with_sides(db)
    assert set_where_key("Same", "MuscleSide == side", db=db)["levels"] == {"true": "True", "false": "False"}
    only = set_where_key("Same", "MuscleSide == side", true="Own leg", false="", db=db)
    assert only["levels"] == {"true": "Own leg", "false": None}, "an outcome with no name is left out of a plot"
    db.close()


@pytest.mark.parametrize("formula, where, text", [
    ('side == "L"', {"left": "side", "op": "==", "right": "L", "literal": True}, 'side == "L"'),
    ("side != 'L'", {"left": "side", "op": "!=", "right": "L", "literal": True}, 'side != "L"'),
    ("trial == 3", {"left": "trial", "op": "==", "right": "3", "literal": True}, 'trial == "3"'),
    ("MuscleSide != side", {"left": "MuscleSide", "op": "!=", "right": "side", "literal": False}, "MuscleSide != side"),
])
def test_the_formula_grammar(path, formula, where, text):
    db = _open(path)
    _with_sides(db)
    stored = set_where_key("W", formula, db=db)
    assert stored["where"] == where and stored["formula"] == text
    assert parse_where(stored["formula"]) == where, "the printed formula reads back the same"
    db.close()


@pytest.mark.parametrize("formula, said", [
    ("MuscleSide = side", "is not a formula"),
    ("MuscleSide", "is not a formula"),
    ("== side", "both sides"),
    ("MuscleSide == side and trial == 1", "one comparison"),
    ("Nope == side", "'Nope' is not a key a formula can use"),
    ("side == Left", "put text in quotes"),
    ("side == side", "with itself"),
    ("W == side", "'W' is not a key a formula can use"),
])
def test_a_formula_that_cannot_be_read_is_refused_and_says_why(path, formula, said):
    db = _open(path)
    _with_sides(db)
    with pytest.raises(DerivedKeyRefused, match=said):
        set_where_key("W", formula, db=db)
    assert derived_key("W", db) is None
    db.close()


def test_a_formula_may_use_schema_keys_and_the_other_kinds_but_no_where_key(path):
    db = _open(path)
    _with_sides(db)
    set_where_key("IpsiContra", "MuscleSide == side", db=db)
    assert formula_keys(db) == ["subject", "trial", "MuscleSide", "side"]
    with pytest.raises(DerivedKeyRefused, match="'IpsiContra' is not a key a formula can use"):
        set_where_key("Again", 'IpsiContra == "True"', db=db)
    db.close()


def test_both_outcomes_need_different_names_and_one_at_least(path):
    db = _open(path)
    _with_sides(db)
    with pytest.raises(DerivedKeyRefused, match="same name"):
        set_where_key("W", "MuscleSide == side", true="X", false="X", db=db)
    with pytest.raises(DerivedKeyRefused, match="at least one"):
        set_where_key("W", "MuscleSide == side", true="", false=None, db=db)
    db.close()


def test_a_variable_key_is_named_after_its_column_or_its_variable(path, caplog):
    db = _open(path)
    with caplog.at_level("INFO"):
        side = set_variable_key("SegmentedEMG", "side", variant={"Code:load": "latest"}, db=db)
    assert side == {
        "name": "side",
        "variable": {"variable": "SegmentedEMG", "column": "side", "variant": {"Code:load": "latest"}},
    }
    assert set_variable_key("Gender", db=db)["name"] == "Gender"
    assert "[derived_keys] set side = variable SegmentedEMG.side" in caplog.text
    assert derived_key("Gender", db)["variable"] == {"variable": "Gender", "column": None, "variant": {}}
    with pytest.raises(DerivedKeyRefused, match="is a schema key"):
        set_variable_key("Demographics", "subject", db=db)
    with pytest.raises(DerivedKeyRefused, match="needs its variable"):
        set_variable_key(" ", db=db)
    db.close()


def test_one_name_is_one_key_whatever_its_kind(path):
    db = _open(path)
    _with_sides(db)
    with pytest.raises(DerivedKeyRefused, match="already a derived key of another kind \\(variable\\)"):
        set_derived_key("side", SIDE, db=db)
    with pytest.raises(DerivedKeyRefused, match="another kind \\(columns\\)"):
        set_where_key("MuscleSide", "subject == trial", db=db)
    # The two mapping kinds are one: the same name read from a key instead.
    assert set_derived_key("MuscleSide", {"s01": "L"}, source="subject", db=db)["source"] == "subject"
    db.close()


def test_a_key_a_formula_uses_cannot_be_deleted(path):
    db = _open(path)
    _with_sides(db)
    set_where_key("IpsiContra", "MuscleSide == side", db=db)
    with pytest.raises(DerivedKeyRefused, match="used by the formula of IpsiContra"):
        delete_derived_key("side", db)
    assert delete_derived_key("IpsiContra", db) == 1
    assert delete_derived_key("side", db) == 1
    assert [e["name"] for e in derived_keys(db)] == ["MuscleSide"]
    db.close()


def test_renaming_keeps_the_definition(path, caplog):
    db = _open(path)
    _with_sides(db)
    set_where_key("IpsiContra", "MuscleSide == side", true="Ipsi", false="Contra", db=db)
    with caplog.at_level("INFO"):
        renamed = rename_derived_key("IpsiContra", "Laterality", db=db)
    assert renamed["name"] == "Laterality" and renamed["formula"] == "MuscleSide == side"
    assert renamed["levels"] == {"true": "Ipsi", "false": "Contra"}
    assert derived_key("IpsiContra", db) is None
    assert "[derived_keys] renamed IpsiContra -> Laterality" in caplog.text
    set_derived_key("Muscle", MUSCLE, db=db)
    assert rename_derived_key("Muscle", "MuscleName", db=db) == {"name": "MuscleName", "source": None, "levels": MUSCLE}
    with pytest.raises(DerivedKeyRefused, match="already a derived key"):
        rename_derived_key("MuscleName", "Laterality", db=db)
    with pytest.raises(DerivedKeyRefused, match="is not a derived key"):
        rename_derived_key("Nope", "X", db=db)
    with pytest.raises(DerivedKeyRefused, match="is a schema key"):
        rename_derived_key("MuscleName", "subject", db=db)
    db.close()


def test_a_variable_key_can_be_given_a_name_of_its_own(path, caplog):
    """User, 2026-12-15: SegmentedXSENS.side made a key called ``side``,
    which said nothing about WHICH side; it could not be renamed."""
    db = _open(path)
    named = set_variable_key("SegmentedEMG", "side", variant={"Code:load": "latest"}, name=" cycle_side ", db=db)
    assert named["name"] == "cycle_side"
    assert derived_key("cycle_side", db)["variable"] == {
        "variable": "SegmentedEMG", "column": "side", "variant": {"Code:load": "latest"},
    }
    assert derived_key("side", db) is None, "one key, under the name it was given"
    assert derived_key_kind(derived_key("cycle_side", db)) == "variable"
    assert "cycle_side" in formula_keys(db)
    with pytest.raises(DerivedKeyRefused, match="is a schema key"):
        set_variable_key("SegmentedEMG", "side", name="trial", db=db)
    db.close()


def test_renaming_a_key_carries_the_formulas_that_name_it(path, caplog):
    """The variable key ``side`` is already in ``MuscleSide == side`` when
    the user wants to call it ``cycle_side``: the formula follows, on
    either side of the comparison, and the outcome names stay."""
    db = _open(path)
    _with_sides(db)
    set_where_key("IpsiContra", "MuscleSide == side", true="Ipsi", false="Contra", db=db)
    set_where_key("Flipped", "side != MuscleSide", db=db)
    set_where_key("Left", 'MuscleSide == "side"', db=db)
    with caplog.at_level("INFO"):
        renamed = rename_derived_key("side", "cycle_side", db=db)
    assert renamed == {
        "name": "cycle_side",
        "variable": {"variable": "SegmentedEMG", "column": "side", "variant": {"Code:load": "latest"}},
    }
    by_name = {e["name"]: e for e in derived_keys(db)}
    assert "side" not in by_name
    assert by_name["IpsiContra"]["formula"] == "MuscleSide == cycle_side"
    assert by_name["IpsiContra"]["levels"] == {"true": "Ipsi", "false": "Contra"}
    assert by_name["Flipped"]["formula"] == "cycle_side != MuscleSide"
    assert by_name["Left"]["formula"] == 'MuscleSide == "side"', "a quoted text is not a key"
    assert "renamed side -> cycle_side; formulas that name it follow: ['Flipped', 'IpsiContra']" in caplog.text
    # A column-name key a formula uses is renamed the same way.
    rename_derived_key("MuscleSide", "Leg", db=db)
    assert derived_key("IpsiContra", db)["formula"] == "Leg == cycle_side"
    from scidb.store.derived_keys import used_by

    assert used_by("Leg", db) == ["Flipped", "IpsiContra", "Left"]
    db.close()


def test_a_comparison_key_stored_before_where_keys_is_not_read(path):
    """Before 2026-12-14 a named where= was rows of ``_derived_key`` plus a
    row of ``_derived_key_comparison``. Nothing converts one (beta); it must
    not be taken for a typed key with levels ``equal`` / ``differ``."""
    from sciduckdb import append_log
    from scidb.store.tables import DERIVED_KEY, DERIVED_KEY_COMPARISON

    db = _open(path)
    duck = db._duck
    with duck.transaction("old comparison"):
        append_log.append(duck, DERIVED_KEY.log, [
            {"key_name": "Old", "source": "MuscleSide", "level": "equal", "derived": "Ipsi", "position": 0},
        ])
        append_log.append(duck, DERIVED_KEY_COMPARISON.log, [
            {"key_name": "Old", "compare_with": "side", "join_variable": None, "join_column": None},
        ])
    assert derived_keys(db) == []
    # The name can be taken by a key made now.
    assert set_derived_key("Old", MUSCLE, db=db)["levels"] == MUSCLE
    assert [e["name"] for e in derived_keys(db)] == ["Old"]
    db.close()
