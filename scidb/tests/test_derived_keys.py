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
    derived_keys,
    set_derived_key,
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
    assert "[derived_keys] deleted Muscle: 4 level(s)" in caplog.text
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


# --- comparison keys: a named where= (plan-named-where-filters, stage 3) -------------

IPSI = {"equal": "Ipsi", "differ": "Contra"}
JOIN = {"variable": "SegmentedEMG", "column": "side"}


def test_a_comparison_key_is_stored_with_its_second_key_and_its_join(path):
    db = _open(path)
    stored = set_derived_key("IpsiContra", IPSI, source="MuscleSide", compare_with="side", join=JOIN, db=db)
    assert stored == {"name": "IpsiContra", "source": "MuscleSide", "levels": IPSI, "compare_with": "side", "join": JOIN}
    assert derived_key("IpsiContra", db) == stored
    # A mapping key beside it reads as it always did: no new field.
    set_derived_key("Muscle", MUSCLE, db=db)
    assert derived_key("Muscle", db) == {"name": "Muscle", "source": None, "levels": MUSCLE}
    db.close()
    # It is in the file, not in memory.
    db = _open(path)
    assert [k["name"] for k in derived_keys(db)] == ["IpsiContra", "Muscle"]
    assert derived_key("IpsiContra", db)["join"] == JOIN
    db.close()


def test_a_comparison_of_two_keys_of_the_data_joins_nothing(path):
    db = _open(path)
    stored = set_derived_key("SameTrial", {"equal": "yes"}, source="trial", compare_with="subject", db=db)
    assert stored["compare_with"] == "subject" and stored["join"] is None
    assert derived_key("SameTrial", db)["levels"] == {"equal": "yes"}, "one named outcome is enough"
    db.close()


def test_setting_it_again_replaces_both_halves_and_deleting_removes_both(path):
    db = _open(path)
    set_derived_key("IpsiContra", IPSI, source="MuscleSide", compare_with="side", join=JOIN, db=db)
    set_derived_key("IpsiContra", {"equal": "Own leg"}, source="MuscleSide", compare_with="cycle", db=db)
    assert derived_key("IpsiContra", db) == {
        "name": "IpsiContra", "source": "MuscleSide", "levels": {"equal": "Own leg"}, "compare_with": "cycle", "join": None,
    }
    # The same name as a mapping key: it is no comparison any more.
    set_derived_key("IpsiContra", SIDE, db=db)
    assert derived_key("IpsiContra", db) == {"name": "IpsiContra", "source": None, "levels": SIDE}
    set_derived_key("IpsiContra", IPSI, source="MuscleSide", compare_with="side", join=JOIN, db=db)
    assert delete_derived_key("IpsiContra", db) == 2
    assert derived_keys(db) == []
    assert db._duck.fetchall("SELECT * FROM _derived_key_comparison") == []
    db.close()


@pytest.mark.parametrize("kwargs, said", [
    ({"source": "MuscleSide", "compare_with": " "}, "needs a second key"),
    ({"source": None, "compare_with": "side"}, "has no first key"),
    ({"source": "side", "compare_with": "side"}, "with itself"),
    ({"source": "MuscleSide", "compare_with": "IpsiContra"}, "with itself"),
    ({"source": "MuscleSide", "join": JOIN}, "only a comparison key"),
    ({"source": "MuscleSide", "compare_with": "side", "join": {"column": "side"}}, "needs its variable"),
])
def test_a_comparison_key_that_says_nothing_is_refused(path, kwargs, said):
    db = _open(path)
    with pytest.raises(DerivedKeyRefused, match=said):
        set_derived_key("IpsiContra", IPSI, db=db, **kwargs)
    assert derived_keys(db) == []
    db.close()
