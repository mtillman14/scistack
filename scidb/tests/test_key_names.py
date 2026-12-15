"""One name, one meaning across schema keys, derived keys and Parameters,
compared the way DuckDB compares column names (scidb.store.key_names;
.claude/plan-tab-scope-and-conditional-keys.md stage 1)."""

import duckdb
import pandas as pd
import pytest
import scifor as _scifor

from scidb import BaseVariable, configure_database
from scidb.project import entities
from scidb.store import key_names
from scidb.store.derived_keys import DerivedKeyRefused, rename_derived_key, set_derived_key
from scidb.store.schema_keys_change import SchemaKeysChangeRefused, change_schema_keys, extend_schema_keys

KEYS = ["subject", "session"]


class RomTable(BaseVariable):
    pass


@pytest.fixture
def path(tmp_path):
    _scifor.set_schema([])
    yield tmp_path / "names.duckdb"
    _scifor.set_schema([])


def _open(path, keys=KEYS):
    _scifor.set_schema([])
    return configure_database(path, keys)


@pytest.mark.parametrize(
    "a, b",
    [("Group", "group"), ("K", "k"), ("É", "é"), ("ß", "SS"), ("İ", "i"), ("joint", "joint_side")],
)
def test_same_name_is_duckdbs_own_rule(a, b):
    con = duckdb.connect()
    try:
        con.execute(f'CREATE TABLE t("{a}" INTEGER, "{b}" INTEGER)')
        duck_says_same = False
    except duckdb.Error:
        duck_says_same = True
    assert key_names.same_name(a, b) is duck_says_same


def test_a_schema_key_named_like_a_derived_key_is_refused(path, caplog):
    db = _open(path)
    set_derived_key("Joint", {"LKnee": "Knee", "RKnee": "Knee"}, db=db)
    with caplog.at_level("WARNING"), pytest.raises(SchemaKeysChangeRefused) as exc:
        extend_schema_keys(db, [*KEYS, "joint"])
    assert "'joint' is already a derived key ('Joint')" in str(exc.value)
    assert "[schema_keys_change] refused" in caplog.text
    assert db.dataset_schema_keys == KEYS, "a refusal changes nothing"
    db.close()


def test_renaming_the_derived_key_frees_the_name(path):
    db = _open(path)
    set_derived_key("joint", {"LKnee": "Knee"}, db=db)
    rename_derived_key("joint", "xsens_joint", db)
    extend_schema_keys(db, [*KEYS, "joint"])
    db = _open(path, [*KEYS, "joint"])
    assert db.dataset_schema_keys == [*KEYS, "joint"]
    db.close()


def test_a_schema_key_renamed_to_a_derived_keys_name_is_refused(path):
    db = _open(path)
    set_derived_key("cohort", {"s1": "young"}, source="subject", db=db)
    with pytest.raises(SchemaKeysChangeRefused, match="already a derived key"):
        change_schema_keys(db, ["subject", "Cohort"], renames={"session": "Cohort"})
    db.close()


def test_a_derived_key_named_like_a_schema_key_but_for_case_is_refused(path):
    db = _open(path)
    with pytest.raises(DerivedKeyRefused, match="is a schema key"):
        set_derived_key("Subject", {"a": "b"}, db=db)
    db.close()


def test_two_schema_keys_differing_only_by_case_are_refused(path):
    db = _open(path)
    with pytest.raises(SchemaKeysChangeRefused, match="differ only by case"):
        extend_schema_keys(db, [*KEYS, "Session"])
    db.close()


def _entities_file(tmp_path, text):
    file = tmp_path / "scistack_entities.toml"
    file.write_text(text, encoding="utf-8")
    return file


def test_a_parameter_named_like_a_schema_key_is_rejected(path, tmp_path, caplog):
    db = _open(path, [*KEYS, "group"])
    file = _entities_file(tmp_path, '[parameters]\nGroup = "Group"\ngroup_column = "Group"\n')
    with caplog.at_level("WARNING"):
        loaded = entities.load(file)
    assert list(loaded.parameters) == ["group_column"]
    assert [e.name for e in loaded.errors] == ["Group"]
    assert "cannot be named like the schema key 'group'" in caplog.text
    db.close()


def test_a_schema_key_named_like_a_parameter_is_refused(path, tmp_path):
    db = _open(path)
    (tmp_path / "scistack.toml").write_text('entities_file = "scistack_entities.toml"\n')
    _entities_file(tmp_path, '[parameters]\nmovement = "Movement"\n')
    assert key_names.parameter_names_at(tmp_path) == ["movement"]
    with pytest.raises(SchemaKeysChangeRefused, match="already a parameter"):
        change_schema_keys(db, [*KEYS, "Movement"], root=tmp_path)
    db.close()


def test_a_project_that_already_conflicts_opens_and_says_what_to_rename(path, tmp_path, caplog, monkeypatch):
    db = _open(path, [*KEYS, "joint"])
    set_derived_key("cohort", {"s1": "young"}, source="subject", db=db)
    # Parameters declared before the rule existed: one like a schema key, one like a derived key.
    monkeypatch.setattr(key_names, "parameter_names_at", lambda root=None: ["Joint", "Cohort"])
    key_names._WARNED.clear()
    with caplog.at_level("WARNING"):
        found = key_names.conflicts(db._duck)
    assert found == [
        "schema key 'joint' is also a parameter ('Joint'): rename the latter",
        "derived key 'cohort' is also a parameter ('Cohort'): rename the parameter",
    ]
    assert caplog.text.count("[names] ") == 2
    key_names.conflicts(db._duck)
    assert caplog.text.count("[names] ") == 2, "said once per process, not at every open"
    db.close()


def test_a_data_column_named_like_a_key_but_for_case_loads_with_both(path, caplog):
    """The Plot Studio failure of 2026-12-15: "['group', ...] not in index"."""
    db = _open(path, [*KEYS, "group"])
    frame = pd.DataFrame({"Group": ["Lower", "Upper"], "angle": [1.0, 2.0]})
    RomTable.save(frame, subject="s1", session="E01", group="1", db=db)
    with caplog.at_level("INFO"):
        long = db.record_store.long_frame("RomTable", ["Group", "angle"])
    assert list(long.columns) == ["record_id", "Group", "angle", "subject", "session", "group"]
    assert set(long["Group"]) == {"Lower", "Upper"} and set(long["group"]) == {"1"}
    assert "named like a schema key but for case: [('Group', 'group')]" in caplog.text
    db.close()


def test_a_conflict_stored_before_the_rule_is_listed_for_rename(path, monkeypatch):
    """A database from before the rule holds a derived key and a schema key of
    one name. It is listed (not `proposed`) so the dialog can offer the rename."""
    from scidb.store import key_names

    db = _open(path)
    with monkeypatch.context() as m:
        m.setattr(key_names, "name_owners", lambda *a, **k: [])  # as stored before the rule
        set_derived_key("Session", {"s1": "a"}, db=db)
    assert key_names.derived_key_conflicts(db) == [{"name": "Session", "schema_key": "session", "proposed": False}]
    assert key_names.derived_key_conflicts(db, ["Session"])[0]["proposed"] is False, "the stored key is the reason"
    rename_derived_key("Session", "visit", db)
    assert key_names.derived_key_conflicts(db) == []
    db.close()
