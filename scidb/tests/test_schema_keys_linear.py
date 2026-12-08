"""Schema-key changes stay linear and take one path: a change is allowed only
when it removes nothing (plan-duckdb-owned-state.md D12, D15;
.claude/plan-schema-keys-one-path.md; docs/claude/changing-schema-keys.md).

Allowed: adding a key, renaming a key no record or run stores the name of
(the values in key columns follow the rename), deleting a key whose column is
NULL in every keyed table. Empty dataset or not, every change is the same
column ALTERs; derived objects (indexes, views) are dropped and re-created
from their declarations. Everything else is refused with the export / import
message, and the way out (``import_project`` with ``schema_keys`` and
``key_map``) is tested end to end.
"""

from __future__ import annotations

import dataclasses
from datetime import datetime

import numpy as np
import pytest
import scifor as _scifor

from scidb import BaseVariable, OutputSaveError, configure_database, for_each
from scidb.store import schema_keys_change as skc
from scidb.store import tables as table_registry
from scidb.store.database import clear_current_database, get_database
from scidb.store.exclusions import exclude_schema, list_exclusions
from scidb.provenance.expectation import mark_expectation, marks
from scidb.store.schema_keys_change import (
    EXPORT_IMPORT,
    SchemaKeysChangeRefused,
    change_schema_keys,
)


class LinScore(BaseVariable):
    pass


@pytest.fixture(autouse=True)
def _clean():
    _scifor.set_schema([])
    yield
    clear_current_database()
    _scifor.set_schema([])


@pytest.fixture
def path(tmp_path):
    return tmp_path / "linear.duckdb"


def _open(path, keys):
    _scifor.set_schema([])
    return configure_database(path, keys)


def _columns(db, table):
    return [r[0] for r in db._duck.fetchall(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_name = ? ORDER BY ordinal_position", [table])]


def _tables(db):
    return {r[0] for r in db._duck.fetchall(
        "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'main'")}


def _rows(db, table):
    return sorted(db._duck.fetchall(f'SELECT * FROM "{table}"'), key=repr)


def _snapshot(db):
    """What a refused change must leave exactly as it was."""
    return {
        table: (_columns(db, table), _rows(db, table))
        for table in ("_schema", "_run_outcome", "__scidb_schema_overrides", "_expectation_mark")
    } | {"keys": list(db.dataset_schema_keys)}


def _leftover_location(db, **keys):
    """A ``_schema`` row no record points at (an address a run wrote)."""
    cols = ", ".join(f'"{k}"' for k in keys)
    marks_ = ", ".join("?" for _ in keys)
    db._duck.execute(
        f"INSERT INTO _schema (schema_id, {cols}) "
        f"SELECT COALESCE(MAX(schema_id), 0) + 1, {marks_} FROM _schema",
        list(keys.values()),
    )


def _run_outcome(db, **keys):
    cols = ", ".join(f'"{k}"' for k in keys)
    marks_ = ", ".join("?" for _ in keys)
    db._duck.execute(
        f"INSERT INTO _run_outcome (function_name, {cols}, outcome, recorded_at) "
        f"VALUES ('fn', {marks_}, 'failed', ?)",
        [*keys.values(), datetime(2026, 12, 7)],
    )


# --- allowed: the change removes nothing ----------------------------------------


def test_adding_a_key_to_a_project_with_data(path, caplog):
    db = _open(path, ["subject"])
    LinScore.save(1.0, subject="S1")
    schema_before = _rows(db, "_schema")
    with caplog.at_level("INFO"):
        result = change_schema_keys(db, ["subject", "visit"], reason="test")
    assert result.added_keys == ["visit"]
    assert 'DDL: ALTER TABLE "_schema" ADD COLUMN "visit" VARCHAR' in caplog.text

    db = _open(path, ["subject", "visit"])
    assert _columns(db, "_schema") == ["schema_id", "subject", "visit"]
    assert _rows(db, "_schema") == [r + (None,) for r in schema_before], "rows kept, new key NULL"
    assert float(LinScore.load(subject="S1").data) == 1.0
    LinScore.save(2.0, subject="S1", visit="2")
    assert float(LinScore.load(subject="S1", visit="2").data) == 2.0
    db.close()


def test_renaming_an_unused_key(path, caplog):
    db = _open(path, ["subject", "visit"])
    LinScore.save(1.0, subject="S1")
    with caplog.at_level("INFO"):
        result = change_schema_keys(db, ["subject", "session"], renames={"visit": "session"})
    assert result.renames == {"visit": "session"}
    assert 'RENAME COLUMN "visit" TO "session"' in caplog.text

    db = _open(path, ["subject", "session"])
    assert _columns(db, "_schema") == ["schema_id", "subject", "session"]
    assert float(LinScore.load(subject="S1").data) == 1.0
    db.close()


def test_deleting_an_all_null_key(path, caplog):
    db = _open(path, ["subject", "visit"])
    LinScore.save(1.0, subject="S1")
    n = len(_rows(db, "_schema"))
    with caplog.at_level("INFO"):
        result = change_schema_keys(db, ["subject"])
    assert result.deleted_keys == ["visit"]
    assert 'DROP COLUMN "visit"' in caplog.text

    db = _open(path, ["subject"])
    assert _columns(db, "_schema") == ["schema_id", "subject"]
    assert len(_rows(db, "_schema")) == n, "no row removed"
    assert float(LinScore.load(subject="S1").data) == 1.0
    db.close()


# --- a rename moves values; rows never block it (D15) ----------------------------


def test_a_rename_keeps_a_leftover_locations_value_under_the_new_name(path):
    db = _open(path, ["subject", "visit"])
    LinScore.save(1.0, subject="S1")
    _leftover_location(db, subject="S2", visit="2")
    change_schema_keys(db, ["subject", "session"], renames={"visit": "session"})
    db = _open(path, ["subject", "session"])
    assert db._duck.fetchall(
        "SELECT subject, session FROM _schema WHERE session IS NOT NULL") == [("S2", "2")]
    db.close()


def _csv(tmp_path):
    from scifor import PathInput

    p = tmp_path / "t.csv"
    p.write_text("subject,visit,score\nS1,1,10\nS1,2,11\nS2,1,12\n")
    return PathInput(str(p), name="LinPath")


def _read(path):
    import pandas as pd

    return pd.read_csv(path)


def test_rename_after_a_failed_first_load_keeps_the_run_outcomes(path, tmp_path):
    """Issue #10: the first load collides, the user renames a key. The
    failure's rows name the key's VALUES; they follow the rename."""
    db = _open(path, ["subject"])
    with pytest.raises(OutputSaveError):
        for_each(_read, {"path": _csv(tmp_path)}, [LinScore])
    _run_outcome(db, subject="S1")  # whatever the failed load wrote, plus one that names it
    outcomes = db._duck.fetchall("SELECT subject FROM _run_outcome ORDER BY ALL")
    locations = db._duck.fetchall("SELECT subject FROM _schema ORDER BY ALL")
    assert ("S1",) in outcomes

    change_schema_keys(db, ["participant", "visit"], renames={"subject": "participant"})
    db = _open(path, ["participant", "visit"])
    assert db._duck.fetchall("SELECT participant FROM _run_outcome ORDER BY ALL") == outcomes
    assert db._duck.fetchall("SELECT participant FROM _schema ORDER BY ALL") == locations
    db.close()


# --- refused: a value under a deleted key, or a stored name ------------------------


def test_a_leftover_location_under_a_deleted_key_refuses_and_nothing_changes(path, caplog):
    db = _open(path, ["subject", "visit"])
    LinScore.save(1.0, subject="S1")
    _leftover_location(db, subject="S2", visit="2")
    before = _snapshot(db)

    with caplog.at_level("WARNING"), pytest.raises(SchemaKeysChangeRefused) as info:
        change_schema_keys(db, ["subject"])
    text = str(info.value)
    assert "'visit'" in text and "_schema: 1 row(s)" in text and EXPORT_IMPORT in text
    assert "_schema: 1 row(s)" in caplog.text, "the refusal is logged with the counts"
    assert _snapshot(db) == before
    db.close()


def test_a_run_outcome_under_a_deleted_key_refuses_and_nothing_changes(path):
    db = _open(path, ["subject", "visit"])
    LinScore.save(1.0, subject="S1")
    _run_outcome(db, subject="S1", visit="2")
    before = _snapshot(db)

    with pytest.raises(SchemaKeysChangeRefused) as info:
        change_schema_keys(db, ["subject"])
    assert "_run_outcome: 1 row(s)" in str(info.value) and EXPORT_IMPORT in str(info.value)
    assert _snapshot(db) == before
    db.close()


def test_a_rule_row_naming_a_deleted_key_refuses_with_the_way_out(path):
    db = _open(path, ["subject", "visit"])
    LinScore.save(1.0, subject="S1")
    exclude_schema("bad", db=db, visit="2")
    before = _snapshot(db)
    with pytest.raises(SchemaKeysChangeRefused) as info:
        change_schema_keys(db, ["subject"])
    assert "__scidb_schema_overrides: 1 row(s)" in str(info.value)
    assert EXPORT_IMPORT in str(info.value)
    assert _snapshot(db) == before
    db.close()


def test_renaming_a_key_records_use_is_refused_with_the_export_import_message(path):
    db = _open(path, ["subject"])
    LinScore.save(1.0, subject="S1")
    before = _snapshot(db)
    with pytest.raises(SchemaKeysChangeRefused) as info:
        change_schema_keys(db, ["participant"], renames={"subject": "participant"})
    assert "'subject' is in use" in str(info.value)
    assert EXPORT_IMPORT in str(info.value)
    assert _snapshot(db) == before
    db.close()


# --- one path, empty or not --------------------------------------------------------


def test_an_empty_dataset_and_one_with_history_take_the_same_path(path, tmp_path, monkeypatch):
    calls = []
    real = skc._change_in_place
    monkeypatch.setattr(
        skc, "_change_in_place", lambda *a, **k: (calls.append(1), real(*a, **k))
    )
    db = _open(path, ["subject"])
    tables_before = _tables(db)
    change_schema_keys(db, ["subject", "visit"])                     # empty

    other = tmp_path / "with_history.duckdb"
    db = _open(other, ["subject"])
    LinScore.save(1.0, subject="S1")
    change_schema_keys(db, ["subject", "visit"])                     # with history
    assert len(calls) == 2

    for p in (path, other):
        db = _open(p, ["subject", "visit"])
        assert not [t for t in _tables(db) if "__before_keys_" in t]
        db.close()
    db = _open(path, ["subject", "visit"])
    assert _tables(db) == tables_before, "no table is created or removed"
    db.close()


def test_a_fresh_project_keeps_its_rules_through_a_rename_and_an_add(path):
    db = _open(path, ["subject", "visit"])
    exclude_schema("bad", db=db, subject="S9")
    mark_expectation(db, LinScore, True, "every visit", visit="1")
    tables_before = _tables(db)

    result = change_schema_keys(
        db, ["participant", "visit", "trial"], renames={"subject": "participant"}
    )
    assert result.added_keys == ["trial"]

    db = _open(path, ["participant", "visit", "trial"])
    assert _tables(db) == tables_before
    assert _columns(db, "_schema") == ["schema_id", "participant", "visit", "trial"]
    assert list_exclusions(db=db)["participant"].tolist() == ["S9"]
    assert [m.keys for m in marks(db)] == [{"visit": "1"}]
    LinScore.save(3.0, participant="P1", visit="1", trial="t1")
    assert float(LinScore.load(participant="P1", visit="1", trial="t1").data) == 3.0
    db.close()


# --- derived objects: declared indexes are dropped and re-created ------------------


def _keys_list(keys):
    return ", ".join(f'"{k}"' for k in keys)


@pytest.fixture
def indexed_schema(monkeypatch):
    """``_schema`` declares a column index and a UNIQUE expression index (the
    kind B1 may add) through ``derived``. Restored after the test."""
    decl = table_registry._DECLS["_schema"]
    derived = (
        lambda keys: f"CREATE INDEX IF NOT EXISTS idx_test_schema_keys ON _schema ({_keys_list(keys)})",
        lambda keys: (
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_test_schema_unique ON _schema "
            f"((list_value({_keys_list(keys)})::VARCHAR))"
        ),
    )
    monkeypatch.setitem(table_registry._DECLS, "_schema", dataclasses.replace(decl, derived=derived))


def _index_sql(db):
    return dict(db._duck.fetchall(
        "SELECT index_name, sql FROM duckdb_indexes() WHERE table_name = '_schema'"))


def test_a_rename_on_a_table_with_declared_indexes_recreates_them(path, indexed_schema, caplog):
    db = _open(path, ["subject", "visit"])
    assert set(_index_sql(db)) == {"idx_test_schema_keys", "idx_test_schema_unique"}
    LinScore.save(1.0, subject="S1")

    with caplog.at_level("INFO"):
        change_schema_keys(db, ["subject", "session", "trial"], renames={"visit": "session"})
    assert 'DROP INDEX "idx_test_schema_keys"' in caplog.text
    assert "re-created indexes: 2 index statement(s)" in caplog.text

    db = _open(path, ["subject", "session", "trial"])
    sql = _index_sql(db)
    assert set(sql) == {"idx_test_schema_keys", "idx_test_schema_unique"}
    # duckdb_indexes() keeps the SQL normalised, without the quotes.
    assert all("session" in s and "trial" in s and "visit" not in s for s in sql.values()), sql
    assert float(LinScore.load(subject="S1").data) == 1.0
    db.close()


def test_deleting_a_key_on_an_indexed_table_works(path, indexed_schema):
    db = _open(path, ["subject", "visit"])
    LinScore.save(1.0, subject="S1")
    change_schema_keys(db, ["subject"])
    db = _open(path, ["subject"])
    sql = _index_sql(db)
    assert set(sql) == {"idx_test_schema_keys", "idx_test_schema_unique"}
    assert all("visit" not in s for s in sql.values()), sql
    assert float(LinScore.load(subject="S1").data) == 1.0
    db.close()


def test_a_refused_change_on_an_indexed_table_keeps_its_indexes(path, indexed_schema, caplog):
    """The indexes are dropped before the transaction (DuckDB checks DROP
    COLUMN against the committed catalog), so a refusal re-creates them under
    the old keys."""
    db = _open(path, ["subject", "visit"])
    LinScore.save(1.0, subject="S1")
    _leftover_location(db, subject="S2", visit="2")
    before = _index_sql(db)
    with caplog.at_level("INFO"), pytest.raises(SchemaKeysChangeRefused):
        change_schema_keys(db, ["subject"])
    assert "restored after the change failed" in caplog.text
    assert _index_sql(db) == before
    db.close()


# --- the registry rule for keyed tables (D15) ----------------------------------------


def test_keyed_tables_have_no_generated_columns_and_only_declared_indexes(path):
    keys = ["subject", "visit"]
    decls = table_registry.schema_keyed_tables()
    assert {d.name for d in decls} >= {"_schema", "_run_outcome", "__scidb_schema_overrides",
                                       "_expectation_mark"}
    for decl in decls:
        created = [s for s in decl.sql(keys) if s not in decl.derived_sql(keys)]
        assert not any("GENERATED" in s.upper() for s in created), decl.name

    db = _open(path, keys)
    for decl in decls:
        declared = " ".join(decl.derived_sql(keys))
        for (index,) in db._duck.fetchall(
            "SELECT index_name FROM duckdb_indexes() WHERE table_name = ?", [decl.name]
        ):
            assert index in declared, f"{decl.name}: index {index} is not from derived_sql"
    db.close()


# --- the way out: export, then import into a new project with a key map -----------


class LinRaw(BaseVariable):
    pass


def test_export_then_import_with_a_key_map_rekeys_the_project(tmp_path):
    from scidb.project.bundle import export_project, import_project
    from scidb.project.init import init_project

    root = tmp_path / "gait"
    init_project(root)
    _scifor.set_schema([])
    db = configure_database(root / "gait.duckdb", ["subject", "session"])
    LinRaw.save(np.array([1.0, 2.0]), subject="S01", session="1")
    exclude_schema("bad recording", db=db, subject="S03")

    # The in-place route is refused: the history names the key.
    with pytest.raises(SchemaKeysChangeRefused, match="Export it and import it"):
        change_schema_keys(db, ["participant", "session"], renames={"subject": "participant"})

    out = export_project(root, db, tmp_path / "out" / "gait")
    db.close()
    clear_current_database()

    target = tmp_path / "gait_rekeyed"
    report = import_project(
        out, target,
        schema_keys=["participant", "session"],
        key_map={"subject": "participant"},
    )
    assert report.schema_keys == ["participant", "session"]
    assert report.sections["schema"]["key_map"] == {"subject": "participant", "session": "session"}
    hist = report.sections["history"]
    assert hist["kept_at"], "the old history is kept as files beside the new project"

    new = get_database()
    assert new.dataset_schema_keys == ["participant", "session"]
    assert _columns(new, "_schema") == ["schema_id", "participant", "session"]
    LinRaw.save(np.array([5.0]), participant="P01", session="1")
    assert np.array_equal(np.asarray(LinRaw.load(participant="P01", session="1").data), [5.0])
    new.close()

    # The source project is untouched.
    _scifor.set_schema([])
    old = configure_database(root / "gait.duckdb", ["subject", "session"])
    assert np.array_equal(np.asarray(LinRaw.load(subject="S01", session="1").data), [1.0, 2.0])
    old.close()


# --- the append-only guard (plan-duckdb-owned-state.md §1) ---------------------------


def test_the_column_changes_pass_the_append_only_guard(path, indexed_schema, monkeypatch):
    """Every statement this module runs (ADD / RENAME / DROP of an all-NULL
    column, DROP / CREATE INDEX, the views) passes the guard, on a dataset
    with history and an indexed keyed table. The key-order and tree rows are
    written by modules not yet converted to log form (WP A5: ``key_orders``,
    ``schema_tree_store`` still empty and rewrite), so they are stubbed here;
    their own suites cover them once converted."""
    from sciduckdb.append_only import guard_enabled

    db = _open(path, ["subject", "visit"])
    LinScore.save(1.0, subject="S1")
    _leftover_location(db, subject="S2")
    _run_outcome(db, subject="S2")
    for name in ("rename_keys", "write_default"):
        monkeypatch.setattr(skc.key_orders, name, lambda *a, **k: None)
    monkeypatch.setattr(skc.schema_tree_store, "write_tree", lambda *a, **k: None)
    with guard_enabled():
        change_schema_keys(db, ["subject", "session", "trial"], renames={"visit": "session"})
    db = _open(path, ["subject", "session", "trial"])
    assert db._duck.fetchall("SELECT subject FROM _run_outcome") == [("S2",)]
    db.close()
