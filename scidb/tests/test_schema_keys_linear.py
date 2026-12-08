"""Schema-key changes stay linear: a change is allowed only when it removes
nothing (plan-duckdb-owned-state.md D12, WP A8; docs/claude/changing-schema-keys.md).

Allowed: adding a key, renaming a key no row names, deleting a key whose
column is NULL in every keyed table, and the rebuild while ``_schema`` and
``_run_outcome`` are empty. Everything else is refused with the export /
import message, and the way out (``import_project`` with ``schema_keys`` and
``key_map``) is tested end to end.
"""

from __future__ import annotations

from datetime import datetime

import numpy as np
import pytest
import scifor as _scifor

from scidb import BaseVariable, configure_database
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
    assert result.added_keys == ["visit"] and not result.rebuilt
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
    assert result.renames == {"visit": "session"} and not result.rebuilt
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
    assert result.deleted_keys == ["visit"] and not result.rebuilt
    assert 'DROP COLUMN "visit"' in caplog.text

    db = _open(path, ["subject"])
    assert _columns(db, "_schema") == ["schema_id", "subject"]
    assert len(_rows(db, "_schema")) == n, "no row removed"
    assert float(LinScore.load(subject="S1").data) == 1.0
    db.close()


# --- refused: a row names the key -----------------------------------------------


def test_a_leftover_location_naming_the_key_refuses_and_nothing_changes(path, caplog):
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

    with pytest.raises(SchemaKeysChangeRefused, match="can't be renamed"):
        change_schema_keys(db, ["subject", "session"], renames={"visit": "session"})
    assert _snapshot(db) == before
    db.close()


def test_a_run_outcome_naming_the_key_refuses_and_nothing_changes(path):
    db = _open(path, ["subject", "visit"])
    LinScore.save(1.0, subject="S1")
    _run_outcome(db, subject="S1", visit="2")
    before = _snapshot(db)

    with pytest.raises(SchemaKeysChangeRefused) as info:
        change_schema_keys(db, ["subject"])
    assert "_run_outcome: 1 row(s)" in str(info.value) and EXPORT_IMPORT in str(info.value)
    with pytest.raises(SchemaKeysChangeRefused, match="_run_outcome: 1 row"):
        change_schema_keys(db, ["subject", "session"], renames={"visit": "session"})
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


# --- the rebuild: only while the history is empty --------------------------------


def test_rebuild_on_a_fresh_project_carries_the_rules_without_dropping_them(path, caplog):
    db = _open(path, ["subject", "visit"])
    exclude_schema("bad", db=db, subject="S9")
    mark_expectation(db, LinScore, True, "every visit", visit="1")
    rules_before = {t: _rows(db, t) for t in ("__scidb_schema_overrides", "_expectation_mark")}

    with caplog.at_level("INFO"):
        result = change_schema_keys(
            db, ["participant", "visit", "trial"], renames={"subject": "participant"}
        )
    assert result.rebuilt
    assert result.added_keys == ["trial"]
    assert result.rows_carried == {"__scidb_schema_overrides": 1, "_expectation_mark": 1}
    assert set(result.kept_as) == {"__scidb_schema_overrides", "_expectation_mark"}
    assert "ALTER TABLE" in caplog.text and "RENAME TO" in caplog.text

    db = _open(path, ["participant", "visit", "trial"])
    assert _columns(db, "_schema") == ["schema_id", "participant", "visit", "trial"]
    assert list_exclusions(db=db)["participant"].tolist() == ["S9"]
    assert [m.keys for m in marks(db)] == [{"visit": "1"}]
    for table, kept in result.kept_as.items():
        assert kept in _tables(db)
        assert _rows(db, kept) == rules_before[table], "the old rows are kept, unchanged"
    LinScore.save(3.0, participant="P1", visit="1", trial="t1")
    assert float(LinScore.load(participant="P1", visit="1", trial="t1").data) == 3.0
    db.close()


def test_rebuild_with_no_rules_keeps_no_old_tables(path):
    db = _open(path, ["subject"])
    tables_before = _tables(db)
    result = change_schema_keys(db, ["participant"], renames={"subject": "participant"})
    assert result.rebuilt and result.kept_as == {}
    db = _open(path, ["participant"])
    assert _tables(db) == tables_before
    db.close()


def test_rebuild_is_refused_when_history_exists_with_the_export_import_message(path):
    db = _open(path, ["subject"])
    LinScore.save(1.0, subject="S1")
    before = _snapshot(db)
    with pytest.raises(SchemaKeysChangeRefused) as info:
        change_schema_keys(db, ["participant"], renames={"subject": "participant"})
    assert "'subject' is in use" in str(info.value)
    assert EXPORT_IMPORT in str(info.value)
    assert _snapshot(db) == before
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
