"""Add keys to a dataset that holds data; change keys no record names.

Plan: .claude/plan-branched-schema-keys.md, stage extend_tree. The argument:
a NULL in a key column already means "this record does not name this key", so
a NEW key changes the meaning of nothing that exists, and a key no record or run
names can change without changing any record. A used key keeps its name; since
2026-12-06 it can move (new parent, new position), because a record's key set is
the truth and the tree and order only pick defaults (plan-structure-from-data.md).
"""

from __future__ import annotations

import pytest
import scifor as _scifor

from scidb import BaseVariable, configure_database
from scidb.provenance.expectation import marks, mark_expectation
from scidb.store.database import clear_current_database
from scidb.store.emptiness import key_usage, usage_by_branch
from scidb.store.schema_keys_change import (
    SchemaKeysChangeRefused,
    change_schema_keys,
    extend_schema_keys,
)
from scidb.store.schema_tree_store import read_parents
from scifor import SchemaTree

ITEM_BRANCH = [["brand", "category", "item"]]
BOTH = [["brand", "category", "item"], ["brand", "location", "person"]]


class ExtPrice(BaseVariable):
    pass


class ExtAge(BaseVariable):
    pass


@pytest.fixture(autouse=True)
def _clean():
    _scifor.set_schema([])
    yield
    clear_current_database()
    _scifor.set_schema([])


def _open(path, declaration):
    _scifor.set_schema([])
    return configure_database(path, declaration)


def _seed(db):
    for b in ("B1", "B2"):
        for c in ("c1", "c2"):
            for i in ("i1", "i2"):
                ExtPrice.save(10.0, brand=b, category=c, item=i)


def _snapshot(db):
    """Everything an extend must leave exactly as it was."""
    duck = db._duck
    schema = duck.fetchall(
        "SELECT schema_id, brand, category, item FROM _schema ORDER BY schema_id"
    )
    records = duck.fetchall("SELECT record_id, type, schema_id FROM _record ORDER BY record_id")
    invocations = duck.fetchall("SELECT invocation_id FROM _invocation ORDER BY invocation_id")
    # The new keys add all-NULL columns to a loaded frame; the OLD columns and
    # the data must be identical.
    frame = db.load_all_as_df(ExtPrice)
    cols = [c for c in ("brand", "category", "item", "data") if c in frame.columns]
    frame = frame[cols].sort_values(cols[:3]).reset_index(drop=True)
    return schema, records, invocations, frame.astype(str).to_dict("list")


@pytest.fixture
def seeded(tmp_path):
    path = tmp_path / "t.duckdb"
    db = _open(path, ITEM_BRANCH)
    _seed(db)
    return path, db


# --- the invariant ---------------------------------------------------------


def test_adding_a_branch_changes_nothing_that_exists(seeded):
    path, db = seeded
    before = _snapshot(db)

    result = extend_schema_keys(db, BOTH, reason="add the person branch")
    assert result.added_keys == ["location", "person"]

    db = _open(path, BOTH)
    assert db.dataset_schema_keys == ["brand", "category", "item", "location", "person"]
    assert read_parents(db._duck)["person"] == "location"
    assert _snapshot(db) == before, "record ids, schema ids, invocations and loaded frames are unchanged"
    db.close()


def test_then_save_at_the_new_branch_and_load_both(seeded):
    path, db = seeded
    extend_schema_keys(db, BOTH)
    db = _open(path, BOTH)
    ExtAge.save(31.0, brand="B1", location="l1", person="p1")
    assert float(ExtAge.load(brand="B1", location="l1", person="p1").data) == 31.0
    assert float(ExtPrice.load(brand="B1", category="c1", item="i1").data) == 10.0
    db.close()


def test_a_deeper_level_can_be_added_under_a_leaf(seeded):
    path, db = seeded
    extend_schema_keys(db, [["brand", "category", "item", "size"]])
    db = _open(path, [["brand", "category", "item", "size"]])
    assert db.schema_tree.parent_of["size"] == "item"
    assert float(ExtPrice.load(brand="B1", category="c1", item="i1").data) == 10.0
    db.close()


def test_reopening_an_extended_database_with_the_old_tree_is_a_mismatch(seeded):
    from scidb import SchemaKeysMismatchError

    path, db = seeded
    extend_schema_keys(db, BOTH)
    with pytest.raises(SchemaKeysMismatchError):
        _open(path, ITEM_BRANCH)


# --- unused keys are free, used keys are fixed --------------------------------


def test_extend_then_delete_restores_the_database(seeded):
    path, db = seeded
    before = _snapshot(db)
    extend_schema_keys(db, BOTH)
    db = _open(path, BOTH)
    change_schema_keys(db, ITEM_BRANCH, reason="take the branch back")
    db = _open(path, ITEM_BRANCH)
    assert _snapshot(db) == before
    assert read_parents(db._duck) == {"brand": None, "category": "brand", "item": "category"}
    db.close()


def test_delete_is_refused_once_one_record_names_the_key(seeded):
    path, db = seeded
    extend_schema_keys(db, BOTH)
    db = _open(path, BOTH)
    ExtAge.save(31.0, brand="B1", location="l1", person="p1")
    with pytest.raises(SchemaKeysChangeRefused, match="'location' is in use"):
        change_schema_keys(db, ITEM_BRANCH)
    assert db.dataset_schema_keys == ["brand", "category", "item", "location", "person"]
    db.close()


def test_deleting_an_unused_key_can_reparent_its_child(seeded):
    """An unused key goes; the key below it takes a new parent in the same
    change (2026-12-06: parents only pick defaults, so the child is not
    orphaned, it is moved)."""
    path, db = seeded
    extend_schema_keys(db, BOTH)
    db = _open(path, BOTH)
    change_schema_keys(db, [["brand", "category", "item"], ["brand", "person"]])
    db = _open(path, [["brand", "category", "item"], ["brand", "person"]])
    assert read_parents(db._duck)["person"] == "brand"
    db.close()


def test_a_used_key_cannot_be_renamed(seeded):
    path, db = seeded
    with pytest.raises(SchemaKeysChangeRefused, match="'item' is in use"):
        change_schema_keys(db, [["brand", "category", "product"]], renames={"item": "product"})
    db.close()


# --- a used key can move: parents and order only pick defaults (2026-12-06) ----


def _ids_and_frame(db):
    """The snapshot without ``schema_level``, which a MOVE recomputes."""
    schema, records, invocations, frame = _snapshot(db)
    by_id = list(schema)
    return by_id, records, invocations, frame


def test_a_used_key_can_be_reparented(seeded):
    path, db = seeded
    before = _ids_and_frame(db)
    moved = [["brand", "category"], ["brand", "item"]]  # item under brand
    result = change_schema_keys(db, moved)
    assert not result.reordered
    db = _open(path, moved)
    assert read_parents(db._duck)["item"] == "brand"
    assert _ids_and_frame(db) == before, "nothing a record says changes"
    db.close()


def test_a_new_key_can_be_inserted_between_used_ones(seeded):
    path, db = seeded
    before = _ids_and_frame(db)
    inserted = [["brand", "category", "colour", "item"]]
    result = change_schema_keys(db, inserted)
    assert result.added_keys == ["colour"] and result.reordered
    db = _open(path, inserted)
    assert db.dataset_schema_keys == ["brand", "category", "colour", "item"]
    assert _ids_and_frame(db) == before
    # A save at an existing location finds its row: schema_level was recomputed.
    n = db._duck.fetchone("SELECT COUNT(*) FROM _schema")[0]
    ExtPrice.save(11.0, brand="B1", category="c1", item="i1")
    assert db._duck.fetchone("SELECT COUNT(*) FROM _schema")[0] == n
    ExtPrice.save(12.0, brand="B1", category="c1", colour="red", item="i1")
    assert float(ExtPrice.load(brand="B1", category="c1", colour="red", item="i1").data) == 12.0
    db.close()


def _schema_columns(db):
    return [r[0] for r in db._duck.fetchall(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_name = '_schema' ORDER BY ordinal_position")]


def test_used_keys_can_be_reordered(seeded, caplog):
    """Moving a used key writes the stored default order and rewrites NO
    table: column order means nothing since 2026-12-06 (plan-order-free-keys
    stage D), and locations are looked up by key set."""
    path, db = seeded
    before = _ids_and_frame(db)
    columns = _schema_columns(db)
    swapped = [["brand", "item", "category"]]
    with caplog.at_level("INFO"):
        result = change_schema_keys(db, swapped)
    assert result.reordered
    assert "rebuilt" not in caplog.text and "emptied" not in caplog.text
    db = _open(path, swapped)
    assert _schema_columns(db) == columns, "the columns stay where they were"
    assert db.dataset_schema_keys == ["brand", "item", "category"]
    assert _ids_and_frame(db) == before
    n = db._duck.fetchone("SELECT COUNT(*) FROM _schema")[0]
    ExtPrice.save(13.0, brand="B2", category="c2", item="i2")
    assert db._duck.fetchone("SELECT COUNT(*) FROM _schema")[0] == n, "no second row for a location"
    db.close()


def test_extend_refuses_anything_but_additions(seeded):
    path, db = seeded
    with pytest.raises(SchemaKeysChangeRefused, match="parent"):
        extend_schema_keys(db, [["brand", "category"], ["brand", "item"]])
    with pytest.raises(SchemaKeysChangeRefused, match="No new keys"):
        extend_schema_keys(db, ITEM_BRANCH)
    db.close()


def test_renaming_an_unused_key_carries_its_expectation_marks(seeded):
    path, db = seeded
    extend_schema_keys(db, BOTH)
    db = _open(path, BOTH)
    mark_expectation(db, ExtAge, True, "every site is surveyed", location="l1")
    change_schema_keys(
        db,
        [["brand", "category", "item"], ["brand", "site", "person"]],
        renames={"location": "site"},
    )
    db = _open(path, [["brand", "category", "item"], ["brand", "site", "person"]])
    assert [m.keys for m in marks(db)] == [{"site": "l1"}]
    db.close()


def test_an_unused_key_can_be_reparented(seeded):
    path, db = seeded
    extend_schema_keys(db, BOTH)
    db = _open(path, BOTH)
    moved = [["brand", "category", "item"], ["brand", "category", "location", "person"]]
    change_schema_keys(db, moved)
    db = _open(path, moved)
    assert db.schema_tree.parent_of["location"] == "category"
    db.close()


def test_a_key_with_an_intent_row_cannot_be_deleted_silently(seeded):
    path, db = seeded
    extend_schema_keys(db, BOTH)
    db = _open(path, BOTH)
    mark_expectation(db, ExtAge, True, "surveyed", location="l1")
    with pytest.raises(SchemaKeysChangeRefused, match="location"):
        change_schema_keys(db, ITEM_BRANCH)
    db.close()


# --- the usage owner -------------------------------------------------------


def test_key_usage_names_what_uses_each_key(seeded):
    path, db = seeded
    extend_schema_keys(db, BOTH)
    db = _open(path, BOTH)
    usage = key_usage(db)
    assert usage["item"].records == 8 and usage["item"].used
    assert not usage["location"].used and not usage["person"].used
    branches = {tuple(b): (used, n) for b, used, n in usage_by_branch(db)}
    assert branches[("brand", "category", "item")] == (True, 8)
    assert branches[("location", "person")][0] is False
    db.close()


def test_the_flat_tree_round_trips_as_a_tree(seeded):
    path, db = seeded
    extend_schema_keys(db, BOTH)
    db = _open(path, BOTH)
    assert db.schema_tree == SchemaTree.from_paths(BOTH)
    db.close()
