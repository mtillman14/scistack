"""WP A5: scidb's bookkeeping tables are append-only (plan D1).

For each converted table, the regression pair of plan §3.3:

* the operation behaves the same from the outside;
* its ``__log`` table gained the expected rows, and the operation ran under
  the append-only guard (``sciduckdb.append_only.guard_enabled``), so any
  UPDATE / DELETE / upsert it issued would have raised.

The saves that set the scene run outside the guard: the save path is WP A6's
(``test_save_path_append_only.py``).
"""

from __future__ import annotations

import numpy as np
import pytest
from sciduckdb.append_only import guard_enabled
from scifor.schema import SchemaTree

from scidb import BaseVariable, configure_database
from scidb.project.schema_map import KeyMap, MapReport
from scidb.store import key_orders, record_exclusion, schema_tree_store, variant_pins
from scidb.store.versioned_store import VersionedStore

from conftest import DEFAULT_TEST_SCHEMA_KEYS


class A5Signal(BaseVariable):
    pass


@pytest.fixture
def db(tmp_path):
    db = configure_database(tmp_path / "a5.duckdb", DEFAULT_TEST_SCHEMA_KEYS)
    yield db
    db.close()


def _log(db, table: str) -> list[tuple]:
    """``(removed, *values)`` of every row of ``<table>__log``, in order."""
    return db._duck.fetchall(f'SELECT * EXCLUDE (seq, change_id, written_at) '
                             f'FROM "{table}__log" ORDER BY seq')


def _count(db, table: str) -> int:
    return db._duck.fetchone(f'SELECT count(*) FROM "{table}"')[0]


# ---------------------------------------------------------------------------
# _record_exclusion (db_versions.exclude_variant / include_variant)
# ---------------------------------------------------------------------------


def test_exclude_and_include_append_and_hide_the_record(db):
    rid = A5Signal.save(np.array([1.0, 2.0]), subject="1", trial="1")
    record_before = db._duck.fetchall("SELECT * FROM _record WHERE record_id = ?", [rid])

    with guard_enabled():
        assert db.exclude_variant(rid) == 1
        assert db.list_versions(A5Signal, subject="1", trial="1") == []
        assert [v["excluded"] for v in
                db.list_versions(A5Signal, include_excluded=True, subject="1", trial="1")] == [True]
        db.exclude_variant(rid)  # already excluded: no new row
        db.include_variant(rid)
        assert [v["record_id"] for v in db.list_versions(A5Signal, subject="1", trial="1")] == [rid]

    assert _log(db, "_record_exclusion") == [(rid, False), (rid, True)]
    assert _count(db, "_record_exclusion") == 0
    # _record is write-once: the row is exactly as saved.
    assert db._duck.fetchall("SELECT * FROM _record WHERE record_id = ?", [rid]) == record_before


def test_record_has_no_excluded_column(db):
    cols = {r[0] for r in db._duck.fetchall(
        "SELECT column_name FROM information_schema.columns WHERE table_name = '_record'")}
    assert "excluded" not in cols


# ---------------------------------------------------------------------------
# _variant_pin (_release)
# ---------------------------------------------------------------------------


def test_releasing_a_pin_appends_a_release_row(db):
    pin = variant_pins.VariantPin("p1", "A5Signal", {}, "because", "2026-12-07T00:00:00")
    variant_pins._append(db._duck, pin, "{}")
    with guard_enabled():
        released = variant_pins.release_pin(db, "A5Signal", "done")
    assert released.released_at is not None
    assert variant_pins.active_pins(db) == {}
    (hist,) = variant_pins.pin_history(db)
    assert (hist.pin_id, hist.release_reason) == ("p1", "done")
    rows = _log(db, "_variant_pin")
    assert len(rows) == 2
    assert rows[0][5:7] == (None, None) and rows[1][6] == "done"


# ---------------------------------------------------------------------------
# _schema_key_order (key_orders)
# ---------------------------------------------------------------------------


def _order_log_len(db) -> int:
    return len(_log(db, "_schema_key_order"))


def test_key_orders_append_only_changed_positions(db):
    start = _order_log_len(db)  # the default order, written at creation
    with guard_enabled():
        key_orders.set_key_order("mine", ["trial", "subject"], db=db)
        assert _order_log_len(db) == start + 2
        key_orders.set_key_order("mine", ["trial", "subject"], db=db)  # unchanged
        assert _order_log_len(db) == start + 2
        key_orders.set_key_order("mine", ["trial"], db=db)  # one position gone
        assert _order_log_len(db) == start + 3
        assert key_orders.key_order("mine", db=db) == ["trial", "subject"]
        key_orders.delete_key_order("mine", db=db)
    assert [o["name"] for o in key_orders.key_orders(db)] == ["default"]
    assert _order_log_len(db) == start + 4


def test_renumber_appends_only_moved_positions(db):
    key_orders.set_key_order("both", ["trial", "subject"], db=db)
    before = _order_log_len(db)
    with guard_enabled(), db._duck.transaction("test"):
        # "trial" is deleted: "subject" moves from 1 to 0, position 1 is gone.
        key_orders.write_default(db._duck, ["subject"])
    new = _log(db, "_schema_key_order")[before:]
    both = [r for r in new if r[0] == "both"]
    assert sorted((r[2], r[3], r[4]) for r in both) == [(0, "subject", False), (1, None, True)]
    assert key_orders.key_orders(db)[1]["keys"] == ["subject"]


# ---------------------------------------------------------------------------
# _schema_key_parent (schema_tree_store.write_tree): stored, log form
# ---------------------------------------------------------------------------


def test_write_tree_appends_only_changed_parents(db):
    start = len(_log(db, "_schema_key_parent"))
    tree = SchemaTree.from_parents(["subject", "trial"], {"subject": None, "trial": "subject"})
    with guard_enabled(), db._duck.transaction("test"):
        schema_tree_store.write_tree(db._duck, tree)
    assert len(_log(db, "_schema_key_parent")) == start  # same as created: nothing
    flat = SchemaTree.from_parents(["subject", "trial"], {"subject": None, "trial": None})
    with guard_enabled(), db._duck.transaction("test"):
        schema_tree_store.write_tree(db._duck, flat)
    assert len(_log(db, "_schema_key_parent")) == start + 1
    assert schema_tree_store.read_parents(db._duck) == {"subject": None, "trial": None}


# ---------------------------------------------------------------------------
# VersionedStore: versions / envelope log / label log + view
# ---------------------------------------------------------------------------


class _StoreError(ValueError):
    pass


STORE = VersionedStore(table="_a5_probe", id_column="probe_id", scope_column="variable",
                       noun="probe", tag="a5", error=_StoreError, owner="tests")


def _save(db, name, env, current=None):
    row, _ = STORE.save(db, "V", name, env, overwrite=True, current_id=current,
                        on_clash=lambda r: _StoreError("clash"))
    return row


def test_versions_stay_put_across_rename_hide_and_remap(db):
    with guard_enabled():
        first = _save(db, "Fig", {"x": "subject", "v": 1})
        pid = first[0]
        _save(db, "Fig", {"x": "subject", "v": 2}, pid)
        _save(db, "Fig", {"x": "subject", "v": 3}, pid)
        assert [r[3] for r in STORE.history(db, pid)] == [3, 2, 1]
        STORE.rename(db, pid, "Figure")
        STORE.set_hidden(db, pid, True)
        STORE.set_hidden(db, pid, False)
        rewritten = STORE.remap_in_place(db, KeyMap.renaming({"subject": "participant"}),
                                         MapReport())
    assert rewritten == 3
    hist = STORE.history(db, pid, with_envelope=True)
    assert [r[3] for r in hist] == [3, 2, 1]
    assert {r[2] for r in hist} == {"Figure"}
    # An old version opens after the key rename, with the new key.
    _row, text = STORE.load(db, pid, 1)
    assert '"participant"' in text and '"v": 1' in text
    # Logs: 3 versions, 3 + 3 envelope revisions, label once per change.
    assert _count(db, "_a5_probe_version") == 3
    assert len(_log(db, "_a5_probe_envelope")) == 6
    assert [r[2:4] for r in _log(db, "_a5_probe_label")] == [
        ("Fig", False), ("Figure", False), ("Figure", True), ("Figure", False)]


def test_two_saves_in_one_transaction_get_distinct_versions(db):
    with guard_enabled(), db._duck.transaction("two saves"):
        first = _save(db, "A", {"n": 1})
        second = _save(db, "A", {"n": 2}, first[0])
    assert (first[3], second[3]) == (1, 2)
    ids = [r[0] for r in db._duck.fetchall("SELECT version_id FROM _a5_probe_version")]
    assert len(set(ids)) == 2


def test_names_unique_per_scope_among_visible_items(db):
    first = _save(db, "Same", {"n": 1})
    with pytest.raises(_StoreError):
        STORE.save(db, "V", "Same", {"n": 2}, overwrite=False, current_id=None,
                   on_clash=lambda r: _StoreError("clash"))
    STORE.set_hidden(db, first[0], True)
    second = _save(db, "Same", {"n": 3})
    assert second[0] != first[0] and second[3] == 1


def test_dump_and_load_rows_keep_version_numbers(db, tmp_path):
    pid = _save(db, "Fig", {"v": 1})[0]
    _save(db, "Fig", {"v": 2}, pid)
    rows = STORE.dump_rows(db)
    other = configure_database(tmp_path / "other.duckdb", DEFAULT_TEST_SCHEMA_KEYS)
    try:
        with guard_enabled():
            assert STORE.load_rows(other, rows) == 2
            assert STORE.load_rows(other, rows) == 0
        assert STORE.dump_rows(other) == rows
    finally:
        other.close()


def test_writes_to_the_views_fail_loudly(db):
    _save(db, "Fig", {"v": 1})
    for view in ("_a5_probe", "_record_exclusion", "_trash", "_schema_key_order"):
        with pytest.raises(Exception):
            db._duck.execute(f'INSERT INTO "{view}" SELECT * FROM "{view}" LIMIT 0')
