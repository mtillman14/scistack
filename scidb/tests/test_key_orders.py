"""Stored schema key orders (``scidb.store.key_orders``;
.claude/plan-order-free-keys.md stage D). Since 2026-12-06 the key order is
data, not ``_schema``'s column order, and several orders can be stored: the
default, one per planning group (scoped), and named presets."""

from __future__ import annotations

import pytest
import scifor as _scifor

from scidb import (
    BaseVariable,
    KeyOrderRefused,
    configure_database,
    delete_key_order,
    key_order,
    key_order_for,
    key_orders,
    set_key_order,
)
from scidb.store.key_orders import key_orders_for
from scidb.store.schema_keys_change import change_schema_keys
from scidb.store.schema_tree_store import tree_from_db
from scidb.store.sciduck import schema_keys_from_db

KEYS = ["subject", "task", "speed", "trial"]


class KoSignal(BaseVariable):
    pass


@pytest.fixture
def path(tmp_path):
    _scifor.set_schema([])
    yield tmp_path / "orders.duckdb"
    _scifor.set_schema([])


def _open(path, keys=KEYS):
    _scifor.set_schema([])
    return configure_database(path, keys)


def _snapshot(db):
    duck = db._duck
    return (
        duck.fetchall("SELECT * FROM _schema ORDER BY schema_id"),
        duck.fetchall("SELECT record_id, schema_id FROM _record ORDER BY record_id"),
    )


def test_a_new_database_stores_its_declared_order(path):
    db = _open(path)
    assert key_order(db=db) == KEYS
    assert key_orders(db) == [{"name": "default", "scope": None, "keys": KEYS}]
    db.close()
    assert schema_keys_from_db(path) == KEYS
    assert list(tree_from_db(path).keys) == KEYS


def test_opening_with_another_order_succeeds_and_keeps_the_stored_one(path, caplog):
    _open(path).close()
    with caplog.at_level("INFO"):
        db = _open(path, ["trial", "speed", "task", "subject"])
    assert db.dataset_schema_keys == KEYS, "the stored order is the dataset's"
    assert "the stored one is used" in caplog.text
    db.close()


def test_a_reorder_rewrites_no_table(path, caplog):
    db = _open(path)
    KoSignal.save(1.0, db=db, subject="S1", task="10MWT", speed="fast", trial=1)
    KoSignal.save(2.0, db=db, subject="S1", task="6MWT", trial=1)
    before = _snapshot(db)
    with caplog.at_level("INFO"):
        result = change_schema_keys(db, ["task", "subject", "speed", "trial"])
    assert result.reordered
    # Indexes are dropped and re-created under the new order (plan D15: a key
    # change re-creates the declared indexes); no TABLE is dropped or rebuilt.
    assert "rebuilt" not in caplog.text and "DROP TABLE" not in caplog.text
    db = _open(path, ["task", "subject", "speed", "trial"])
    assert db.dataset_schema_keys == ["task", "subject", "speed", "trial"]
    assert _snapshot(db) == before, "the same rows and schema_ids"
    assert float(KoSignal.load(db=db, subject="S1", task="6MWT", trial=1).data) == 2.0
    db.close()


def test_a_scoped_order_is_its_groups_and_the_default_is_everyone_elses(path):
    db = _open(path)
    completed = set_key_order("10MWT", ["task", "speed", "subject"], scope={"task": "10MWT"}, db=db)
    assert completed == ["task", "speed", "subject", "trial"], "left-out keys follow in default order"
    assert key_order_for({"subject": "S1", "task": "10MWT"}, db) == completed
    assert key_order_for({"subject": "S1", "task": "6MWT"}, db) == KEYS
    assert key_order_for({"subject": "S1"}, db) == KEYS, "no task: the scope does not match"
    assert key_orders_for([{"task": "10MWT"}, {"task": "6MWT"}], db) == [completed, KEYS]
    db.close()


def test_the_most_specific_scope_wins(path):
    db = _open(path)
    set_key_order("by task", ["task"], scope={"task": "10MWT"}, db=db)
    set_key_order("one subject", ["trial"], scope={"task": "10MWT", "subject": "S2"}, db=db)
    assert key_order_for({"task": "10MWT", "subject": "S2"}, db)[0] == "trial"
    assert key_order_for({"task": "10MWT", "subject": "S1"}, db)[0] == "task"
    db.close()


def test_a_named_preset(path):
    db = _open(path)
    set_key_order("by trial", ["trial", "subject"], db=db)
    assert key_order("by trial", db) == ["trial", "subject", "task", "speed"]
    assert key_order_for({"task": "10MWT"}, db) == KEYS, "an unscoped preset is never automatic"
    delete_key_order("by trial", db)
    with pytest.raises(KeyOrderRefused, match="No key order named"):
        key_order("by trial", db)
    db.close()


@pytest.mark.parametrize(
    "name, keys, scope, match",
    [
        ("default", ["trial"], None, "dataset's key list"),
        ("x", ["nope"], None, "Not schema keys"),
        ("x", ["trial", "trial"], None, "listed twice"),
        ("x", ["trial"], {"nope": "1"}, "scope names keys"),
        ("", ["trial"], None, "needs a name"),
    ],
)
def test_bad_orders_are_refused(path, name, keys, scope, match):
    db = _open(path)
    with pytest.raises(KeyOrderRefused, match=match):
        set_key_order(name, keys, scope=scope, db=db)
    assert len(key_orders(db)) == 1, "nothing stored"
    db.close()


def test_deleting_the_default_is_refused(path):
    db = _open(path)
    with pytest.raises(KeyOrderRefused, match="cannot be deleted"):
        delete_key_order("default", db)
    assert key_order(db=db) == KEYS
    db.close()


def test_orders_follow_a_rename_and_lose_a_deleted_key(path):
    db = _open(path)
    set_key_order("10MWT", ["speed", "task"], scope={"task": "10MWT"}, db=db)
    set_key_order("speedy", ["speed", "trial"], db=db)
    change_schema_keys(db, ["subject", "activity", "trial"], renames={"task": "activity"})
    db = _open(path, ["subject", "activity", "trial"])
    by_name = {o["name"]: o for o in key_orders(db)}
    assert by_name["10MWT"]["scope"] == {"activity": "10MWT"}
    assert by_name["10MWT"]["keys"] == ["activity"]
    assert by_name["speedy"]["keys"] == ["trial"]
    assert key_order_for({"activity": "10MWT"}, db) == ["activity", "subject", "trial"]
    db.close()


def test_a_database_made_before_orders_opens_and_gets_its_column_order(path):
    """No ``_schema_key_order`` rows (made before 2026-12-06): the column order
    is written as the default on the first writable open."""
    db = _open(path)
    # Append-only (WP A5): "no rows" is every stored position tombstoned.
    from sciduckdb import append_log
    from scidb.store.tables import SCHEMA_KEY_ORDER

    append_log.remove(db._duck, SCHEMA_KEY_ORDER.log, db._duck.fetchdf(
        "SELECT order_name, position FROM _schema_key_order"))
    db.close()
    assert schema_keys_from_db(path) == KEYS, "column order when nothing is stored"
    db = _open(path)
    assert key_order(db=db) == KEYS
    db.close()


def test_the_data_view_serves_each_locations_order(path):
    """The data view's rows (scidb.provenance.data_view) show each planning
    group in its own order; the GUI's buildRows walks ``orders[location_orders[i]]``."""
    from scidb.provenance.data_view import data_view

    db = _open(path)
    KoSignal.save(1.0, db=db, subject="S1", task="10MWT", speed="fast", trial=1)
    KoSignal.save(2.0, db=db, subject="S1", task="6MWT", trial=1)
    set_key_order("10MWT", ["task", "speed"], scope={"task": "10MWT"}, db=db)
    view = data_view(db)
    assert view["orders"][0] == KEYS, "the default first"
    by_location = {
        loc: view["orders"][i] for loc, i in zip(view["locations"], view["location_orders"], strict=True)
    }
    ten = [o for loc, o in by_location.items() if "task=10MWT" in loc]
    six = [o for loc, o in by_location.items() if "task=6MWT" in loc]
    assert ten and all(o == ["task", "speed", "subject", "trial"] for o in ten)
    assert six and all(o == KEYS for o in six)
    db.close()
