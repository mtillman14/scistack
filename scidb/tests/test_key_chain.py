"""A scoped key order is its planning group's chain: the keys that group uses
(scidb.store.key_orders.chain_for; plan-tab-scope-and-conditional-keys.md
stage 3).

The case: one dataset, ``task`` in {6MWT, 10MWT} uses trial and cycle,
``task = ROM`` uses group, joint and movement.
"""

import numpy as np
import pytest
import scifor as _scifor

import scidb
from scidb import BaseVariable, configure_database
from scidb.run.schema_level import level_choices
from scidb.store import key_orders

KEYS = ["subject", "session", "task", "trial", "cycle", "group", "joint", "movement"]
WALK = ["subject", "session", "task", "trial", "cycle"]
ROM = ["subject", "session", "task", "group", "joint", "movement"]


class Walk(BaseVariable):
    pass


class Rom(BaseVariable):
    pass


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    database = configure_database(tmp_path / "chain.duckdb", KEYS)
    yield database
    database.close()
    _scifor.set_schema([])


def test_a_scope_can_hold_several_values_of_a_key(db):
    scidb.set_key_order("walking", WALK, scope={"task": ["6MWT", "10MWT"]}, db=db)
    scidb.set_key_order("rom", ROM, scope={"task": "ROM"}, db=db)
    stored = {o["name"]: o["scope"] for o in scidb.key_orders(db)}
    assert stored["walking"] == {"task": ["6MWT", "10MWT"]}
    assert stored["rom"] == {"task": "ROM"}, "one value is stored as before"
    assert scidb.key_order_for({"subject": "s1", "task": "10MWT"}, db=db)[:5] == WALK
    assert scidb.key_order_for({"subject": "s1", "task": "6MWT"}, db=db)[:5] == WALK
    assert scidb.key_order_for({"subject": "s1", "task": "ROM"}, db=db)[:6] == ROM
    assert scidb.key_order_for({"subject": "s1", "task": "other"}, db=db) == KEYS


def test_the_chain_of_a_scope_is_its_scoped_orders_keys(db, caplog):
    scidb.set_key_order("walking", WALK, scope={"task": ["6MWT", "10MWT"]}, db=db)
    scidb.set_key_order("rom", ROM, scope={"task": "ROM"}, db=db)
    with caplog.at_level("DEBUG"):
        assert key_orders.chain_for({"task": ["ROM"]}, db) == ROM
    assert "[key_orders] chain_for({'task': ['ROM']})" in caplog.text
    assert key_orders.chain_for({"task": ["6MWT"]}, db) == WALK
    assert key_orders.chain_for({"task": ["6MWT", "10MWT"]}, db) == WALK
    both = key_orders.chain_for({"task": ["6MWT", "ROM"]}, db)
    assert both is None, "no single order covers both tasks and no record exists: every key is in play"


def test_with_no_order_and_no_record_nothing_is_said(db):
    assert key_orders.chain_for({"task": ["ROM"]}, db) is None
    assert key_orders.chain_for({}, db) is None


def test_records_complete_the_chain_because_the_data_is_the_truth(db):
    # The stored order lists only what the file path names; the data names a key more.
    scidb.set_key_order("rom", ["subject", "session", "task", "group"], scope={"task": "ROM"}, db=db)
    Rom.save(np.array([1.0]), subject="s1", session="E01", task="ROM", group="1", joint="Knee", db=db)
    Walk.save(np.array([1.0]), subject="s1", session="E01", task="6MWT", trial="1", cycle="1", db=db)
    assert key_orders.chain_for({"task": ["ROM"]}, db) == ["subject", "session", "task", "group", "joint"]
    # With no order at all, the records alone say (in the dataset's order).
    assert key_orders.chain_for({"task": ["6MWT"]}, db) == WALK
    assert key_orders.keys_named_within({"task": ["ROM"]}, db) == ["subject", "session", "task", "group", "joint"]


def test_values_a_scope_names_are_declared_before_any_record_holds_them(db):
    scidb.set_key_order("walking", WALK, scope={"task": ["6MWT", "10MWT"]}, db=db)
    scidb.set_key_order("rom", ROM, scope={"task": "ROM"}, db=db)
    assert key_orders.stated_values(db) == {"task": ["ROM", "6MWT", "10MWT"]}


def test_a_scoped_step_is_offered_only_its_chains_keys(db):
    scidb.set_key_order("rom", ROM, scope={"task": "ROM"}, db=db)
    tree = db.schema_tree
    levels = [["subject", "session", "task"]]
    everything = level_choices(tree, levels, ["subject", "session", "task"])
    assert {"trial", "cycle"} <= set(everything.keys), "unscoped: as before"
    chain = key_orders.chain_for({"task": ["ROM"]}, db)
    scoped = level_choices(tree, levels, ["subject", "session", "task"], chain=chain)
    assert [k for k in scoped.keys if k in ("trial", "cycle")] == []
    assert set(scoped.keys) <= set(ROM)
    # A key already ticked stays offered, so it can be unticked.
    ticked = level_choices(tree, levels, ["subject", "trial"], chain=chain)
    assert "trial" in ticked.keys
