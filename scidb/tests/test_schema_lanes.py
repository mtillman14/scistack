"""Schema key lanes: which task uses which path of keys, worked out from saved
data (scidb.store.key_orders.assign_lanes; .claude/plan-schema-lanes.md).

The user's case (2026-12-27): lane A is group / joint / movement (ROM), lane B
is group / movement. Both are drawn with no task; loading functional_bilateral
puts it on B.
"""

import json
from pathlib import Path

import pandas as pd
import pytest
import scifor as _scifor

import scidb
from scidb import BaseVariable, configure_database, for_each
from scidb.store import key_orders as ko

CASES = json.loads((Path(__file__).resolve().parents[2] / "docs/claude/lane-match-cases.json").read_text())
TOP = ["subject", "session", "task"]
KEYS = [*TOP, "trial", "cycle", "group", "joint", "movement", "minute"]
A = [*TOP, "group", "joint", "movement"]
B = [*TOP, "group", "movement"]
WALK = [*TOP, "trial", "cycle"]


class LaneRaw(BaseVariable):
    pass


class LaneOut(BaseVariable):
    pass


def read_sheet(filepath):
    return pd.read_csv(str(filepath))


def split_rows(raw):
    return raw


@pytest.fixture
def path(tmp_path):
    _scifor.set_schema([])
    yield tmp_path / "lanes.duckdb"
    _scifor.set_schema([])


@pytest.fixture
def db(path):
    database = configure_database(path, KEYS)
    yield database
    database.close()


def draw(db, **lanes):
    for name, keys in lanes.items():
        scidb.set_key_order(name, keys, scope={"task": []}, db=db)


def tasks(db) -> dict:
    return {o["name"]: o["scope"]["task"] for o in scidb.key_orders(db) if o["scope"]}


def save(db, task, **keys):
    LaneRaw.save(1.0, subject="s1", session="E01", task=task, db=db, **keys)


@pytest.mark.parametrize("case", CASES["cases"], ids=lambda c: c["name"])
def test_the_rule(case):
    names = list(CASES["lanes"])
    lanes = [[*TOP, *CASES["lanes"][n]] for n in names]
    at, why = ko.fit({*TOP, *case["saved"]}, lanes, {names.index(h) for h in case["held"]})
    assert [None if at is None else names[at], why] == case["expect"]


def test_a_waiting_lane_is_stored_and_is_not_a_preset(db):
    draw(db, b=B)
    scidb.set_key_order("my view", ["task"], db=db)
    assert {o["name"]: o["scope"] for o in scidb.key_orders(db)} == {
        "default": None, "b": {"task": []}, "my view": None,
    }
    assert scidb.key_order_for({"subject": "s1", "task": "ROM"}, db=db) == KEYS, "it matches no task"
    assert ko.chain_for({"task": ["ROM"]}, db) is None, "every key is offered while it waits"
    assert ko.stated_values(db) == {}


def test_draw_two_lanes_then_load_and_the_task_finds_its_lane(db, tmp_path, caplog):
    """The workflow asked for: draw A and B with no task, load a sheet in a tab
    scoped to functional_bilateral, and B has the task."""
    draw(db, a=A, b=B)
    (tmp_path / "s1_E01.csv").write_text("group,movement,value\nbalance,left,1.0\nbalance,right,2.0\n")
    sheet = _scifor.PathInput(str(tmp_path / "{subject}_{session}.csv"), name="sheet")
    with caplog.at_level("INFO"), scidb.within_key_scope({"task": "functional_bilateral"}):
        for_each(read_sheet, {"filepath": sheet}, [LaneOut], schema_keys=TOP, db=db)
    saved = LaneOut.load(as_df=True, db=db)
    assert sorted(saved["movement"].astype(str)) == ["left", "right"], "saved per group and movement"
    assert tasks(db) == {"a": [], "b": "functional_bilateral"}
    assert (
        "task = functional_bilateral now uses the lane subject / session / task / group / movement"
        in caplog.text
    )


def test_data_that_stops_early_waits_and_the_next_data_settles_it(db, caplog):
    draw(db, a=A, b=B)
    save(db, "ROM", group="g1")
    with caplog.at_level("INFO"):
        assert ko.assign_lanes(db) == []
    assert "task = ROM, saved per subject / session / task / group: fits 2 lanes" in caplog.text
    save(db, "ROM", group="g1", joint="knee", movement="flex")
    assert [(a["value"], a["lane"]) for a in ko.assign_lanes(db)] == [("ROM", "a")]
    assert ko.assign_lanes(db) == [], "asked again, nothing changes"


def test_tasks_share_a_lane_and_one_task_can_use_two(db):
    draw(db, walk=WALK, minute=[*TOP, "minute"])
    save(db, "6MWT", trial="1", cycle="1")
    save(db, "10MWT", trial="1", cycle="1")
    save(db, "6MWT", minute="1")
    ko.assign_lanes(db)
    assert tasks(db) == {"walk": ["10MWT", "6MWT"], "minute": "6MWT"}
    # Each row nests in the lane that has its keys.
    at = {"subject": "s1", "session": "E01", "task": "6MWT"}
    assert scidb.key_order_for({**at, "minute": "1"}, db=db)[3] == "minute"
    assert scidb.key_order_for({**at, "trial": "1", "cycle": "1"}, db=db)[3:5] == ["trial", "cycle"]


def test_a_location_whose_data_is_gone_does_not_count(db):
    """The user's database lists 6MWT at group / joint / movement with no data
    there: 6MWT must not join the ROM lane, nor be offered `joint`."""
    draw(db, a=A, walk=WALK)
    save(db, "6MWT", trial="1", cycle="1")
    db._duck.execute(
        'INSERT INTO _schema (schema_id, subject, session, task, "group", joint, movement) '
        "VALUES (9001, 's1', 'E01', '6MWT', 'g1', 'knee', 'flex')"
    )
    ko.assign_lanes(db)
    assert tasks(db) == {"a": [], "walk": "6MWT"}
    assert "joint" not in ko.keys_named_within({"task": ["6MWT"]}, db)


def test_a_run_judges_only_what_it_saved(db):
    draw(db, a=A, walk=WALK)
    save(db, "ROM", group="g1", joint="knee", movement="flex")
    assert ko.assign_lanes(db, ["LaneOut"]) == [], "LaneOut has no data"
    assert len(ko.assign_lanes(db, ["LaneRaw"])) == 1


def test_a_failure_leaves_the_runs_data_saved(db, monkeypatch, caplog):
    draw(db, a=A)
    save(db, "ROM", group="g1", joint="knee", movement="flex")

    def broken(*_a, **_k):
        raise RuntimeError("lanes broke")

    monkeypatch.setattr(ko, "assign_lanes", broken)
    for_each(split_rows, {"raw": LaneRaw}, [LaneOut], schema_keys=A, db=db)
    assert len(LaneOut.load(as_df=True, db=db)) == 1
    assert "[lanes] not matched, the saved data is unaffected: RuntimeError: lanes broke" in caplog.text


def test_no_lanes_costs_no_look_at_the_records(db, monkeypatch):
    from scidb.store import key_scope

    monkeypatch.setattr(key_scope, "live_key_sets", lambda *_a: pytest.fail("records were read"))
    save(db, "ROM", group="g1")
    assert ko.assign_lanes(db) == []


def test_the_lane_key_comes_from_the_lanes_then_the_tabs(db):
    assert ko.lane_key(db) is None
    scidb.set_key_scope("pipe_rom", {"task": "ROM"}, db=db)
    assert ko.lane_key(db) == "task"
    scidb.set_key_order("by session", KEYS, scope={"session": []}, db=db)
    assert ko.lane_key(db) == "session"


def test_a_waiting_lane_follows_a_rename_of_its_key(path):
    from scidb.store.schema_keys_change import change_schema_keys

    database = configure_database(path, KEYS)
    draw(database, b=B)
    new = ["activity" if k == "task" else k for k in KEYS]
    change_schema_keys(database, new, renames={"task": "activity"})
    database = configure_database(path, new)
    (lane,) = [o for o in scidb.key_orders(database) if o["scope"]]
    assert lane["scope"] == {"activity": []}
    assert lane["keys"] == ["activity" if k == "task" else k for k in B]
    database.close()
