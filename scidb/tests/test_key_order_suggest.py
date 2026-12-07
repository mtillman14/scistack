"""Suggested key orders from PathInput templates
(``scidb.store.key_order_suggest``; .claude/plan-suggest-key-order.md)."""

from __future__ import annotations

from scifor.schema import SchemaTree

from scidb.store.key_order_suggest import ranked_placeholders, suggest_order

KEYS = ["subject", "task", "speed", "trial", "cycle"]


# --- stage A: the pure rule ----------------------------------------------------


def test_rank_is_folder_depth_then_left_to_right():
    assert ranked_placeholders("{subject}/{session}/{task}_{trial}.csv") == [
        "subject", "session", "task", "trial",
    ]
    assert ranked_placeholders(r"C:\data\{subject}\{trial:02d}.mat") == ["subject", "trial"]
    assert ranked_placeholders("{subject}/{subject}_{trial}.csv") == ["subject", "trial"]


def test_one_template_orders_its_keys_and_unnamed_keys_go_last():
    s = suggest_order([("walk", "{trial}/{subject}.csv")], default=KEYS)
    assert s["order"] == ["trial", "subject", "task", "speed", "cycle"]
    assert s["unnamed"] == ["task", "speed", "cycle"]
    assert s["conflicts"] == []


def test_cycle_named_by_no_template_is_last_even_when_declared_early():
    keys = ["cycle", "subject", "trial"]
    s = suggest_order([("t", "{subject}/{trial}.ext")], default=keys)
    assert s["order"] == ["subject", "trial", "cycle"]


def test_an_unnamed_planning_key_goes_first():
    s = suggest_order([("t", "{subject}/{trial}.csv")], default=KEYS, planning=["task"])
    assert s["order"][0] == "task"
    assert s["top"] == ["task"]
    assert s["order"][-2:] == ["speed", "cycle"]


def test_a_named_planning_key_keeps_its_template_place():
    s = suggest_order([("t", "{subject}/{task}/{trial}.csv")], default=KEYS, planning=["task"])
    assert s["order"][:3] == ["subject", "task", "trial"]


def test_disagreeing_templates_are_a_conflict_and_keep_the_default_order():
    s = suggest_order(
        [("new", "{subject}/{trial}/{speed}.csv"), ("old", "{subject}/{speed}/{trial}.csv")],
        default=KEYS,
    )
    (c,) = s["conflicts"]
    assert (c["a"], c["b"], c["kind"]) == ("speed", "trial", "templates")
    assert c["a_first"] == ["old"] and c["b_first"] == ["new"]
    assert s["order"].index("speed") < s["order"].index("trial"), "the default order between them"
    assert s["order"][0] == "subject", "the pairs both agree on still count"


def test_the_default_respects_the_tree_and_reports_a_template_against_it():
    tree = SchemaTree.linear(["subject", "task", "trial"])
    s = suggest_order(
        [("flipped", "{task}/{subject}/{trial}.csv")],
        default=list(tree.keys),
        parent_of=tree.parent_of,
    )
    assert any(c["kind"] == "tree" and (c["a"], c["b"]) == ("subject", "task") for c in s["conflicts"])
    SchemaTree.from_parents(s["order"], tree.parent_of)  # does not raise
    assert s["order"] == ["subject", "task", "trial"]


def test_an_untemplated_parent_still_comes_before_its_child_in_the_default():
    tree = SchemaTree.linear(["subject", "session", "trial"])
    s = suggest_order([("t", "{subject}/{trial}.csv")], default=list(tree.keys), parent_of=tree.parent_of)
    SchemaTree.from_parents(s["order"], tree.parent_of)
    assert s["order"] == ["subject", "session", "trial"]


def test_a_scoped_suggestion_puts_its_scope_first_and_ignores_the_tree():
    tree = SchemaTree.linear(["subject", "task", "speed", "trial"])
    s = suggest_order(
        [("10MWT", "{task}/{speed}/{subject}/{trial}.csv")],
        default=list(tree.keys),
        parent_of=tree.parent_of,
        planning=["task"],
        scope={"task": "10MWT"},
    )
    assert s["order"] == ["task", "speed", "subject", "trial"]
    assert not any(c["kind"] == "tree" for c in s["conflicts"])


def test_unknown_placeholders_are_reported_not_placed():
    s = suggest_order([("t", "{subject}/{side}_{trial}.csv")], default=KEYS)
    assert s["unknown_placeholders"] == {"t": ["side"]}
    assert "side" not in s["order"]
    assert s["order"][:2] == ["subject", "trial"]


def test_no_templates_is_the_default_order():
    s = suggest_order([], default=KEYS)
    assert s["order"] == KEYS and s["sources"] == []


# --- stage B: the templates and groups a database has ----------------------------

import pytest  # noqa: E402
import scifor as _scifor  # noqa: E402
from scifor import PathInput  # noqa: E402

from scidb import BaseVariable, configure_database, for_each  # noqa: E402
from scidb.store.key_order_suggest import suggest_key_orders  # noqa: E402
from scidb.store.key_roles import set_key_role  # noqa: E402

DB_KEYS = ["subject", "task", "speed", "trial"]


class KosLoaded(BaseVariable):
    pass


def kos_read(path):
    with open(path) as handle:
        return float(len(handle.read()))


@pytest.fixture
def walks(tmp_path):
    """10MWT files nest by speed; 6MWT files don't. ``task`` is a planning key."""
    _scifor.set_schema([])
    db = configure_database(tmp_path / "walks.duckdb", DB_KEYS)
    set_key_role(db, "task", "planning")
    for task, rel in (("10MWT", "S1/fast/1.txt"), ("6MWT", "S1/1.txt")):
        f = tmp_path / task / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text("x")
    ten = PathInput("{subject}/{speed}/{trial}.txt", root_folder=str(tmp_path / "10MWT"), name="TenMWT")
    six = PathInput("{subject}/{trial}.txt", root_folder=str(tmp_path / "6MWT"), name="SixMWT")
    for_each(kos_read, {"path": ten}, [KosLoaded], subject=["S1"], task=["10MWT"], speed=["fast"], trial=["1"])
    for_each(kos_read, {"path": six}, [KosLoaded], subject=["S1"], task=["6MWT"], trial=["1"])
    yield db
    db.close()
    _scifor.set_schema([])


def test_each_planning_group_gets_its_own_templates(walks):
    s = suggest_key_orders(walks)
    by_name = {g["name"]: g for g in s["groups"]}
    assert set(by_name) == {"task=10MWT", "task=6MWT"}
    assert by_name["task=10MWT"]["suggestion"]["order"] == ["task", "subject", "speed", "trial"]
    assert by_name["task=6MWT"]["suggestion"]["order"] == ["task", "subject", "trial", "speed"]
    assert by_name["task=10MWT"]["suggestion"]["sources"] == ["TenMWT"]
    assert by_name["task=6MWT"]["stored"] is None
    # The default hears both templates (they agree). task would lead as an
    # unnamed planning key, but the linear tree puts subject above it and the
    # default is held to the tree; the scoped orders are not.
    assert s["default"]["order"] == ["subject", "task", "speed", "trial"]
    assert s["default"]["conflicts"] == []
    assert not any(g["same_as_default"] for g in s["groups"])


def test_a_declared_pathinput_no_run_recorded_counts_toward_the_default_only(walks):
    s = suggest_key_orders(walks, {"Planned": ["{trial}/{subject}.txt"]})
    assert s["declared_only"] == ["Planned"]
    assert "Planned" in s["default"]["sources"]
    assert all("Planned" not in g["suggestion"]["sources"] for g in s["groups"])
    (c,) = s["default"]["conflicts"]
    assert {c["a"], c["b"]} == {"subject", "trial"}


def test_a_group_reports_its_stored_order(walks):
    from scidb.store.key_orders import set_key_order

    set_key_order("task=6MWT", ["trial", "subject"], scope={"task": "6MWT"}, db=walks)
    by_name = {g["name"]: g for g in suggest_key_orders(walks)["groups"]}
    assert by_name["task=6MWT"]["stored"] == ["trial", "subject", "task", "speed"]


# --- stage C: applying ---------------------------------------------------------------

from scidb.store.key_order_suggest import apply_key_order_suggestion  # noqa: E402
from scidb.store.key_orders import KeyOrderRefused, key_order_for, key_orders  # noqa: E402


def _schema_rows(db):
    return db._duck.fetchall("SELECT * FROM _schema ORDER BY schema_id")


def test_applying_groups_stores_auto_named_scoped_orders(walks):
    s = suggest_key_orders(walks)
    picks = [{"scope": g["scope"], "keys": g["suggestion"]["order"]} for g in s["groups"]]
    result = apply_key_order_suggestion(walks, groups=picks)
    assert sorted(result["groups"]) == ["task=10MWT", "task=6MWT"] and not result["closed"]
    assert key_order_for({"task": "6MWT", "subject": "S1"}, walks) == ["task", "subject", "trial", "speed"]
    # Applying again replaces them; an order the user named is untouched.
    from scidb.store.key_orders import set_key_order

    set_key_order("mine", ["trial"], db=walks)
    apply_key_order_suggestion(walks, groups=picks[:1])
    assert {o["name"] for o in key_orders(walks)} == {"default", "mine", "task=10MWT", "task=6MWT"}


def test_an_edited_order_is_stored_as_edited(walks):
    apply_key_order_suggestion(walks, groups=[{"scope": {"task": "6MWT"}, "keys": ["trial", "task"]}])
    assert key_order_for({"task": "6MWT"}, walks) == ["trial", "task", "subject", "speed"]


def test_an_edited_default_that_breaks_the_tree_is_refused(walks):
    with pytest.raises(KeyOrderRefused, match="below its parent"):
        apply_key_order_suggestion(walks, default=["task", "subject", "speed", "trial"])
    with pytest.raises(KeyOrderRefused, match="every schema key once"):
        apply_key_order_suggestion(walks, default=["subject", "task"])
    assert list(walks.dataset_schema_keys) == DB_KEYS, "nothing changed"


def test_applying_the_default_rewrites_no_table_and_reruns_nothing(walks, tmp_path):
    from scidb.store.schema_keys_change import change_schema_keys

    # speed and trial as siblings under task, so either may come first.
    tree = [["subject", "task", "trial"], ["subject", "task", "speed"]]
    change_schema_keys(walks, tree)
    _scifor.set_schema([])
    db = configure_database(tmp_path / "walks.duckdb", tree)
    before = _schema_rows(db)
    n_inv = db._duck.fetchone("SELECT COUNT(*) FROM _invocation")[0]
    assert db.dataset_schema_keys == ["subject", "task", "trial", "speed"]
    result = apply_key_order_suggestion(db, default=["subject", "task", "speed", "trial"])
    assert result["closed"]
    _scifor.set_schema([])
    db = configure_database(tmp_path / "walks.duckdb", tree)
    assert db.dataset_schema_keys == ["subject", "task", "speed", "trial"]
    assert _schema_rows(db) == before
    six = PathInput("{subject}/{trial}.txt", root_folder=str(tmp_path / "6MWT"), name="SixMWT")
    for_each(kos_read, {"path": six}, [KosLoaded], subject=["S1"], task=["6MWT"], trial=["1"])
    assert db._duck.fetchone("SELECT COUNT(*) FROM _invocation")[0] == n_inv, "the step did not re-run"
    db.close()
