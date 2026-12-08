"""The GUI pipeline store is append-only (.claude/plan-duckdb-owned-state.md
D1, WP A3).

Every converted operation has the regression pair (plan §3.3):

* it still behaves the same from the outside (read through the public
  readers, which query the views under the old table names);
* its table's ``__log`` gained the expected rows and nothing was updated or
  deleted: the log before the operation is an unchanged prefix of the log
  after it.

Every test runs under the append-only guard (the ``db`` fixture switches it
on once the project is open), so any UPDATE, DELETE or upsert reaching
DuckDB fails the test -- except, until WP A4 lands, on A4's own tables
(``conftest._A4_TABLES``).
"""

import json

import pytest

from scidb import configure_database
from scistack_gui.ids import ROOT_SCOPE
from scistack_gui.stores import library_lock
from scistack_gui.stores import pipeline_store as ps


@pytest.fixture
def db(tmp_path, request):
    """A fresh project with the GUI tables, opened BEFORE the guard goes on
    (opening a project is other packages' write path), then guarded for the
    whole test (minus WP A4's tables until A4 merges: graduation, rebase and
    clearing a pipeline also write the intent store)."""
    db = configure_database(tmp_path / "a3.duckdb", ["subject"])
    ps._ensure_tables(db)
    request.getfixturevalue("append_only_guard_except_a4")
    return db


def _log(db, table: str) -> list[tuple]:
    """Every row of *table*'s log, in append order (bookkeeping included)."""
    return db._duck.fetchall(f'SELECT * FROM "{table}__log" ORDER BY seq')


class _Log:
    """Snapshot a log, then check what one operation appended to it."""

    def __init__(self, db, table: str):
        self.db, self.table = db, table
        self.before = _log(db, table)

    def appended(self) -> list[dict]:
        after = _log(self.db, self.table)
        # Nothing updated or deleted: the old log is an unchanged prefix.
        assert after[: len(self.before)] == self.before
        cols = [
            r[0]
            for r in self.db._duck.fetchall(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = ? ORDER BY ordinal_position",
                [f"{self.table}__log"],
            )
        ]
        return [dict(zip(cols, r)) for r in after[len(self.before):]]


def _shape(rows: list[dict], *cols: str) -> list[tuple]:
    return [tuple(r[c] for c in cols) + (r["removed"],) for r in rows]


# ---------------------------------------------------------------------------
# Shape
# ---------------------------------------------------------------------------


def test_every_listed_table_is_a_log_plus_a_view(db):
    for table in (
        "_pipelines", "_pipeline_nodes", "_pipeline_uses", "_node_config",
        "_hypotheses", "_pipeline_parameter_value_groups",
        "_pipeline_builtin_functions", "_library_pipelines",
    ):
        assert db._duck.fetchone(
            "SELECT count(*) FROM duckdb_views() WHERE view_name = ?", [table]
        )[0] == 1, table
        assert db._duck.table_exists(f"{table}__log"), table
        assert table in ps.UNDOABLE_TABLES, "undo names the logical table"
        assert f"{table}__log" not in ps.UNDOABLE_TABLES


def test_root_seed_is_written_once(db):
    pipelines, hyps = _Log(db, "_pipelines"), _Log(db, "_hypotheses")
    for _ in range(3):
        ps._ensure_tables(db)
    assert pipelines.appended() == [] and hyps.appended() == []
    assert [p["pipeline_id"] for p in ps.list_pipelines(db)] == [ROOT_SCOPE]


# ---------------------------------------------------------------------------
# Nodes
# ---------------------------------------------------------------------------


def test_upsert_node_appends_only_a_change(db):
    log = _Log(db, "_pipeline_nodes")
    ps.write_manual_node(db, "n1", "functionNode", "f", ROOT_SCOPE)
    ps.write_manual_node(db, "n1", "functionNode", "f", ROOT_SCOPE)  # unchanged
    ps.write_manual_node(db, "n1", "functionNode", "g", ROOT_SCOPE)
    assert ps.get_manual_nodes(db)["n1"]["label"] == "g"
    assert _shape(log.appended(), "node_id", "label") == [("n1", "f", False), ("n1", "g", False)]


def test_delete_node_tombstones(db):
    ps.write_manual_node(db, "n1", "functionNode", "f", ROOT_SCOPE)
    log = _Log(db, "_pipeline_nodes")
    ps.delete_node(db, "n1")
    assert "n1" not in ps.get_manual_nodes(db)
    assert _shape(log.appended(), "node_id") == [("n1", True)]


def test_move_node_scope(db):
    pid = ps.create_pipeline(db, "child")
    ps.write_manual_node(db, "n1", "functionNode", "f", ROOT_SCOPE)
    log = _Log(db, "_pipeline_nodes")
    ps.move_node_scope(db, "n1", pid)
    ps.move_node_scope(db, "absent", pid)  # no row: a no-op, as before
    assert ps.get_manual_nodes(db)["n1"]["pipeline_id"] == pid
    assert _shape(log.appended(), "node_id", "pipeline_id") == [("n1", pid, False)]


def test_relabel_manual_nodes(db):
    ps.write_manual_node(db, "a", "pathInputNode", "old", ROOT_SCOPE)
    ps.write_manual_node(db, "b", "pathInputNode", "old", ROOT_SCOPE)
    ps.write_manual_node(db, "c", "functionNode", "old", ROOT_SCOPE)
    log = _Log(db, "_pipeline_nodes")
    assert ps.relabel_manual_nodes(db, "pathInputNode", "old", "new") == 2
    nodes = ps.get_manual_nodes(db)
    assert (nodes["a"]["label"], nodes["b"]["label"], nodes["c"]["label"]) == ("new", "new", "old")
    assert sorted(_shape(log.appended(), "node_id", "label")) == [
        ("a", "new", False), ("b", "new", False),
    ]


def test_graduate_manual_node(db):
    ps.write_manual_node(db, "fn__f__x", "functionNode", "f", ROOT_SCOPE)
    ps.update_node_config(db, "fn__f__x", {"schemaLevel": ["subject"], "k": 1})
    nodes_log, cfg_log = _Log(db, "_pipeline_nodes"), _Log(db, "_node_config")
    ps.graduate_manual_node(db, "fn__f__x", "fn__f__abc")
    nodes = ps.get_manual_nodes(db)
    assert "fn__f__x" not in nodes and "fn__f__abc" in nodes
    assert ps.get_node_config(db, "fn__f__abc")["k"] == 1
    assert ps.get_saved_configs(db, ["fn__f__x"]) == {}
    assert _shape(nodes_log.appended(), "node_id") == [("fn__f__abc", False), ("fn__f__x", True)]
    cfg = _shape(cfg_log.appended(), "node_id")
    assert cfg == [("fn__f__abc", False), ("fn__f__x", True)]


def test_rebase_node_rekeys_in_one_go(db):
    ps.write_manual_node(db, "pathInput__OLD", "pathInputNode", "OLD", ROOT_SCOPE)
    ps.write_manual_node(db, "pathInput__OLD::p2", "pathInputNode", "OLD", ROOT_SCOPE)
    ps.write_manual_node(db, "pathInput__NEW", "pathInputNode", "kept", ROOT_SCOPE)
    ps.write_config_blob(db, "pathInput__OLD", {"a": 1})
    nodes_log, cfg_log = _Log(db, "_pipeline_nodes"), _Log(db, "_node_config")
    counts = ps.rebase_node(db, "pathInput__OLD", "pathInput__NEW", new_label="NEW")
    assert counts["nodes"] == 2 and counts["configs"] == 1
    nodes = ps.get_manual_nodes(db)
    assert "pathInput__OLD" not in nodes and "pathInput__OLD::p2" not in nodes
    # An existing row under the new id is kept (the old ON CONFLICT DO NOTHING).
    assert nodes["pathInput__NEW"]["label"] == "kept"
    assert nodes["pathInput__NEW::p2"]["label"] == "NEW"
    assert ps.get_saved_configs(db, ["pathInput__NEW"]) == {"pathInput__NEW": {"a": 1}}
    assert sorted(_shape(nodes_log.appended(), "node_id")) == [
        ("pathInput__NEW::p2", False), ("pathInput__OLD", True), ("pathInput__OLD::p2", True),
    ]
    assert sorted(_shape(cfg_log.appended(), "node_id")) == [
        ("pathInput__NEW", False), ("pathInput__OLD", True),
    ]


def test_add_nodes_if_absent_keeps_a_stored_node(db):
    ps.write_manual_node(db, "n1", "functionNode", "mine", ROOT_SCOPE)
    log = _Log(db, "_pipeline_nodes")
    added = ps.add_nodes_if_absent(
        db, [("n1", "functionNode", "adopted", ROOT_SCOPE), ("n2", "functionNode", "g", ROOT_SCOPE)]
    )
    assert added == 1
    assert ps.get_manual_nodes(db)["n1"]["label"] == "mine"
    assert _shape(log.appended(), "node_id") == [("n2", False)]


# ---------------------------------------------------------------------------
# Node config, builtin functions, value groups
# ---------------------------------------------------------------------------


def test_update_node_config(db):
    log = _Log(db, "_node_config")
    ps.update_node_config(db, "fn__f__abc", {"k": 1})
    ps.update_node_config(db, "fn__f__abc", {"k": 1})  # unchanged
    ps.update_node_config(db, "fn__f__abc", {"k": 2})
    assert ps.get_node_config(db, "fn__f__abc")["k"] == 2
    assert [json.loads(r["config"])["k"] for r in log.appended()] == [1, 2]


def test_set_step_name_writes_through_the_store(db):
    from scistack_gui.project import step_names

    log = _Log(db, "_node_config")
    step_names.set_step_name(db, "fn__f__abc", "filter")
    assert step_names.step_names(db)["fn__f__abc"] == "filter"
    assert _shape(log.appended(), "node_id") == [("fn__f__abc", False)]


def test_write_builtin_function(db):
    log = _Log(db, "_pipeline_builtin_functions")
    ps.write_builtin_function(db, "numpy.mean", "python")
    ps.write_builtin_function(db, "numpy.mean", "python")
    ps.write_builtin_function(db, "numpy.mean", "matlab")
    assert ps.get_builtin_functions(db) == [{"name": "numpy.mean", "language": "matlab"}]
    assert _shape(log.appended(), "language") == [("python", False), ("matlab", False)]


def test_parameter_value_group_set_and_clear(db):
    log = _Log(db, "_pipeline_parameter_value_groups")
    ps.set_parameter_value_group(db, "low", kind="range", spec={"a": 1}, values=["1", "2"])
    ps.set_parameter_value_group(db, "low", kind="range", spec={"a": 1}, values=["1", "3"])
    assert ps.get_parameter_value_groups(db)["low"]["values"] == ["1", "3"]
    ps.clear_parameter_value_group(db, "low")
    ps.clear_parameter_value_group(db, "low")  # already gone: nothing appended
    assert ps.get_parameter_value_groups(db) == {}
    assert _shape(log.appended(), "param_name") == [
        ("low", False), ("low", False), ("low", True),
    ]


# ---------------------------------------------------------------------------
# Pipelines, uses, hypotheses
# ---------------------------------------------------------------------------


def test_create_pipeline_refuses_an_existing_id(db):
    ps.create_pipeline(db, "a", pipeline_id="pipe_x")
    log = _Log(db, "_pipelines")
    with pytest.raises(ValueError, match="already exists"):
        ps.create_pipeline(db, "b", pipeline_id="pipe_x")
    assert ps.get_pipeline(db, "pipe_x")["name"] == "a"
    assert log.appended() == []


def test_rename_pipeline_renames_its_placements(db):
    child = ps.create_pipeline(db, "child")
    use = ps.add_pipeline_use(db, ROOT_SCOPE, child)
    pipes, nodes = _Log(db, "_pipelines"), _Log(db, "_pipeline_nodes")
    ps.rename_pipeline(db, child, "renamed")
    assert ps.get_pipeline(db, child)["name"] == "renamed"
    assert ps.get_manual_nodes(db)[use]["label"] == "renamed"
    assert _shape(pipes.appended(), "pipeline_id", "name") == [(child, "renamed", False)]
    assert _shape(nodes.appended(), "node_id", "label") == [(use, "renamed", False)]


def test_hide_and_unhide_pipeline(db):
    pid = ps.create_pipeline(db, "p")
    log = _Log(db, "_pipelines")
    ps.hide_pipeline(db, pid)
    assert pid not in {p["pipeline_id"] for p in ps.list_pipelines(db)}
    ps.unhide_pipeline(db, pid)
    assert pid in {p["pipeline_id"] for p in ps.list_pipelines(db)}
    assert _shape(log.appended(), "hidden") == [(True, False), (False, False)]


def test_hard_delete_pipeline_keeps_history(db):
    pid = ps.create_pipeline(db, "doomed")
    ps.write_manual_node(db, "n1", "functionNode", "f", pid)
    other = ps.create_pipeline(db, "other")
    use = ps.add_pipeline_use(db, pid, other)
    logs = {t: _Log(db, t) for t in ("_pipelines", "_pipeline_nodes", "_pipeline_uses")}
    ps._hard_delete_pipeline(db, pid)
    assert ps.get_pipeline(db, pid) is None
    assert ps.get_manual_nodes(db, pid) == {}
    assert ps.get_pipeline_uses(db, pid) == []
    assert _shape(logs["_pipelines"].appended(), "pipeline_id") == [(pid, True)]
    assert sorted(_shape(logs["_pipeline_nodes"].appended(), "node_id")) == [
        ("n1", True), (use, True),
    ]
    assert _shape(logs["_pipeline_uses"].appended(), "use_id") == [(use, True)]
    # The removed rows are still in the log: history stays.
    assert any(r["pipeline_id"] == pid and not r["removed"] for r in _log_dicts(db, "_pipelines"))


def _log_dicts(db, table):
    log = _Log(db, table)
    log.before = []
    return log.appended()


def test_pipeline_use_move_child_binding_remove(db):
    a, b, c = (ps.create_pipeline(db, n) for n in ("a", "b", "c"))
    use = ps.add_pipeline_use(db, ROOT_SCOPE, a)
    log = _Log(db, "_pipeline_uses")
    ps.move_pipeline_use_parent(db, use, b)
    ps.set_use_child(db, use, c, "c")
    ps.update_use_binding(db, use, {"params": {"x": 1}})
    (row,) = ps.get_pipeline_uses(db, b)
    assert (row["child_pipeline_id"], row["binding"]) == (c, {"params": {"x": 1}})
    ps.remove_pipeline_use(db, use)
    assert ps.get_pipeline_uses(db) == []
    assert use not in ps.get_manual_nodes(db)
    assert _shape(log.appended(), "parent_pipeline_id", "child_pipeline_id") == [
        (b, a, False), (b, c, False), (b, c, False), ("", "", True),
    ]


def test_add_pipeline_use_refuses_an_existing_use_id(db):
    a = ps.create_pipeline(db, "a")
    ps.add_pipeline_use(db, ROOT_SCOPE, a, use_id="use_fixed")
    with pytest.raises(ValueError, match="already exists"):
        ps.add_pipeline_use(db, ROOT_SCOPE, a, use_id="use_fixed")


def test_update_hypothesis_keeps_unset_fields(db):
    pid = ps.create_hypothesis(db, "h")
    ps.tag_as_hypothesis(db, pid)  # already tagged: nothing appended
    log = _Log(db, "_hypotheses")
    ps.update_hypothesis(db, pid, research_question="why?")
    ps.update_hypothesis(db, pid, evidence_for=["e1"])
    (h,) = [x for x in ps.list_hypotheses(db) if x["pipeline_id"] == pid]
    assert (h["research_question"], h["evidence_for"]) == ("why?", ["e1"])
    assert _shape(log.appended(), "research_question", "evidence_for") == [
        ("why?", "[]", False), ("why?", '["e1"]', False),
    ]


# ---------------------------------------------------------------------------
# Library ownership, clearing a pipeline's content
# ---------------------------------------------------------------------------


def test_library_owner_set_and_release(db):
    pid = ps.create_pipeline(db, "lib")
    log = _Log(db, "_library_pipelines")
    ps.set_library_owner(db, pid, "lib", "pre", "doc", "h1")
    ps.set_library_owner(db, pid, "lib", "pre", "doc", "h2")
    assert ps.library_owner(db, pid)["definition_hash"] == "h2"
    ps.release_library_owner(db, pid)
    assert ps.library_owner(db, pid) is None
    assert _shape(log.appended(), "definition_hash") == [
        ("h1", False), ("h2", False), ("", True),
    ]


def test_clear_pipeline_content(db):
    pid = ps.create_pipeline(db, "lib")
    other = ps.create_pipeline(db, "other")
    ps.write_manual_node(db, "n1", "functionNode", "f", pid)
    ps.write_config_blob(db, "n1", {"k": 1})
    use = ps.add_pipeline_use(db, pid, other)
    logs = {t: _Log(db, t) for t in ("_pipeline_nodes", "_pipeline_uses", "_node_config")}
    with library_lock.library_writes():
        out = ps.clear_pipeline_content(db, pid)
    assert (out["nodes"], out["uses"]) == (2, 1)
    assert ps.get_manual_nodes(db, pid) == {} and ps.get_pipeline_uses(db, pid) == []
    assert ps.get_pipeline(db, pid) is not None, "the pipeline row stays"
    assert sorted(_shape(logs["_pipeline_nodes"].appended(), "node_id")) == [
        ("n1", True), (use, True),
    ]
    assert _shape(logs["_pipeline_uses"].appended(), "use_id") == [(use, True)]
    assert _shape(logs["_node_config"].appended(), "node_id") == [("n1", True)]


# ---------------------------------------------------------------------------
# Undo still works over the views (history bridge until WP A10)
# ---------------------------------------------------------------------------


def test_undo_redo_over_an_append_only_table(db, tmp_path, monkeypatch):
    from scistack_gui.runtime import db as runtime_db
    from scistack_gui.stores import history

    # As conftest.populated_db does: the process's open database.
    monkeypatch.setattr(runtime_db, "_db", db)
    monkeypatch.setattr(runtime_db, "_db_path", tmp_path / "a3.duckdb")
    history.clear()
    ps.write_manual_node(db, "n1", "functionNode", "f", ROOT_SCOPE)
    with history.recording("a3-undo", label="x", method="m"):
        ps.delete_node(db, "n1")
        ps.write_manual_node(db, "n2", "functionNode", "g", ROOT_SCOPE)
    log = _Log(db, "_pipeline_nodes")
    assert history.undo("a3-undo")["status"] == "ok"
    assert set(ps.get_manual_nodes(db)) == {"n1"}
    assert history.redo("a3-undo")["status"] == "ok"
    assert set(ps.get_manual_nodes(db)) == {"n2"}
    assert sorted(_shape(log.appended(), "node_id")) == [
        ("n1", False), ("n1", True), ("n2", False), ("n2", True),
    ]
