"""Undo/redo: change records captured at the handler choke point.

See ``docs/claude/undo-redo.md``. The record/undo/redo machinery is
``scistack_gui.stores.history``; ``api/handlers.py`` wraps undoable handlers in it;
``api/history.py`` exposes undo/redo on both transports.
"""

from __future__ import annotations

import ast
import json
import re
from pathlib import Path

import pytest

from scistack_gui import ids
from scistack_gui.runtime.db import get_db
from scistack_gui.stores import history
from scistack_gui.stores import layout as layout_store
from scistack_gui.stores import pipeline_store as ps
from scistack_gui.api.handlers import CHANGE_HEADER, pop_change, rpc_methods
from scistack_gui.api.tables import ALL_HANDLERS

GUI_PKG = Path(__file__).parent.parent / "scistack_gui"

# Undo reads and appends to the append-only logs: nothing here may update or
# delete a row (plan-duckdb-owned-state D1, WP A10).
pytestmark = pytest.mark.usefixtures("append_only_guard")


@pytest.fixture(autouse=True)
def _fresh_history():
    history.clear()
    yield
    history.clear()


def _change(cid: str, label: str | None = None) -> dict:
    return {CHANGE_HEADER: json.dumps({"id": cid, "label": label})}


def _pipeline_ids(client) -> set[str]:
    return {p["pipeline_id"] for p in client.get("/api/pipelines").json()["pipelines"]}


def _undo(client, cid: str) -> dict:
    return client.post("/api/history/undo", json={"change_id": cid}).json()


def _redo(client, cid: str) -> dict:
    return client.post("/api/history/redo", json={"change_id": cid}).json()


# ---------------------------------------------------------------------------
# Rows: record -> undo -> redo, through the HTTP transport
# ---------------------------------------------------------------------------


class TestRows:
    def test_create_undo_redo_round_trip(self, client):
        before = _pipeline_ids(client)
        reply = client.post("/api/pipelines", json={"name": "Alpha"}, headers=_change("c1"))
        pid = reply.json()["pipeline_id"]
        assert pid in _pipeline_ids(client)

        assert _undo(client, "c1")["status"] == "ok"
        assert _pipeline_ids(client) == before

        assert _redo(client, "c1")["status"] == "ok"
        assert pid in _pipeline_ids(client), "redo brings back the identical row (same id)"

    def test_undo_twice_is_a_noop(self, client):
        client.post("/api/pipelines", json={"name": "Beta"}, headers=_change("c2"))
        assert _undo(client, "c2")["status"] == "ok"
        snapshot = _pipeline_ids(client)
        assert _undo(client, "c2")["status"] == "noop"
        assert _pipeline_ids(client) == snapshot

    def test_redo_of_an_applied_change_is_a_noop(self, client):
        client.post("/api/pipelines", json={"name": "Gamma"}, headers=_change("c3"))
        assert _redo(client, "c3")["status"] == "noop"

    def test_unknown_change(self, client):
        assert _undo(client, "never-recorded")["status"] == "unknown"

    def test_conflict_writes_nothing(self, client):
        pid = client.post(
            "/api/pipelines", json={"name": "Delta"}, headers=_change("c4")
        ).json()["pipeline_id"]
        # A later, unrecorded edit to the same row.
        client.put(f"/api/pipelines/{pid}", json={"name": "Delta renamed"})

        result = _undo(client, "c4")
        assert result["status"] == "conflict"
        assert any("_pipelines" in c for c in result["conflicts"])
        names = {p["name"] for p in client.get("/api/pipelines").json()["pipelines"]}
        assert "Delta renamed" in names, "a refused undo writes nothing"
        # And the record is still applied: a later undo after the conflict
        # clears is not prevented by the refusal.
        assert history.get_record("c4").state == "applied"

    def test_rpc_transport_records_and_strips_the_change(self, client):
        methods = rpc_methods(ALL_HANDLERS)
        reply = methods["create_pipeline"]({"name": "Rpc", "_change": {"id": "r1"}})
        assert reply["ok"] is True
        record = history.get_record("r1")
        assert record is not None and "_pipelines" in record.rows
        assert record.label == "new pipeline", "the Handler's undo_label is the default"

    def test_not_undoable_handler_records_nothing(self, client):
        client.post("/api/pipelines", json={"name": "Eps"}, headers=_change("c5"))
        client.post("/api/plot/invalidate", headers=_change("c6"))
        assert history.get_record("c6") is None

    def test_no_change_id_records_nothing(self, client):
        client.post("/api/pipelines", json={"name": "Zeta"})
        assert history.status()["records"] == 0


# ---------------------------------------------------------------------------
# The recording primitive itself
# ---------------------------------------------------------------------------


class TestRecording:
    def test_pk_table_row_update_and_insert(self, populated_db):
        duck = populated_db._duck
        # _node_config is append-only (WP A3): written through its one writer.
        ps.write_config_blob(populated_db, "n1", {"a": 1})
        with history.recording("t1", label="x", method="m"):
            ps.write_config_blob(populated_db, "n1", {"a": 2})
            ps.write_config_blob(populated_db, "n2", {})

        assert history.undo("t1")["status"] == "ok"
        rows = dict(duck.fetchall("SELECT node_id, config FROM _node_config"))
        assert rows == {"n1": '{"a": 1}'}

        assert history.redo("t1")["status"] == "ok"
        rows = dict(duck.fetchall("SELECT node_id, config FROM _node_config"))
        assert rows == {"n1": '{"a": 2}', "n2": "{}"}

    def test_undo_and_redo_only_append_to_the_log(self, populated_db):
        """The regression pair for WP A10: undo and redo behave as before
        from outside, and the log only gained rows, stamped with the undo /
        redo id (never the change's own), so the change's rows stay its own."""
        duck = populated_db._duck
        ps.write_config_blob(populated_db, "q1", {"a": 1})
        with history.recording("t2", label="x", method="m"):
            ps.write_config_blob(populated_db, "q1", {"a": 2})
            ps.write_config_blob(populated_db, "q2", {})
        log_before = duck.fetchall("SELECT * FROM _node_config__log ORDER BY seq")
        last_seq = duck.fetchone("SELECT max(seq) FROM _node_config__log")[0]

        assert history.undo("t2")["status"] == "ok"
        assert history.redo("t2")["status"] == "ok"
        assert history.undo("t2")["status"] == "ok"

        log_after = duck.fetchall("SELECT * FROM _node_config__log ORDER BY seq")
        assert log_after[: len(log_before)] == log_before, "no row updated or deleted"
        added = duck.fetchall(
            "SELECT change_id, node_id, removed FROM _node_config__log WHERE seq > ?",
            [last_seq],
        )
        assert sorted(added) == sorted([
            ("undo:t2", "q1", False), ("undo:t2", "q2", True),
            ("redo:t2", "q1", False), ("redo:t2", "q2", False),
            ("undo:t2", "q1", False), ("undo:t2", "q2", True),
        ])
        assert dict(duck.fetchall("SELECT node_id, config FROM _node_config")) == {"q1": '{"a": 1}'}

    def test_undo_after_a_rekey(self, populated_db):
        """A rekey is a tombstone for the old key plus a row for the new one:
        undo brings the old key back and removes the new one."""
        layout_store.write_node_position("rk_old", 1.0, 2.0)
        with history.recording("t_rekey", label="x", method="m"):
            layout_store.move_node_position("rk_old", "main", new_node_id="rk_new")
        assert "rk_new" in layout_store.read_layout()["positions"]
        assert history.undo("t_rekey")["status"] == "ok"
        positions = layout_store.read_layout()["positions"]
        assert positions["rk_old"] == {"x": 1.0, "y": 2.0} and "rk_new" not in positions
        assert history.redo("t_rekey")["status"] == "ok"
        positions = layout_store.read_layout()["positions"]
        assert "rk_new" in positions and "rk_old" not in positions

    def test_a_later_change_to_the_same_key_refuses_undo(self, populated_db):
        """Conflict: another change id wrote the key after; nothing is written."""
        duck = populated_db._duck
        with history.recording("t_c1", label="x", method="m"):
            ps.write_config_blob(populated_db, "cf", {"v": 1})
        with history.recording("t_c2", label="x", method="m"):
            ps.write_config_blob(populated_db, "cf", {"v": 2})
        n_log = duck.fetchone("SELECT count(*) FROM _node_config__log")[0]
        result = history.undo("t_c1")
        assert result["status"] == "conflict"
        assert any("_node_config(node_id='cf')" in c for c in result["conflicts"])
        assert duck.fetchone("SELECT count(*) FROM _node_config__log")[0] == n_log
        # Undoing the later change first clears the way.
        assert history.undo("t_c2")["status"] == "ok"
        assert history.undo("t_c1")["status"] == "ok"
        assert duck.fetchall("SELECT * FROM _node_config WHERE node_id = 'cf'") == []

    def test_an_undone_change_recorded_again_starts_afresh(self, populated_db):
        """A re-recording of an undone id replaces the record: undo then goes
        back to the state before the NEW recording."""
        with history.recording("t_re", label="x", method="m"):
            ps.write_config_blob(populated_db, "re", 1)
        assert history.undo("t_re")["status"] == "ok"
        ps.write_config_blob(populated_db, "re", 5)  # unrecorded, in between
        with history.recording("t_re", label="x", method="m"):
            ps.write_config_blob(populated_db, "re", 7)
        assert history.undo("t_re")["status"] == "ok"
        assert populated_db._duck.fetchall(
            "SELECT config FROM _node_config WHERE node_id = 're'"
        ) == [("5",)]

    def test_empty_change(self, populated_db):
        with history.recording("t3", label="x", method="m"):
            pass
        assert history.undo("t3")["status"] == "empty"
        assert history.undo("t3")["status"] == "noop"

    def test_a_raising_block_records_nothing(self, populated_db):
        with pytest.raises(RuntimeError):
            with history.recording("t4", label="x", method="m"):
                ps.write_config_blob(populated_db, "n9", {})
                raise RuntimeError("boom")
        assert history.get_record("t4") is None

    def test_same_id_merges_earliest_before_latest_after(self, populated_db):
        duck = populated_db._duck
        with history.recording("t5", label="x", method="m"):
            ps.write_config_blob(populated_db, "m", 1)
        with history.recording("t5", label="x", method="m"):
            ps.write_config_blob(populated_db, "m", 2)
        record = history.get_record("t5")
        assert record.rows["_node_config"][("m",)] == (None, ("m", "2"))
        assert record.tables == {"_node_config": 2}, "one count over both recordings"
        assert history.undo("t5")["status"] == "ok"
        assert duck.fetchall("SELECT * FROM _node_config WHERE node_id = 'm'") == []

    def test_records_are_bounded(self, populated_db, monkeypatch):
        monkeypatch.setattr(history, "MAX_RECORDS", 3)
        for i in range(5):
            with history.recording(f"b{i}", label="x", method="m"):
                pass
        assert history.get_record("b0") is None
        assert history.get_record("b4") is not None


# ---------------------------------------------------------------------------
# Files
# ---------------------------------------------------------------------------


class TestFiles:
    def test_layout_positions_merge_and_undo(self, client, layout_path):
        """Positions are rows since plan-canvas-as-document Stage 0a: the
        gesture records a row change, no file, and undo removes the row."""
        # One gesture, two requests (a drop sends create + re-centre).
        client.put("/api/layout/n_drop", json={"x": 1, "y": 2}, headers=_change("g1"))
        client.put("/api/layout/n_drop", json={"x": 5, "y": 6}, headers=_change("g1"))
        assert layout_store.read_layout()["positions"]["n_drop"] == {"x": 5.0, "y": 6.0}

        record = history.get_record("g1")
        assert record.files == {}
        assert "_pipeline_node_positions" in record.rows

        assert _undo(client, "g1")["status"] == "ok"
        assert "n_drop" not in layout_store.read_layout()["positions"]
        assert not layout_path.exists()

    def test_project_alias_file_restored(self, client, tmp_path):
        toml_file = tmp_path / "scistack.toml"
        toml_file.write_text("modules = []\n")
        original = toml_file.read_bytes()
        reply = client.post(
            "/api/plot/project-alias",
            json={"thing": "session", "level": "BL", "alias": "Baseline"},
            headers=_change("a1"),
        )
        assert reply.json()["ok"] is True
        assert toml_file.read_bytes() != original

        result = _undo(client, "a1")
        assert result["status"] == "ok" and result["reload"] is True
        assert toml_file.read_bytes() == original

    def test_hand_edited_file_is_a_conflict(self, client, tmp_path):
        toml_file = tmp_path / "scistack.toml"
        toml_file.write_text("modules = []\n")
        client.post(
            "/api/plot/project-alias",
            json={"thing": "session", "level": "BL", "alias": "Baseline"},
            headers=_change("a2"),
        )
        edited = toml_file.read_text() + "\n# a hand edit\n"
        toml_file.write_text(edited)

        result = _undo(client, "a2")
        assert result["status"] == "conflict"
        assert any("scistack.toml" in c for c in result["conflicts"])
        assert toml_file.read_text() == edited

    def test_a_created_file_is_removed_by_undo(self, tmp_path):
        target = tmp_path / "new_file.py"
        with history.recording("f1", label="x", method="m"):
            history.note_write(target)
            target.write_text("x = 1\n")
        assert history.undo("f1")["status"] == "ok"
        assert not target.exists()
        assert history.redo("f1")["status"] == "ok"
        assert target.read_text() == "x = 1\n"


# ---------------------------------------------------------------------------
# Transport details
# ---------------------------------------------------------------------------


def test_pop_change_strips_and_validates():
    params = {"name": "x", "_change": {"id": "abc", "label": "L"}}
    assert pop_change(params) == {"id": "abc", "label": "L", "surface": None}
    assert params == {"name": "x"}
    assert pop_change({"_change": "not json"}) is None
    assert pop_change({"_change": {"label": "no id"}}) is None
    assert pop_change({"_change": json.dumps({"id": "s"})}) == {"id": "s", "label": None, "surface": None}
    assert pop_change({"_change": {"id": "p", "surface": "page"}})["surface"] == "page"
    assert pop_change({}) is None


def test_history_status_lists_undoable_methods(client):
    status = client.get("/api/history/status").json()
    assert status["methods"]["put_edge"] == "connect"
    assert "start_run" not in status["methods"]
    assert "plot_saved_save" not in status["methods"], "saved plots: not undoable (2026-10-03)"


# ---------------------------------------------------------------------------
# Guards: a future feature cannot silently skip undo
# ---------------------------------------------------------------------------


def test_every_mutating_handler_decides_undo():
    """Every non-GET handler (including RPC-only ones) states undoable."""
    undecided = [
        h.name
        for h in ALL_HANDLERS
        if (h.path is None or h.http_method != "GET") and h.undoable is None
    ]
    assert undecided == [], (
        f"declare undoable=True or undoable=False on {undecided} "
        "(docs/claude/undo-redo.md, 'Adding undo to a new feature')"
    )


def _gui_tables() -> set[str]:
    """Every table the GUI writes: the ones it declares (owner scistack_gui in
    scidb.store.tables, the one registry) plus `_intent`, which scidb declares and
    the GUI writes."""
    from scidb.store import tables
    from scidb.provenance.intent import INTENT_TABLE

    from scistack_gui.stores import intent_store, node_wiring, pipeline_store  # noqa: F401 - declare

    return {d.name for d in tables.declared() if d.owner == "scistack_gui"} | {INTENT_TABLE}


def test_every_tracked_table_is_a_keyed_log():
    """Undo reads the append-only logs (WP A10): a tracked table must be one,
    with keys (undo appends a key's earlier row or a tombstone)."""
    from scidb.store import tables

    _gui_tables()  # declares them
    decls = {d.name: d for d in tables.declared()}
    bad = [t for t in history.tracked_tables() if decls[t].log is None or not decls[t].log.keys]
    assert bad == []


def test_canvas_change_is_an_event_log(client):
    """``_canvas_change`` gains a row per state change, never updates one."""
    client.post("/api/pipelines", json={"name": "Ev"}, headers=_change("ev1"))
    assert _undo(client, "ev1")["status"] == "ok"
    assert _redo(client, "ev1")["status"] == "ok"
    states = get_db()._duck.fetchall(
        "SELECT state FROM _canvas_change__log WHERE change_ref = 'ev1' ORDER BY seq"
    )
    assert [s for (s,) in states] == ["applied", "undone", "applied"]
    (entry,) = [c for c in history.list_changes() if c["change_id"] == "ev1"]
    assert entry["state"] == "applied"


def test_every_gui_table_is_tracked():
    created = _gui_tables()
    assert len(created) > 10, "the registry lists no GUI tables — the GUI stores were not imported"
    assert created == set(history.tracked_tables()) | set(history.UNTRACKED_TABLES), (
        "a GUI table must be listed in its module's UNDOABLE_TABLES "
        "(docs/claude/undo-redo.md)"
    )


#: Functions that write files without recording them, and why.
_WRITE_ALLOWLIST = {
    ("services/code_export_service.py", "export_pipeline_to_code"): "export",
    ("services/portability_service.py", "export_pipeline_to_file"): "export",
    ("bundle_section.py", "import_"): "writes a NEW project's code (bundle import), not an edit to undo",
    ("services/plot_service.py", "_figure_filename"): "export manifest",
    ("services/stats_service.py", "export"): "export",
    ("canvas_shape_cli.py", "main"): "diagnostic output file the user named, not a project edit",
}

_WRITE_MODES = re.compile(r"[wax+]")


def _is_file_write(call: ast.Call) -> bool:
    func = call.func
    if isinstance(func, ast.Attribute) and func.attr in ("write_text", "write_bytes"):
        return True
    if (
        isinstance(func, ast.Attribute)
        and func.attr in ("replace", "rename")
        and isinstance(func.value, ast.Name)
        and func.value.id == "os"
    ):
        return True
    is_open = (isinstance(func, ast.Name) and func.id == "open") or (
        isinstance(func, ast.Attribute) and func.attr in ("open", "fdopen")
    )
    if not is_open:
        return False
    mode = None
    positional = 0 if isinstance(func, ast.Attribute) and func.attr == "open" else 1
    if len(call.args) > positional and isinstance(call.args[positional], ast.Constant):
        mode = call.args[positional].value
    for kw in call.keywords:
        if kw.arg == "mode" and isinstance(kw.value, ast.Constant):
            mode = kw.value.value
    return isinstance(mode, str) and bool(_WRITE_MODES.search(mode))


def _own_calls(fn: ast.AST) -> list[ast.Call]:
    """Calls in *fn*'s body, not inside a function nested in it."""
    out: list[ast.Call] = []
    stack = list(ast.iter_child_nodes(fn))
    while stack:
        node = stack.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            continue
        if isinstance(node, ast.Call):
            out.append(node)
        stack.extend(ast.iter_child_nodes(node))
    return out


def test_every_file_write_notes_history():
    """Every function in scistack_gui that writes a file calls
    ``history.note_write`` (or is allowlisted with a reason)."""
    missing: list[str] = []
    for path in sorted(GUI_PKG.rglob("*.py")):
        rel = path.relative_to(GUI_PKG).as_posix()
        if rel == "stores/history.py":
            continue
        tree = ast.parse(path.read_text())
        for fn in ast.walk(tree):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            own = _own_calls(fn)
            writes = [c for c in own if _is_file_write(c)]
            if not writes:
                continue
            notes = any(
                (isinstance(c.func, ast.Attribute) and c.func.attr == "note_write")
                or (isinstance(c.func, ast.Name) and c.func.id == "note_write")
                for c in own
            )
            if not notes and (rel, fn.name) not in _WRITE_ALLOWLIST:
                missing.append(f"{rel}:{fn.lineno} {fn.name}")
    assert missing == [], (
        "these functions write files without history.note_write — undo would "
        f"miss them: {missing}"
    )


def test_write_allowlist_names_existing_functions():
    """Every ``_WRITE_ALLOWLIST`` entry names a function that still exists, so a
    rename fails here ("stale entry") rather than as a confusing missing
    ``note_write`` in the test above."""
    stale: list[str] = []
    for rel, name in sorted(_WRITE_ALLOWLIST):
        path = GUI_PKG / rel
        if not path.exists():
            stale.append(f"{rel} {name} (file gone)")
            continue
        tree = ast.parse(path.read_text())
        defined = {
            fn.name
            for fn in ast.walk(tree)
            if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        if name not in defined:
            stale.append(f"{rel} {name}")
    assert stale == [], f"_WRITE_ALLOWLIST entries name no existing function: {stale}"


# ---------------------------------------------------------------------------
# The persisted change log (plan-canvas-as-document Q5)
# ---------------------------------------------------------------------------


class TestPersistedLog:
    def test_a_change_is_logged_and_its_state_follows_undo(self, client):
        client.post("/api/pipelines", json={"name": "Logged"}, headers=_change("p1", "Create"))
        (entry,) = [c for c in history.list_changes() if c["change_id"] == "p1"]
        assert entry["state"] == "applied"
        assert "_pipelines" in entry["summary"]
        assert _undo(client, "p1")["status"] == "ok"
        (entry,) = [c for c in history.list_changes() if c["change_id"] == "p1"]
        assert entry["state"] == "undone"

    def test_undo_survives_a_restart(self, client):
        """history.clear() drops every in-memory record, as a backend restart
        does; the first read reloads them from the .duckdb."""
        before = _pipeline_ids(client)
        reply = client.post("/api/pipelines", json={"name": "Survivor"}, headers=_change("p2"))
        pid = reply.json()["pipeline_id"]
        history.clear()
        assert _undo(client, "p2")["status"] == "ok"
        assert _pipeline_ids(client) == before
        history.clear()
        assert _redo(client, "p2")["status"] == "ok"
        assert pid in _pipeline_ids(client)

    def test_an_old_change_still_refuses_on_conflict(self, client):
        """Replaying a reloaded record is as safe as a fresh one."""
        client.put("/api/layout/n_old", json={"x": 1, "y": 2}, headers=_change("p3"))
        history.clear()
        layout_store.write_node_position("n_old", 9.0, 9.0)  # someone else moved it
        reply = _undo(client, "p3")
        assert reply["status"] == "conflict"
        assert layout_store.read_layout()["positions"]["n_old"] == {"x": 9.0, "y": 9.0}

    def test_empty_records_are_not_logged(self, populated_db):
        with history.recording("p4", label="nothing", method="m"):
            pass
        assert all(c["change_id"] != "p4" for c in history.list_changes())

    def test_the_log_is_not_itself_undoable(self):
        assert history.AUDIT_TABLE not in history.tracked_tables()


def test_record_json_round_trip_keeps_types():
    import datetime as dt

    # Rows are not in the record (the logs are the record, WP A10): it keeps
    # where its rows start and which logs hold them.
    rec = history.ChangeRecord(
        change_id="x",
        label="l",
        method="m",
        files={"/tmp/f": history.FileChange(b"\x00old", None, False)},
        state="undone",
        created_at=dt.datetime(2026, 10, 21, 12, 0).timestamp(),
        surface="page",
        trash=["tomb1"],
        since_seq=42,
        tables={"_pipelines": 3},
    )
    back = history.record_from_json(
        "x", "l", "m", "undone", rec.created_at, history.record_to_json(rec)
    )
    assert back == rec


# ---------------------------------------------------------------------------
# A restarted surface seeds its undo stack (plan-canvas-as-document Q5)
# ---------------------------------------------------------------------------


class TestRecentChanges:
    def _edit(self, db, cid, surface="page"):
        with history.recording(cid, label=f"L{cid}", method="m", surface=surface):
            ps.write_config_blob(db, cid, {})

    def test_applied_steps_come_back_in_order_and_undone_ones_as_redo(self, populated_db):
        for cid in ("r1", "r2", "r3"):
            self._edit(populated_db, cid)
        assert history.undo("r3")["status"] == "ok"
        history.clear()  # the restart: in-memory records gone, the log stays

        recent = history.recent_changes("page")
        assert [e["change_id"] for e in recent["past"]] == ["r1", "r2"]
        assert [e["change_id"] for e in recent["future"]] == ["r3"]
        # ...and a seeded step really undoes after the restart.
        assert history.undo("r2")["status"] == "ok"

    def test_an_undo_followed_by_a_new_edit_is_not_redoable(self, populated_db):
        self._edit(populated_db, "s1")
        assert history.undo("s1")["status"] == "ok"
        self._edit(populated_db, "s2")
        recent = history.recent_changes("page")
        assert [e["change_id"] for e in recent["past"]] == ["s2"]
        assert recent["future"] == []

    def test_another_surfaces_steps_are_left_out(self, populated_db):
        self._edit(populated_db, "p_page")
        self._edit(populated_db, "p_plot", surface="plot")
        self._edit(populated_db, "p_none", surface=None)
        recent = history.recent_changes("page")
        assert [e["change_id"] for e in recent["past"]] == ["p_page"]

    def test_the_handler_answers_for_a_surface(self, client):
        client.post(
            "/api/pipelines",
            json={"name": "Seeded"},
            headers={CHANGE_HEADER: json.dumps({"id": "h1", "label": "L", "surface": "page"})},
        )
        r = client.get("/api/history/recent", params={"surface": "page"}).json()
        assert [e["change_id"] for e in r["past"]] == ["h1"]


# ---------------------------------------------------------------------------
# Extract to submodule: one step, back to the exact rows
# ---------------------------------------------------------------------------


def _tracked_rows() -> dict:
    """Every undoable table's rows, for comparing whole states."""
    duck = history._duck()
    return {
        t: sorted(map(repr, duck.fetchall(f'SELECT * FROM "{t}"')))
        for t in history.tracked_tables()
    }


class TestExtractUndo:
    """Extract moves rows across many tables; undo must put back all of them."""

    @pytest.fixture
    def canvas(self, client):
        """mv_in -> mf_proc -> mv_out on main, by requests no undo step records."""
        for node_id, node_type, label in (
            ("mv_in", "variableNode", "RawSignal"),
            ("mf_proc", "functionNode", "custom_proc"),
            ("mv_out", "variableNode", "FilteredSignal"),
        ):
            client.put(f"/api/layout/{node_id}", json={
                "x": 1, "y": 2, "node_type": node_type, "label": label,
            })
        client.put("/api/edges/e_in", json={"source": "mv_in", "target": "mf_proc", "target_handle": "in__signal"})
        client.put("/api/edges/e_out", json={"source": "mf_proc", "target": "mv_out"})
        return client

    def _extract(self, client, node_ids, cid="x1"):
        return client.post(
            "/api/pipelines/main/extract",
            json={"node_ids": node_ids, "name": "sub"},
            headers=_change(cid),
        )

    def _assert_round_trip(self, client, node_ids):
        before = _tracked_rows()
        r = self._extract(client, node_ids)
        assert r.status_code == 200, r.text
        after = _tracked_rows()
        assert after != before

        assert _undo(client, "x1")["status"] == "ok"
        assert _tracked_rows() == before
        assert _redo(client, "x1")["status"] == "ok"
        assert _tracked_rows() == after
        return r.json()

    def test_manual_nodes_and_boundary_edges(self, canvas):
        self._assert_round_trip(canvas, ["mf_proc"])

    def test_a_selection_holding_an_existing_submodule(self, canvas):
        inner = canvas.post("/api/pipelines", json={"name": "inner"}).json()["pipeline_id"]
        use_id = canvas.post(
            "/api/pipelines/main/uses", json={"child_pipeline_id": inner}
        ).json()["use_id"]
        self._assert_round_trip(canvas, ["mf_proc", use_id])

    def test_already_run_nodes_are_rekeyed_and_restored(self, canvas):
        """A placement-qualified id embeds its scope, so extract rewrites the
        id and the edges naming it. An edge with both ends moved is written
        twice in the one transaction, which must not trip DuckDB's constraints.
        """
        a = ids.placement_id("fn_a", "main")
        b = ids.placement_id("fn_b", "main")
        for node_id in (a, b):
            canvas.put(f"/api/layout/{node_id}", json={"x": 3, "y": 4})
        ps.write_manual_edge(get_db(), {"id": "e_ab", "source": a, "target": b})

        pid = self._assert_round_trip(canvas, [a, b])["pipeline_id"]

        edge = next(e for e in ps.get_manual_edges(get_db()) if e["id"] == "e_ab")
        assert edge["source"] == ids.placement_id("fn_a", pid)
        assert edge["target"] == ids.placement_id("fn_b", pid)

    def test_a_folded_node_and_stated_settings_are_restored(self, canvas):
        """Extract moves a folded node's row (under its bare id) and every
        statement, and undo must put back both. mv_out gets a consumer so it
        is not a sink, which would stay outside (GitHub #22)."""
        from scistack_gui.stores import intent_store

        canvas.put("/api/layout/mf_next", json={
            "x": 1, "y": 2, "node_type": "functionNode", "label": "next_step",
        })
        canvas.put(
            "/api/edges/e_next",
            json={"source": "mv_out", "target": "mf_next", "target_handle": "in__signal"},
        )
        layout_store.move_node_position(
            "mv_out", "main", new_node_id=ids.placement_id("mv_out", "main")
        )
        intent_store.set_run_options(get_db(), "mf_proc", {"dry_run": True})

        self._assert_round_trip(canvas, [ids.placement_id("mv_out", "main"), "mf_proc"])

        assert ps.get_node_config(get_db(), "mf_proc")["runOptions"] == {"dry_run": True}

    def test_undo_still_applies_after_the_canvas_refreshes(self, canvas):
        """The GUI refreshes after every edit, so a variable that already has
        data has folded into its canonical node before anyone extracts."""
        canvas.get("/api/pipeline")
        r = self._extract(canvas, ["mf_proc"])
        pid = r.json()["pipeline_id"]
        canvas.get("/api/pipeline")
        canvas.get("/api/pipeline", params={"pipeline_id": pid})

        result = _undo(canvas, "x1")

        assert result["status"] == "ok", result.get("conflicts")
        main = ps.get_manual_nodes(get_db(), "main")
        assert "mf_proc" in main and r.json()["use_id"] not in main
        assert pid not in _pipeline_ids(canvas)

    def test_a_node_folding_after_extract_refuses_undo_cleanly(self, canvas):
        """A variable gets its first data after the extract (a run, say): the
        next refresh folds it into its canonical node, rewriting the boundary
        edge extract added. Undo cannot restore that edge's old endpoint without
        undoing the fold too, so it refuses and writes nothing."""
        self._extract(canvas, ["mf_proc"])
        canvas.get("/api/pipeline")
        settled = _tracked_rows()

        result = _undo(canvas, "x1")

        assert result["status"] == "conflict"
        assert result["conflicts"]
        assert _tracked_rows() == settled

    def test_a_failure_partway_leaves_nothing_behind(self, canvas, monkeypatch):
        """No undo step is recorded for a call that raises, so the transaction
        is the only thing that can put these rows back."""
        before = _tracked_rows()

        def fail(*_args, **_kwargs):
            raise ValueError("boom")

        monkeypatch.setattr(ps, "write_manual_edge", fail)

        r = self._extract(canvas, ["mf_proc"])

        assert r.status_code == 400
        assert history.get_record("x1") is None
        assert _tracked_rows() == before
