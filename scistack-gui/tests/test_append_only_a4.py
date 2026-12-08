"""WP A4 (``.claude/plan-duckdb-owned-state.md``): layout, intents, node
wiring and step names are append-only.

Each converted operation gets the §3.3 regression pair:

* **behaves the same**: what the public accessors read is unchanged;
* **only appended**: the ``__log`` table gained the expected rows, and every
  row it held before is still there, unchanged (nothing updated or deleted).

Every test runs under the ``append_only_guard`` fixture (WP A2, switched on
once the database fixture is built), so any
UPDATE / DELETE / upsert reaching DuckDB fails the test.
"""

from __future__ import annotations

import pytest

from scidb.provenance.intent import ASPECT_COLUMNS
from scistack_gui.ids import ROOT_SCOPE
from scistack_gui.runtime.db import get_db
from scistack_gui.stores import intent_store
from scistack_gui.stores import layout as layout_store
from scistack_gui.stores import node_wiring

@pytest.fixture
def _guard_after_setup(populated_db, append_only_guard):
    """The guard, switched on only once ``populated_db`` is built: building it
    still writes tables other work packages convert (2026-12-07: a DELETE on
    ``_schema_key_order``), and this file tests A4's writes, not those."""
    yield


_GUARD = pytest.mark.usefixtures("_guard_after_setup")

NODE = "fn__trial_mean_symmetry__0123456789abcdef"


def _log(table: str) -> list[tuple]:
    """Every row of *table*'s log, oldest first, without ``written_at``."""
    duck = get_db()._duck
    cols, rows = duck.fetch_table(f'SELECT * FROM "{table}__log" ORDER BY seq')
    keep = [i for i, c in enumerate(cols) if c != "written_at"]
    return [tuple(r[i] for i in keep) for r in rows]


def _log_cols(table: str) -> list[str]:
    cols, _ = get_db()._duck.fetch_table(f'SELECT * FROM "{table}__log" LIMIT 0')
    return [c for c in cols if c != "written_at"]


def _appended(before: list[tuple], after: list[tuple]) -> list[dict]:
    """The rows *after* added to *before*, as dicts; fails if any earlier
    row changed or vanished (the append-only invariant)."""
    assert after[: len(before)] == before, "an existing log row was updated or deleted"
    return after[len(before):]


def _as_dicts(table: str, rows: list[tuple]) -> list[dict]:
    cols = _log_cols(table)
    return [dict(zip(cols, r)) for r in rows]


# ---------------------------------------------------------------------------
# Positions
# ---------------------------------------------------------------------------


@_GUARD
class TestPositions:
    T = layout_store.POSITIONS_TABLE

    def test_write_position_round_trips_and_repeat_appends_nothing(self, layout_path):
        layout_store.write_node_position("var__A", 1.0, 2.0)
        before = _log(self.T)
        layout_store.write_node_position("var__A", 1.0, 2.0)  # unchanged
        assert _log(self.T) == before, "an unchanged save grew the log"
        layout_store.write_node_position("var__A", 5.0, 6.0)
        new = _as_dicts(self.T, _appended(before, _log(self.T)))

        assert layout_store.read_layout()["positions"] == {"var__A": {"x": 5.0, "y": 6.0}}
        assert [(r["node_id"], r["x"], r["y"], r["removed"]) for r in new] == [
            ("var__A", 5.0, 6.0, False)
        ]

    def test_drop_scope_positions_tombstones(self, layout_path):
        layout_store.write_node_position("var__A", 1, 2, pipeline_id="sub")
        layout_store.write_node_position("var__B", 3, 4, pipeline_id="sub")
        layout_store.write_node_position("var__C", 5, 6)
        before = _log(self.T)
        layout_store.drop_scope_positions("sub")
        new = _as_dicts(self.T, _appended(before, _log(self.T)))

        assert set(layout_store.read_positions_by_scope()) == {ROOT_SCOPE}
        assert sorted((r["node_id"], r["removed"]) for r in new) == [
            ("var__A", True), ("var__B", True)
        ]

    def test_drop_node_positions_tombstones_every_scope(self, layout_path):
        layout_store.write_node_position("var__A", 1, 2)
        layout_store.write_node_position("var__A", 1, 2, pipeline_id="sub")
        before = _log(self.T)
        layout_store.drop_node_positions("var__A")
        new = _as_dicts(self.T, _appended(before, _log(self.T)))

        assert layout_store.read_positions_by_scope() == {}
        assert sorted((r["pipeline_id"], r["removed"]) for r in new) == [
            (ROOT_SCOPE, True), ("sub", True)
        ]

    def test_move_node_position(self, layout_path):
        layout_store.write_node_position("var__A", 1, 2)
        before = _log(self.T)
        pos = layout_store.move_node_position("var__A", "sub")
        new = _as_dicts(self.T, _appended(before, _log(self.T)))

        assert pos == {"x": 1.0, "y": 2.0}
        assert layout_store.read_positions_by_scope() == {"sub": {"var__A": {"x": 1.0, "y": 2.0}}}
        assert [(r["pipeline_id"], r["removed"]) for r in new] == [
            (ROOT_SCOPE, True), ("sub", False)
        ]

    def test_rebase_node_positions_moves_position_and_note(self, layout_path):
        layout_store.write_node_position("var__Old", 1, 2)
        layout_store.write_node_position("var__Old::sub", 3, 4, pipeline_id="sub")
        layout_store.write_note("variable:Old", "hello")
        pos_before, note_before = _log(self.T), _log(layout_store.NOTES_TABLE)

        moved = layout_store.rebase_node_positions(
            "var__Old", "var__New", note_keys=("variable:Old", "variable:New")
        )

        assert moved == 2
        assert layout_store.read_positions_by_scope() == {
            ROOT_SCOPE: {"var__New": {"x": 1.0, "y": 2.0}},
            "sub": {"var__New::sub": {"x": 3.0, "y": 4.0}},
        }
        assert layout_store.read_notes() == {"variable:New": "hello"}
        new_pos = _as_dicts(self.T, _appended(pos_before, _log(self.T)))
        assert sorted((r["node_id"], r["removed"]) for r in new_pos) == [
            ("var__New", False), ("var__New::sub", False),
            ("var__Old", True), ("var__Old::sub", True),
        ]
        new_notes = _as_dicts(
            layout_store.NOTES_TABLE,
            _appended(note_before, _log(layout_store.NOTES_TABLE)),
        )
        assert sorted((r["note_key"], r["removed"]) for r in new_notes) == [
            ("variable:New", False), ("variable:Old", True)
        ]


@_GUARD
def test_graduate_manual_node_moves_the_position(layout_path):
    """The layout half of graduation: the old id's position is tombstoned and
    the new id gets it. (The node-row half is pipeline_store's, WP A3.)"""
    T = layout_store.POSITIONS_TABLE
    layout_store.write_node_position("fn__f", 7, 8)
    before = _log(T)
    layout_store.graduate_manual_node("fn__f", "fn__f__0123456789abcdef")
    new = _as_dicts(T, _appended(before, _log(T)))

    assert layout_store.read_positions_by_scope() == {
        ROOT_SCOPE: {"fn__f__0123456789abcdef": {"x": 7.0, "y": 8.0}}
    }
    assert sorted((r["node_id"], r["removed"]) for r in new) == [
        ("fn__f", True), ("fn__f__0123456789abcdef", False)
    ]


# ---------------------------------------------------------------------------
# Palette and notes
# ---------------------------------------------------------------------------


@_GUARD
class TestPaletteAndNotes:
    def test_palette_order_comes_from_the_shared_sequence(self, layout_path):
        T = layout_store.PALETTE_TABLE
        for name in ("zeta", "alpha", "zeta"):
            layout_store.write_constant(name)
        before = _log(T)
        layout_store.delete_parameter_from_palette("zeta")
        layout_store.write_constant("zeta")  # re-added: goes to the end

        assert layout_store.read_constants() == ["alpha", "zeta"]
        new = _as_dicts(T, _appended(before, _log(T)))
        assert [(r["name"], r["removed"]) for r in new] == [("zeta", True), ("zeta", False)]
        orders = [r["added_seq"] for r in _as_dicts(T, _log(T)) if not r["removed"]]
        assert orders == sorted(orders) and len(set(orders)) == len(orders)

    def test_write_note_set_change_clear(self, layout_path):
        T = layout_store.NOTES_TABLE
        layout_store.write_note("variable:A", "one")
        before = _log(T)
        layout_store.write_note("variable:A", "one")  # unchanged
        layout_store.write_note("variable:A", "two")
        layout_store.write_note("variable:A", "   ")  # clears
        assert layout_store.read_notes() == {}
        new = _as_dicts(T, _appended(before, _log(T)))
        assert [(r["text"], r["removed"]) for r in new] == [("two", False), (None, True)]


# ---------------------------------------------------------------------------
# Intent statements
# ---------------------------------------------------------------------------


def _sel(*columns):
    return {"columns": list(columns), "iterate": False}


@_GUARD
class TestIntent:
    T = "_intent"

    def test_put_statements_restating_appends_nothing(self, populated_db):
        intent_store.set_column_selections(populated_db, NODE, {"cycles": _sel("a")})
        before = _log(self.T)
        intent_store.set_column_selections(populated_db, NODE, {"cycles": _sel("a")})
        assert _log(self.T) == before, "re-stating the same value grew the log"
        intent_store.set_column_selections(populated_db, NODE, {"cycles": _sel("b")})
        new = _as_dicts(self.T, _appended(before, _log(self.T)))

        st = intent_store.load_statements(populated_db, aspect=ASPECT_COLUMNS, subject_refs=[NODE])
        assert [s.value for s in st] == [_sel("b")]
        assert [(r["aspect_key"], r["removed"]) for r in new] == [("cycles", False)]

    def test_resaving_a_panel_appends_nothing_and_drops_only_what_went(self, populated_db):
        """The setters replace an aspect whole. Re-saving the same settings
        must not tombstone and re-append them (clear-then-put did)."""
        db = populated_db

        def save():
            intent_store.set_column_selections(db, NODE, {"a": _sel("x"), "b": _sel("y")})
            intent_store.set_run_options(db, NODE, {"dry_run": True})
            intent_store.set_colname_inputs(db, NODE, ["p"])
            intent_store.set_schema_location(db, NODE, {"schemaLevel": ["subject"]})

        save()
        before = _log(self.T)
        save()
        assert _log(self.T) == before, "re-saving the same settings grew the log"

        intent_store.set_column_selections(db, NODE, {"a": _sel("x")})  # drop b
        intent_store.set_run_options(db, NODE, None)  # clear
        new = _as_dicts(self.T, _appended(before, _log(self.T)))
        assert sorted((r["aspect"], r["aspect_key"], r["removed"]) for r in new) == [
            (ASPECT_COLUMNS, "b", True), ("run_options", "", True)
        ]

    def test_clear_aspect_and_delete_statements_tombstone(self, populated_db):
        intent_store.set_column_selections(
            populated_db, NODE, {"cycles": _sel("a"), "other": _sel("c")}
        )
        scope = intent_store.scope_of_node(populated_db, NODE)
        before = _log(self.T)
        n = intent_store.delete_statements(populated_db, aspect=ASPECT_COLUMNS, key="other")
        assert n == 1
        n = intent_store.clear_aspect(populated_db, NODE, ASPECT_COLUMNS, scope)
        assert n == 1
        assert intent_store.load_statements(populated_db, subject_refs=[NODE]) == []
        new = _as_dicts(self.T, _appended(before, _log(self.T)))
        assert sorted((r["aspect_key"], r["removed"]) for r in new) == [
            ("cycles", True), ("other", True)
        ]

    def test_delete_scope_tombstones(self, populated_db):
        intent_store.set_column_selections(populated_db, NODE, {"cycles": _sel("a")}, scope="hyp")
        before = _log(self.T)
        assert intent_store.delete_scope(populated_db, "hyp") == 1
        assert intent_store.load_statements(populated_db, scopes=["hyp"]) == []
        new = _as_dicts(self.T, _appended(before, _log(self.T)))
        assert [(r["scope"], r["removed"]) for r in new] == [("hyp", True)]

    def test_rekey_subject(self, populated_db):
        intent_store.set_column_selections(populated_db, "fn__f", {"x": _sel("a")})
        before = _log(self.T)
        assert intent_store.rekey_subject(populated_db, "fn__f", NODE) == 1
        assert intent_store.load_statements(populated_db, subject_refs=["fn__f"]) == []
        assert [s.value for s in intent_store.load_statements(
            populated_db, subject_refs=[NODE])] == [_sel("a")]
        new = _as_dicts(self.T, _appended(before, _log(self.T)))
        assert sorted((r["subject_ref"], r["removed"]) for r in new) == [
            ("fn__f", True), (NODE, False)
        ]

    def test_move_subject_scope(self, populated_db):
        intent_store.set_column_selections(populated_db, NODE, {"x": _sel("a")}, scope="src")
        before = _log(self.T)
        assert intent_store.move_subject_scope(populated_db, NODE, "src", "dst") == 1
        scopes = {s.scope for s in intent_store.load_statements(populated_db, subject_refs=[NODE])}
        assert scopes == {"dst"}
        new = _as_dicts(self.T, _appended(before, _log(self.T)))
        assert sorted((r["scope"], r["removed"]) for r in new) == [("dst", False), ("src", True)]

    def test_move_edge_hides(self, populated_db):
        intent_store.hide_edge(populated_db, "e_moved", "var__A", "fn__g", None, None, "src")
        intent_store.hide_edge(populated_db, "e_cross", "var__A", "fn__h", None, None, "src")
        before = _log(self.T)
        moved_ends = {"var__A", "fn__g"}
        got = intent_store.move_edge_hides(populated_db, "src", "dst", lambda e: e in moved_ends)

        assert sorted(got) == ["e_cross", "e_moved"]
        by_scope = {
            s: sorted(e["edge_id"] for e in intent_store.hidden_edges(populated_db, s))
            for s in ("src", "dst")
        }
        assert by_scope == {"src": ["e_cross"], "dst": ["e_cross", "e_moved"]}
        new = _as_dicts(self.T, _appended(before, _log(self.T)))
        assert sorted((r["subject_ref"], r["scope"], r["removed"]) for r in new) == [
            ("e_cross", "dst", False), ("e_moved", "dst", False), ("e_moved", "src", True)
        ]


# ---------------------------------------------------------------------------
# Node wiring
# ---------------------------------------------------------------------------


@_GUARD
class TestNodeWiring:
    T = "_node_wiring"

    def test_record_repeat_appends_a_row_keeping_first_seen(self, populated_db):
        db = populated_db
        node_wiring.record(db, "fn__f__a", "w1", seen="2026-01-01")
        before = _log(self.T)
        assert node_wiring.record(db, "fn__f__a", "w1", run_id="r2", seen="2026-02-01") is False
        new = _as_dicts(self.T, _appended(before, _log(self.T)))

        row = node_wiring.associations(db)[0]
        assert (row["first_seen"], row["last_seen"], row["run_id"]) == (
            "2026-01-01", "2026-02-01", "r2"
        )
        assert [(r["first_seen"], r["last_seen"], r["removed"]) for r in new] == [
            ("2026-01-01", "2026-02-01", False)
        ]

    def test_forget_node_tombstones(self, populated_db):
        db = populated_db
        node_wiring.record(db, "fn__f__a", "w1")
        node_wiring.record(db, "fn__f__a", "w2")
        before = _log(self.T)
        assert node_wiring.forget_node(db, "fn__f__a") == 2
        assert node_wiring.associations(db) == []
        new = _as_dicts(self.T, _appended(before, _log(self.T)))
        assert sorted((r["wiring_id"], r["removed"]) for r in new) == [("w1", True), ("w2", True)]

    def test_rekey_node_new_id_wins_a_clash(self, populated_db):
        db = populated_db
        node_wiring.record(db, "fn__f__old", "w1", seen="2026-01-01")
        node_wiring.record(db, "fn__f__old", "w2", seen="2026-01-02")
        node_wiring.record(db, "fn__f__new", "w2", seen="2026-03-01")
        before = _log(self.T)
        assert node_wiring.rekey_node(db, "fn__f__old", "fn__f__new") == 1
        assert node_wiring.wirings_for_node(db, "fn__f__old") == []
        assert node_wiring.wirings_for_node(db, "fn__f__new") == ["w1", "w2"]
        new = _as_dicts(self.T, _appended(before, _log(self.T)))
        assert sorted((r["node_id"], r["wiring_id"], r["removed"]) for r in new) == [
            ("fn__f__new", "w1", False), ("fn__f__old", "w1", True), ("fn__f__old", "w2", True)
        ]

    def test_forget_all_tombstones_everything(self, populated_db):
        db = populated_db
        node_wiring.record(db, "fn__f__a", "w1")
        node_wiring.record(db, "fn__g__b", "w2")
        before = _log(self.T)
        assert node_wiring.forget_all(db) == 2
        assert node_wiring.associations(db) == []
        new = _as_dicts(self.T, _appended(before, _log(self.T)))
        assert [r["removed"] for r in new] == [True, True]


# ---------------------------------------------------------------------------
# Step names
# ---------------------------------------------------------------------------


@_GUARD
def test_set_step_name_round_trip(populated_db):
    """Step names live in ``_node_config`` (WP A3's table) and are written
    through its one writer, ``pipeline_store.write_config_blob``."""
    from scistack_gui.project import step_names

    step_names.set_step_name(populated_db, NODE, "filter")
    assert step_names.step_name_of(populated_db, NODE) == "filter"
    step_names.set_step_name(populated_db, NODE, None)
    assert step_names.step_name_of(populated_db, NODE) is None
    assert step_names.ensure_step_names(populated_db, [(NODE, "pkg.scale")]) == {NODE: "scale"}
