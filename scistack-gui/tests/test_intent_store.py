"""The intent store: one table, one shape, for statements about runs.

Stage 5 of `.claude/plan-intent-and-fact.md`; model in
`docs/claude/intent-and-fact.md`. The `columns` aspect has graduated out of
`_node_config` into `_intent`, and these pin what that move has to preserve:

* a selection saved on a node is still what the panel shows;
* it is still what the run reads;
* graduation MOVES it, duplication COPIES it, and neither leaks into the
  other's node.
"""

from __future__ import annotations

import pytest
from scidb.provenance.intent import (
    ASPECT_COLUMNS,
    GLOBAL_SCOPE,
    ORIGIN_GUI,
    SUBJECT_CALL_SITE,
    Statement,
    resolve,
)
from scistack_gui.stores import intent_store
from scistack_gui.stores import pipeline_store
from scistack_gui.ids import ROOT_SCOPE

NODE = "fn__trial_mean_symmetry__0123456789abcdef"
OTHER = "fn__trial_mean_symmetry__fedcba9876543210"


def _sel(*columns, iterate=False):
    return {"columns": list(columns), "iterate": iterate}


class TestRoundTrip:
    def test_a_selection_is_stored_per_parameter(self, populated_db):
        intent_store.set_column_selections(
            populated_db, NODE, {"cycles": _sel("ankle", "knee")}
        )
        statements = intent_store.load_statements(
            populated_db, aspect=ASPECT_COLUMNS, subject_refs=[NODE]
        )
        assert [s.key for s in statements] == ["cycles"]
        assert statements[0].value == _sel("ankle", "knee")
        assert statements[0].subject_kind == SUBJECT_CALL_SITE
        # A bare id with no manual row is on the root canvas; the statement
        # is made THERE, not at `global` (which is the legacy layer only).
        assert statements[0].scope == ROOT_SCOPE

    def test_two_parameters_are_two_statements(self, populated_db):
        intent_store.set_column_selections(
            populated_db, NODE, {"a": _sel("x"), "b": _sel(iterate=True)}
        )
        statements = intent_store.load_statements(
            populated_db, aspect=ASPECT_COLUMNS, subject_refs=[NODE]
        )
        assert sorted(s.key for s in statements) == ["a", "b"]

    def test_writing_again_replaces_rather_than_accumulates(self, populated_db):
        intent_store.set_column_selections(populated_db, NODE, {"a": _sel("x")})
        intent_store.set_column_selections(populated_db, NODE, {"a": _sel("y")})
        statements = intent_store.load_statements(
            populated_db, aspect=ASPECT_COLUMNS, subject_refs=[NODE]
        )
        assert len(statements) == 1
        assert statements[0].value == _sel("y")

    def test_an_empty_selection_stores_nothing(self, populated_db):
        """`{"columns": [], "iterate": False}` means the whole variable, which
        is what binding the bare class already does."""
        intent_store.set_column_selections(populated_db, NODE, {"a": _sel()})
        assert (
            intent_store.load_statements(
                populated_db, aspect=ASPECT_COLUMNS, subject_refs=[NODE]
            )
            == []
        )

    def test_the_placement_suffix_is_not_part_of_the_subject(self, populated_db):
        """Placement lives in `scope`, its own column — which is what retires
        the placement-id trap rather than working around it."""
        intent_store.set_column_selections(
            populated_db, f"{NODE}::main", {"cycles": _sel("ankle")}
        )
        statements = intent_store.load_statements(
            populated_db, aspect=ASPECT_COLUMNS, subject_refs=[NODE]
        )
        assert [s.subject_ref for s in statements] == [NODE]


class TestThroughNodeConfig:
    """The panel still reads and writes one blob; only the storage moved."""

    def test_a_saved_selection_comes_back_for_display(self, populated_db):
        pipeline_store.update_node_config(
            populated_db, NODE, {"columnSelections": {"cycles": _sel("ankle")}}
        )
        assert pipeline_store.get_node_config(populated_db, NODE) == {
            "columnSelections": {"cycles": _sel("ankle")}
        }

    def test_the_blob_no_longer_owns_it(self, populated_db):
        """One owner per aspect: every graduated aspect is stripped on the way
        in, so `_node_config` cannot drift from `_intent` — and with every
        aspect graduated, the blob is empty."""
        pipeline_store.update_node_config(
            populated_db,
            NODE,
            {"columnSelections": {"cycles": _sel("ankle")}, "schemaLevel": ["subject"]},
        )
        raw = pipeline_store._duck(populated_db).fetchone(
            "SELECT config FROM _node_config WHERE node_id = ?", [NODE]
        )
        assert raw[0] == "{}"
        config = pipeline_store.get_node_config(populated_db, NODE)
        assert config["schemaLevel"] == ["subject"]
        assert config["columnSelections"] == {"cycles": _sel("ankle")}

    def test_other_settings_are_untouched(self, populated_db):
        pipeline_store.update_node_config(
            populated_db,
            NODE,
            {"columnSelections": {"cycles": _sel("ankle")}, "schemaLevel": ["subject"]},
        )
        config = pipeline_store.get_node_config(populated_db, NODE)
        assert config["schemaLevel"] == ["subject"]
        assert config["columnSelections"] == {"cycles": _sel("ankle")}

    def test_a_node_with_no_config_row_still_reports_its_selection(self, populated_db):
        intent_store.set_column_selections(populated_db, NODE, {"cycles": _sel("ankle")})
        configs = pipeline_store.get_node_configs(populated_db)
        assert configs[NODE]["columnSelections"] == {"cycles": _sel("ankle")}


class TestMoveAndCopy:
    def test_graduation_moves_the_statement(self, populated_db):
        manual = "fn__trial_mean_symmetry__a1b2c3"
        intent_store.set_column_selections(populated_db, manual, {"cycles": _sel("ankle")})
        pipeline_store.graduate_manual_node(populated_db, manual, NODE)

        assert intent_store.load_statements(populated_db, subject_refs=[manual]) == []
        moved = intent_store.load_statements(populated_db, subject_refs=[NODE])
        assert [s.value for s in moved] == [_sel("ankle")]

    def test_graduation_lets_the_fresh_node_win(self, populated_db):
        """The realistic conflict: a wired fresh node the user configured and
        ran, whose settings produced the very history it graduates into.
        After graduation it must run the way it just ran."""
        manual = "fn__trial_mean_symmetry__a1b2c3"
        intent_store.set_column_selections(populated_db, NODE, {"cycles": _sel("knee")})
        intent_store.set_column_selections(populated_db, manual, {"cycles": _sel("ankle")})
        intent_store.rekey_subject(populated_db, manual, NODE)

        kept = intent_store.load_statements(populated_db, subject_refs=[NODE])
        assert [s.value for s in kept] == [_sel("ankle")]

    def test_rekey_can_keep_the_existing_statement_instead(self, populated_db):
        manual = "fn__trial_mean_symmetry__a1b2c3"
        intent_store.set_column_selections(populated_db, NODE, {"cycles": _sel("knee")})
        intent_store.set_column_selections(populated_db, manual, {"cycles": _sel("ankle")})
        intent_store.rekey_subject(populated_db, manual, NODE, old_wins=False)

        kept = intent_store.load_statements(populated_db, subject_refs=[NODE])
        assert [s.value for s in kept] == [_sel("knee")]

    def test_duplication_copies_and_the_copy_is_independent(self, populated_db):
        intent_store.set_column_selections(populated_db, NODE, {"cycles": _sel("ankle")})
        intent_store.copy_subject(populated_db, NODE, OTHER)
        intent_store.set_column_selections(populated_db, OTHER, {"cycles": _sel("hip")})

        original = intent_store.load_statements(populated_db, subject_refs=[NODE])
        copy = intent_store.load_statements(populated_db, subject_refs=[OTHER])
        assert [s.value for s in original] == [_sel("ankle")]
        assert [s.value for s in copy] == [_sel("hip")]

    def test_copying_a_scope_leaves_the_source_alone(self, populated_db):
        intent_store.put_statements(
            populated_db,
            [
                Statement(
                    subject_kind=SUBJECT_CALL_SITE,
                    subject_ref=NODE,
                    aspect=ASPECT_COLUMNS,
                    value=_sel("ankle"),
                    key="cycles",
                    scope="pipe_aaa",
                )
            ],
        )
        assert intent_store.copy_scope(populated_db, "pipe_aaa", "pipe_bbb") == 1
        scopes = {s.scope for s in intent_store.load_statements(populated_db)}
        assert {"pipe_aaa", "pipe_bbb"} <= scopes


class TestResolution:
    """The store feeds `scidb.provenance.intent.resolve`; these pin the two rules that
    only matter once statements carry a scope."""

    def test_another_scopes_statement_does_not_apply(self, populated_db):
        intent_store.put_statements(
            populated_db,
            [
                Statement(
                    subject_kind=SUBJECT_CALL_SITE,
                    subject_ref=NODE,
                    aspect=ASPECT_COLUMNS,
                    value=_sel("theirs"),
                    key="cycles",
                    scope="pipe_other",
                )
            ],
        )
        statements = intent_store.load_statements(populated_db, subject_refs=[NODE])
        plan = resolve(statements, None, origin=ORIGIN_GUI, scope="pipe_mine")
        assert plan.columns == {}

    def test_a_global_statement_applies_in_every_scope(self, populated_db):
        intent_store.set_column_selections(
            populated_db, NODE, {"cycles": _sel("ankle")}, scope=GLOBAL_SCOPE
        )
        statements = intent_store.load_statements(populated_db, subject_refs=[NODE])
        plan = resolve(statements, None, origin=ORIGIN_GUI, scope="pipe_mine")
        assert plan.columns == {"cycles": _sel("ankle")}


# ---------------------------------------------------------------------------
# Every other execution-intent aspect, through pipeline_store's unchanged API
# ---------------------------------------------------------------------------


class TestRunOptionsAndSchemaLocation:
    def test_run_options_round_trip_through_the_blob(self, populated_db):
        pipeline_store.update_node_config(
            populated_db, NODE, {"runOptions": {"distribute": True, "as_table": False}}
        )
        assert pipeline_store.get_node_config(populated_db, NODE)["runOptions"] == {
            "distribute": True,
            "as_table": False,
        }
        raw = pipeline_store._duck(populated_db).fetchone(
            "SELECT config FROM _node_config WHERE node_id = ?", [NODE]
        )
        assert "runOptions" not in (raw[0] if raw else "")

    def test_schema_location_round_trips_as_one_statement(self, populated_db):
        pipeline_store.update_node_config(
            populated_db,
            NODE,
            {
                "schemaLevel": ["subject", "session"],
                "schemaSelection": {"include": [["01"]], "exclude_levels": []},
                "whereFilters": [{"variable": "X", "op": "==", "value": "1"}],
            },
        )
        config = pipeline_store.get_node_config(populated_db, NODE)
        assert config["schemaLevel"] == ["subject", "session"]
        assert config["schemaSelection"]["include"] == [["01"]]
        assert config["whereFilters"][0]["variable"] == "X"
        statements = intent_store.load_statements(
            populated_db, aspect="schema_location", subject_refs=[NODE]
        )
        assert len(statements) == 1

    def test_the_blob_is_empty_once_every_aspect_has_moved(self, populated_db):
        pipeline_store.update_node_config(
            populated_db,
            NODE,
            {"columnSelections": {"a": _sel("x")}, "runOptions": {"save": True}, "schemaLevel": ["subject"]},
        )
        raw = pipeline_store._duck(populated_db).fetchone(
            "SELECT config FROM _node_config WHERE node_id = ?", [NODE]
        )
        assert raw[0] == "{}"


class TestHidden:
    def test_hidden_nodes_are_per_pipeline(self, populated_db):
        pipeline_store.hide_node(populated_db, "fn__x__1", "pipe_a")
        assert "fn__x__1" in pipeline_store.get_hidden_node_ids(populated_db, "pipe_a")
        assert "fn__x__1" not in pipeline_store.get_hidden_node_ids(populated_db, "pipe_b")
        with pytest.raises(ValueError, match="needs a canvas"):
            pipeline_store.get_hidden_node_ids(populated_db, None)
        pipeline_store.unhide_node(populated_db, "fn__x__1", "pipe_a")
        assert "fn__x__1" not in pipeline_store.get_hidden_node_ids(populated_db, "pipe_a")

    def test_unhide_history_fn_nodes(self, populated_db):
        """Only the named function's history nodes; not its hand-placed ones."""
        mine = ["fn__x__0123456789abcdef", "fn__x__fedcba9876543210"]
        others = {"fn__x__abc123", "fn__y__0123456789abcdef"}
        for nid in [*mine, *others]:
            pipeline_store.hide_node(populated_db, nid, "main")
        assert pipeline_store.unhide_history_fn_nodes(populated_db, "x", "main") == mine
        assert pipeline_store.get_hidden_node_ids(populated_db, "main") == others

    def test_hidden_combos_are_global_and_listed_by_function(self, populated_db):
        pipeline_store.hide_combo(populated_db, "fn__f__abc", "f", {"k": "1"})
        assert pipeline_store.list_hidden_combos(populated_db, "f") == [
            {"node_id": "fn__f__abc", "variant_key": {"k": "1"}}
        ]
        assert pipeline_store.list_hidden_combos(populated_db, "g") == []
        assert "fn__f__abc" in pipeline_store.get_hidden_node_ids(populated_db, "any_pipe")
        pipeline_store.unhide_combo(populated_db, "fn__f__abc")
        assert pipeline_store.list_hidden_combos(populated_db, "f") == []

    def test_hidden_parameter_values_bulk_and_single(self, populated_db):
        pipeline_store.hide_parameter_values(populated_db, "low_hz", ["10", "20"])
        pipeline_store.hide_parameter_value(populated_db, "low_hz", "30")
        got = {
            (r["const_name"], r["value"])
            for r in pipeline_store.list_hidden_parameter_values(populated_db)
        }
        assert got == {("low_hz", "10"), ("low_hz", "20"), ("low_hz", "30")}
        pipeline_store.unhide_parameter_values(populated_db, "low_hz", ["10", "30"])
        pipeline_store.unhide_parameter_value(populated_db, "low_hz", "20")
        assert pipeline_store.list_hidden_parameter_values(populated_db) == []

    def test_hidden_edges_keep_their_context(self, populated_db):
        pipeline_store.hide_edge(
            populated_db, "e1", "var__A", "fn__f__abc", None, "in__x", pipeline_id="main"
        )
        # Matched by its CONNECTION, not the id it was saved under (step 3).
        from scistack_gui.domain.graph_builder import connection_id

        assert pipeline_store.get_hidden_edge_ids(populated_db, "main") == {
            connection_id("var__A", "fn__f__abc", "in__x")
        }
        assert pipeline_store.get_hidden_edge_ids(populated_db, "other") == set()
        listed = pipeline_store.list_hidden_edges(populated_db, "main")
        assert listed[0]["target_handle"] == "in__x" and listed[0]["source"] == "var__A"
        pipeline_store.unhide_edge(populated_db, "e1", "main")
        assert pipeline_store.get_hidden_edge_ids(populated_db, "main") == set()


class TestWiringAndConstants:
    def test_manual_edges_round_trip(self, populated_db):
        pipeline_store.write_manual_edge(
            populated_db,
            {"id": "e9", "source": "var__A", "target": "fn__f__abc", "targetHandle": "in__x"},
        )
        edges = pipeline_store.get_manual_edges(populated_db)
        assert edges == [
            {"id": "e9", "source": "var__A", "target": "fn__f__abc", "targetHandle": "in__x"}
        ]
        pipeline_store.rename_edge_endpoints(populated_db, "fn__f__abc", "fn__f__0123456789abcdef")
        assert pipeline_store.get_manual_edges(populated_db)[0]["target"] == "fn__f__0123456789abcdef"
        pipeline_store.delete_manual_edge(populated_db, "e9")
        assert pipeline_store.get_manual_edges(populated_db) == []

    def test_pending_constants_round_trip(self, populated_db):
        pipeline_store.add_pending_constant(populated_db, "low_hz", "40")
        pipeline_store.add_pending_constant(populated_db, "low_hz", "50")
        assert pipeline_store.get_pending_constants(populated_db) == {"low_hz": {"40", "50"}}
        pipeline_store.remove_pending_constant(populated_db, "low_hz", "40")
        assert pipeline_store.get_pending_constants(populated_db) == {"low_hz": {"50"}}


class TestScopeAware:
    """Stage 6 of `.claude/plan-architecture-2026-09-20.md`: a statement is
    made ON a canvas and applies on that canvas. The scope comes from the
    node id (`intent_store.scope_of_node`) — a placement suffix, a manual
    node's row, or root — so no request has to carry it."""

    PLACED = f"{NODE}::pipe_b"

    def test_scope_of_node(self, populated_db):
        manual = "fn__trial_mean_symmetry__a1b2c3d4"
        pipeline_store.write_manual_node(
            populated_db, manual, "functionNode", "trial_mean_symmetry", "pipe_c"
        )
        assert intent_store.scope_of_node(populated_db, NODE) == ROOT_SCOPE
        assert intent_store.scope_of_node(populated_db, self.PLACED) == "pipe_b"
        assert intent_store.scope_of_node(populated_db, manual) == "pipe_c"

    def test_a_hypothesis_shadows_root_for_its_own_placement_only(self, populated_db):
        pipeline_store.update_node_config(populated_db, NODE, {"runOptions": {"distribute": False}})
        pipeline_store.update_node_config(
            populated_db, self.PLACED, {"runOptions": {"distribute": True}}
        )
        assert pipeline_store.get_node_config(populated_db, NODE)["runOptions"] == {
            "distribute": False
        }
        assert pipeline_store.get_node_config(populated_db, self.PLACED)["runOptions"] == {
            "distribute": True
        }
        # Root is a canvas like any other: a hypothesis that never said
        # anything about its placement does not read root's statement (a
        # duplicate COPIES root's — see the copy test below).
        assert "runOptions" not in pipeline_store.get_node_config(
            populated_db, f"{NODE}::pipe_z"
        )

    def test_a_legacy_global_row_applies_everywhere_until_shadowed(self, populated_db):
        intent_store.set_column_selections(
            populated_db, NODE, {"cycles": _sel("ankle")}, scope=GLOBAL_SCOPE
        )
        assert pipeline_store.get_node_config(populated_db, self.PLACED)["columnSelections"] == {
            "cycles": _sel("ankle")
        }
        intent_store.set_column_selections(populated_db, self.PLACED, {"cycles": _sel("knee")})
        assert pipeline_store.get_node_config(populated_db, self.PLACED)["columnSelections"] == {
            "cycles": _sel("knee")
        }
        assert pipeline_store.get_node_config(populated_db, NODE)["columnSelections"] == {
            "cycles": _sel("ankle")
        }

    def test_columns_shadow_per_parameter_but_the_location_whole(self, populated_db):
        """Over a legacy (global) row: `columns` is per parameter, so one
        parameter's statement leaves the other's; the location is one
        decision and is replaced whole."""
        intent_store.set_column_selections(
            populated_db, NODE, {"a": _sel("x"), "b": _sel("y")}, scope=GLOBAL_SCOPE
        )
        intent_store.set_column_selections(populated_db, self.PLACED, {"a": _sel("z")})
        cfg = pipeline_store.get_node_config(populated_db, self.PLACED)
        assert cfg["columnSelections"] == {"a": _sel("z"), "b": _sel("y")}

        intent_store.set_schema_location(
            populated_db,
            NODE,
            {"schemaLevel": ["subject"], "whereFilters": [{"k": 1}]},
            scope=GLOBAL_SCOPE,
        )
        intent_store.set_schema_location(populated_db, self.PLACED, {"schemaLevel": ["trial"]})
        cfg = pipeline_store.get_node_config(populated_db, self.PLACED)
        assert cfg["schemaLevel"] == ["trial"]
        assert "whereFilters" not in cfg, "the location is one decision, replaced whole"

    def test_the_canvas_build_reads_its_own_scope(self, populated_db):
        pipeline_store.update_node_config(populated_db, NODE, {"runOptions": {"distribute": False}})
        pipeline_store.update_node_config(
            populated_db, self.PLACED, {"runOptions": {"distribute": True}}
        )
        root_view = pipeline_store.get_node_configs(populated_db, ROOT_SCOPE)
        b_view = pipeline_store.get_node_configs(populated_db, "pipe_b")
        assert root_view[NODE]["runOptions"] == {"distribute": False}
        assert b_view[NODE]["runOptions"] == {"distribute": True}
        every = pipeline_store.get_node_configs(populated_db)
        assert every[NODE]["runOptions"] == {"distribute": False}
        assert every[self.PLACED]["runOptions"] == {"distribute": True}

    def test_a_duplicate_carries_the_source_as_resolved_into_its_own_scope(self, populated_db):
        intent_store.set_column_selections(
            populated_db, NODE, {"cycles": _sel("ankle")}, scope=GLOBAL_SCOPE
        )
        intent_store.set_run_options(populated_db, self.PLACED, {"distribute": True})
        copy = "fn__trial_mean_symmetry__c0c0c0c0"
        pipeline_store.write_manual_node(
            populated_db, copy, "functionNode", "trial_mean_symmetry", "pipe_c"
        )
        intent_store.copy_subject(
            populated_db, self.PLACED, copy, src_scope="pipe_b", dst_scope="pipe_c"
        )
        cfg = pipeline_store.get_node_config(populated_db, copy)
        assert cfg["columnSelections"] == {"cycles": _sel("ankle")}, "the legacy row, resolved"
        assert cfg["runOptions"] == {"distribute": True}, "pipe_b's own"
        rows = intent_store.load_statements(populated_db, subject_refs=[copy])
        assert {s.scope for s in rows} == {"pipe_c"}
        # And it is independent from here on.
        intent_store.set_run_options(populated_db, self.PLACED, {"distribute": False})
        assert pipeline_store.get_node_config(populated_db, copy)["runOptions"] == {
            "distribute": True
        }

    def test_hidden_values_are_read_for_the_run_s_canvas(self, populated_db):
        pipeline_store.hide_parameter_values(populated_db, "HZ", ["10"], "pipe_b")
        from scistack_gui.domain.visibility import Visibility
        from scistack_gui.services.execution_service import hidden_values_for_node

        vis = Visibility.load(populated_db)
        assert vis.hidden_values_on("pipe_b") == {"HZ": {"10"}}
        assert vis.hidden_values_on(ROOT_SCOPE) == {}
        # A run naming no node has no canvas: every canvas's hides.
        assert hidden_values_for_node(populated_db, None) == {"HZ": {"10"}}
