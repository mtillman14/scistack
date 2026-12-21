"""
Unit tests for scistack_gui.domain.graph_builder.

All functions are pure — no DB or fixtures required.
"""

import inspect
import json

import pytest
from scidb import Parameter

from scifor import PathInput
from scifor.signature import Argument

from scistack_gui.domain.graph_builder import (
    AggregatedData,
    build_parameter_nodes,
    build_edges,
    assign_input_ports,
    port_visibility,
    build_function_nodes,
    input_port_order,
    build_manual_node,
    build_path_input_nodes,
    build_variable_nodes,
    edge_dedup_key,
    filter_hidden,
    find_cycle,
    hidden_wirings,
    identity_token,
    connection_id,
    is_manual_edge,
    merge_manual_nodes,
    parse_path_input,
    path_input_display,
    resolve_path_input_name,
    seed_undiscovered_path_inputs,
    strip_path_input_params,
    wiring_disconnected_fkeys,
    wiring_id,
    wirings_downstream_of,
)

from scistack_gui.ids import fn_node_id


def aggregate_variants(
    variants,
    listed_var_names=frozenset(),
    path_input_registry=None,
    path_input_history=None,
    project_root=None,
):
    """Variant rows -> AggregatedData through the two PRODUCTION conversions
    (scidb's pure ``aggregate_pipeline_variants``, then
    ``graph_builder.aggregate_from_scidb``). The GUI's own test-only
    converter of the same name was deleted (cleanup-audit F19); this keeps the
    tests' call shape while exercising the real path. ``listed_var_names``
    adds types that exist with no variants, as the old helper did.
    """
    from scidb.store.database import aggregate_pipeline_variants

    from scistack_gui.domain.graph_builder import aggregate_from_scidb

    agg = aggregate_from_scidb(
        aggregate_pipeline_variants(variants),
        path_input_registry,
        path_input_history,
        project_root,
    )
    agg.all_var_types |= set(listed_var_names)
    return agg


def _all_current(_fn_name: str, _wiring: str) -> bool:
    """Every wiring is its node's current shape.

    The pure-domain counterpart of `identity_token`: with no database there
    are no nodes, so no wiring can be one a node was rewired away from. Passed
    explicitly rather than defaulted, for the reason `identity_token`'s
    docstring gives — a default that silently derived identity would make a
    regression invisible.
    """
    return True


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _cid(seed: str = "default") -> str:
    """Synthesize a 16-hex call_id for tests.  Stable per seed string."""
    import hashlib

    return hashlib.sha256(seed.encode()).hexdigest()[:16]


def _variant(fn, out, inputs=None, constants=None, count=1, call_id=None):
    return {
        "function_name": fn,
        "output_type": out,
        "call_id": call_id
        or _cid(
            f"{fn}:{json.dumps(constants or {}, sort_keys=True)}:{json.dumps(inputs or {}, sort_keys=True)}"
        ),
        "input_types": inputs or {},
        "constants": constants or {},
        "record_count": count,
    }


def _fkey(fn, *, inputs=None, constants=None) -> tuple[str, str]:
    """Build the FnKey that ``_variant(fn, ..., inputs, constants, ...)`` produces."""
    return (
        fn,
        _cid(
            f"{fn}:{json.dumps(constants or {}, sort_keys=True)}:{json.dumps(inputs or {}, sort_keys=True)}"
        ),
    )


# ---------------------------------------------------------------------------
# parse_path_input
# ---------------------------------------------------------------------------


class TestParsePathInput:
    def test_json_format(self):
        val = json.dumps(
            {
                "__type": "PathInput",
                "template": "{subject}/raw.csv",
                "root_folder": "/data",
            }
        )
        result = parse_path_input(val)
        assert result == {
            "name": None,
            "template": "{subject}/raw.csv",
            "root_folder": "/data",
        }

    def test_json_format_no_root_folder(self):
        val = json.dumps({"__type": "PathInput", "template": "{subject}/raw.csv"})
        result = parse_path_input(val)
        assert result["template"] == "{subject}/raw.csv"
        assert result["root_folder"] is None

    def test_json_wrong_type_returns_none(self):
        val = json.dumps({"__type": "Other", "template": "x"})
        assert parse_path_input(val) is None

    def test_named_spec_carries_its_name(self):
        val = json.dumps(
            {"__type": "PathInput", "name": "RAW", "template": "{subject}/raw.csv"}
        )
        assert parse_path_input(val)["name"] == "RAW"

    def test_repr_format_is_not_a_spec(self):
        """Only the JSON of to_spec()/to_key() is a PathInput (beta: no legacy
        formats)."""
        assert parse_path_input("PathInput('{subject}/raw.csv')") is None

    def test_plain_string_returns_none(self):
        assert parse_path_input("RawEMG") is None

    def test_malformed_json_returns_none(self):
        assert parse_path_input("{not valid json}") is None


# ---------------------------------------------------------------------------
# aggregate_variants
# ---------------------------------------------------------------------------


class TestAggregateVariants:
    def test_basic_variant_parsed(self):
        variants = [
            _variant(
                "bandpass", "Filtered", inputs={"signal": "Raw"}, constants={"hz": 20}
            )
        ]
        agg = aggregate_variants(variants, listed_var_names=set())
        fkey = _fkey("bandpass", inputs={"signal": "Raw"}, constants={"hz": 20})
        assert "Filtered" in agg.all_var_types
        assert "Raw" in agg.all_var_types
        assert fkey in agg.fn_outputs
        assert "Filtered" in agg.fn_outputs[fkey]
        assert agg.fn_input_params[fkey]["signal"] == "Raw"
        assert "hz" in agg.fn_constants[fkey]

    def test_const_counts_accumulated(self):
        variants = [
            _variant("f", "Out", constants={"hz": 10}, count=3),
            _variant("f", "Out", constants={"hz": 20}, count=5),
        ]
        agg = aggregate_variants(variants, listed_var_names=set())
        # Two distinct call sites — one per constant value.
        assert agg.const_counts["hz"]["10"] == 3
        assert agg.const_counts["hz"]["20"] == 5
        assert len(agg.fn_input_params) == 2

    def test_path_input_parsed_and_not_added_to_var_types(self):
        pi_json = json.dumps({"__type": "PathInput", "template": "{s}/f.csv"})
        variants = [_variant("f", "Out", inputs={"path": pi_json})]
        registry = {"path": PathInput("{s}/f.csv", name="{s}/f.csv")}
        agg = aggregate_variants(
            variants, listed_var_names=set(), path_input_registry=registry
        )
        assert "path" in agg.path_inputs
        assert agg.path_inputs["path"]["template"] == "{s}/f.csv"
        assert "path" not in agg.all_var_types

    def test_path_input_unresolved_without_registry_match(self):
        """No registry (or no matching entry) -> falls back to a synthetic
        __unresolved__ key rather than the param name — see
        resolve_path_input_name."""
        pi_json = json.dumps({"__type": "PathInput", "template": "{s}/f.csv"})
        variants = [_variant("f", "Out", inputs={"path": pi_json})]
        agg = aggregate_variants(variants, listed_var_names=set())
        assert "path" not in agg.path_inputs
        assert "__unresolved__:{s}/f.csv" in agg.path_inputs

    def test_path_input_function_set_accumulated(self):
        pi_json = json.dumps({"__type": "PathInput", "template": "{s}/f.csv"})
        variants = [
            _variant("f1", "Out1", inputs={"path": pi_json}),
            _variant("f2", "Out2", inputs={"path": pi_json}),
        ]
        registry = {"path": PathInput("{s}/f.csv", name="{s}/f.csv")}
        agg = aggregate_variants(
            variants, listed_var_names=set(), path_input_registry=registry
        )
        # path_inputs[name]["functions"] now holds (FnKey, param_name) tuples
        f1_key = _fkey("f1", inputs={"path": pi_json})
        f2_key = _fkey("f2", inputs={"path": pi_json})
        assert agg.path_inputs["path"]["functions"] == {
            (f1_key, "path"),
            (f2_key, "path"),
        }

    def test_listed_var_names_added(self):
        agg = aggregate_variants([], listed_var_names={"ExtraVar"})
        assert "ExtraVar" in agg.all_var_types

    def test_fn_variants_map_populated(self):
        variants = [_variant("f", "Out", constants={"k": 1})]
        agg = aggregate_variants(variants, listed_var_names=set())
        fkey = _fkey("f", constants={"k": 1})
        assert len(agg.fn_variants_map[fkey]) == 1
        assert agg.fn_variants_map[fkey][0]["constants"] == {"k": 1}

    def test_empty_variants(self):
        agg = aggregate_variants([], listed_var_names=set())
        assert agg.all_var_types == set()

    def test_pathinput_only_function_registered_in_fn_input_params(self):
        """A PathInput-only function still gets a FnKey entry."""
        pi_json = json.dumps({"__type": "PathInput", "template": "{subject}/raw.csv"})
        variants = [_variant("loadFile", "Loaded", inputs={"filepath": pi_json})]
        agg = aggregate_variants(variants, listed_var_names=set())
        fkey = _fkey("loadFile", inputs={"filepath": pi_json})
        assert fkey in agg.fn_input_params
        assert agg.fn_input_params[fkey] == {}
        assert "Loaded" in agg.fn_outputs[fkey]

    def test_pathinput_only_function_with_constants(self):
        pi_json = json.dumps({"__type": "PathInput", "template": "{subject}/raw.csv"})
        variants = [
            _variant(
                "loadFile",
                "Loaded",
                inputs={"filepath": pi_json},
                constants={"hz": 100},
            )
        ]
        agg = aggregate_variants(variants, listed_var_names=set())
        fkey = _fkey("loadFile", inputs={"filepath": pi_json}, constants={"hz": 100})
        assert fkey in agg.fn_input_params
        assert agg.fn_input_params[fkey] == {}
        assert "hz" in agg.fn_constants[fkey]

    def test_mixed_pathinput_and_variable_inputs(self):
        pi_json = json.dumps({"__type": "PathInput", "template": "{subject}/raw.csv"})
        variants = [
            _variant("process", "Out", inputs={"filepath": pi_json, "signal": "Raw"})
        ]
        agg = aggregate_variants(variants, listed_var_names=set())
        fkey = _fkey("process", inputs={"filepath": pi_json, "signal": "Raw"})
        assert fkey in agg.fn_input_params
        assert agg.fn_input_params[fkey]["signal"] == "Raw"
        assert "filepath" not in agg.fn_input_params[fkey]

    def test_call_id_threaded_through_to_fn_keys(self):
        """Two call sites of the same fn produce two distinct FnKeys."""
        variants = [
            _variant("bp", "Out", constants={"hz": 10}),
            _variant("bp", "Out", constants={"hz": 50}),
        ]
        agg = aggregate_variants(variants, listed_var_names=set())
        keys = [k for k in agg.fn_input_params if k[0] == "bp"]
        assert len(keys) == 2
        # Distinct call_ids
        assert keys[0][1] != keys[1][1]

    def test_variant_missing_call_id_skipped(self):
        """Defensive: a variant lacking call_id is dropped (with a warning)."""
        v = _variant("f", "Out")
        v.pop("call_id")
        agg = aggregate_variants([v], listed_var_names=set())
        assert agg.fn_input_params == {}


# ---------------------------------------------------------------------------
# filter_hidden
# ---------------------------------------------------------------------------


class TestFilterHidden:
    def _agg(self):
        variants = [
            _variant(
                "bandpass", "Filtered", inputs={"signal": "Raw"}, constants={"hz": 20}
            ),
            _variant("normalize", "Normed", inputs={"signal": "Filtered"}),
        ]
        agg = aggregate_variants(variants, listed_var_names=set())
        bp_key = _fkey("bandpass", inputs={"signal": "Raw"}, constants={"hz": 20})
        agg.path_inputs["mypath"] = {
            "template": "{s}/f.csv",
            "functions": {(bp_key, "signal")},
        }
        return agg

    def test_hide_var_removes_from_all_var_types(self):
        agg = self._agg()
        filter_hidden(agg, {"var__Raw"})
        assert "Raw" not in agg.all_var_types

    def test_hide_var_removes_from_fn_input_params(self):
        agg = self._agg()
        bp_key = _fkey("bandpass", inputs={"signal": "Raw"}, constants={"hz": 20})
        filter_hidden(agg, {"var__Raw"})
        assert "signal" not in agg.fn_input_params.get(bp_key, {})

    def test_hide_var_removes_from_fn_outputs(self):
        agg = self._agg()
        bp_key = _fkey("bandpass", inputs={"signal": "Raw"}, constants={"hz": 20})
        filter_hidden(agg, {"var__Filtered"})
        assert "Filtered" not in agg.fn_outputs.get(bp_key, set())

    def test_hide_fn_removes_params_and_outputs(self):
        agg = self._agg()
        bp_key = _fkey("bandpass", inputs={"signal": "Raw"}, constants={"hz": 20})
        filter_hidden(agg, {fn_node_id(*bp_key)})
        assert bp_key not in agg.fn_input_params
        assert bp_key not in agg.fn_outputs
        assert bp_key not in agg.fn_constants

    def test_hide_legacy_fn_id_is_ignored(self):
        """Legacy ``fn__{name}`` IDs (no call_id) don't match composite FnKeys
        and are silently ignored — there is no single canonical node to hide."""
        agg = self._agg()
        bp_key = _fkey("bandpass", inputs={"signal": "Raw"}, constants={"hz": 20})
        filter_hidden(agg, {"fn__bandpass"})
        assert bp_key in agg.fn_input_params

    def test_hide_const_removes_from_const_counts(self):
        agg = self._agg()
        filter_hidden(agg, {"param__hz"})
        assert "hz" not in agg.const_counts
        assert "hz" not in agg.const_fns

    def test_hide_path_input(self):
        agg = self._agg()
        filter_hidden(agg, {"pathInput__mypath"})
        assert "mypath" not in agg.path_inputs

    def test_empty_hidden_ids_is_noop(self):
        agg = self._agg()
        before_vars = set(agg.all_var_types)
        filter_hidden(agg, set())
        assert agg.all_var_types == before_vars

    def test_removes_hidden_fn(self):
        """A hidden function node's id parses to its grouped key and drops out."""
        agg = self._agg()
        bp_key = _fkey("bandpass", inputs={"signal": "Raw"}, constants={"hz": 20})
        filter_hidden(agg, {fn_node_id(*bp_key)})
        assert bp_key not in agg.fn_input_params
        assert bp_key not in agg.fn_outputs

    # The `strip_var_type_values=False` tests that lived here are gone with the
    # flag: filter_hidden is display-only and runs after identity, so "hiding
    # must not change wiring_id" is pinned where identity is decided —
    # test_hidden_path_input_identity.TestHidingAnyNodeKeepsEveryOtherNodesIdentity
    # and its call-order guard (docs/claude/hidden-path-input-identity.md).


# ---------------------------------------------------------------------------
# build_variable_nodes
# ---------------------------------------------------------------------------


class TestBuildVariableNodes:
    def test_node_structure(self):
        nodes = build_variable_nodes(
            {"RawEMG"}, record_counts={"RawEMG": 4}, run_states={}
        )
        assert len(nodes) == 1
        n = nodes[0]
        assert n["id"] == "var__RawEMG"
        assert n["type"] == "variableNode"
        assert n["data"]["label"] == "RawEMG"
        assert n["data"]["total_records"] == 4

    def test_run_state_from_map(self):
        nodes = build_variable_nodes({"A"}, {}, run_states={"var__A": "pending"})
        assert nodes[0]["data"]["run_state"] == "pending"

    def test_default_run_state_green(self):
        nodes = build_variable_nodes({"A"}, {}, run_states={})
        assert nodes[0]["data"]["run_state"] == "green"

    def test_sorted_output(self):
        nodes = build_variable_nodes({"C", "A", "B"}, {}, {})
        labels = [n["data"]["label"] for n in nodes]
        assert labels == ["A", "B", "C"]

    def test_zero_records_when_missing(self):
        nodes = build_variable_nodes({"X"}, {}, {})
        assert nodes[0]["data"]["total_records"] == 0


# ---------------------------------------------------------------------------
# build_parameter_nodes
# ---------------------------------------------------------------------------


class TestBuildParameterNodes:
    def test_node_structure(self):
        const_counts = {"hz": {"10": 3, "20": 5}}
        nodes = build_parameter_nodes(const_counts, {"hz": Parameter(10, 20)})
        assert len(nodes) == 1
        n = nodes[0]
        assert n["id"] == "param__hz"
        assert n["type"] == "parameterNode"
        assert n["data"]["label"] == "hz"
        values = {v["value"] for v in n["data"]["values"]}
        assert values == {"10", "20"}

    def test_an_overwritten_value_is_not_shown(self):
        nodes = build_parameter_nodes({"hz": {"10": 3}}, {"hz": Parameter(99)})
        [value] = nodes[0]["data"]["values"]
        assert (value["value"], value["record_count"]) == ("99", 0)

    def test_matlabs_float_is_the_declared_integer(self):
        """MATLAB records 6.0 for a declared 6."""
        nodes = build_parameter_nodes({"hz": {"6.0": 3}}, {"hz": Parameter(6)})
        [value] = nodes[0]["data"]["values"]
        assert (value["value"], value["record_count"]) == ("6", 3)

    def test_undeclared_has_no_value_and_says_so(self):
        [node] = build_parameter_nodes({"hz": {"10": 3}})
        assert node["data"]["values"] == []
        assert node["data"]["not_declared"] is True

    def test_source_value_matching_existing_db_history_is_tagged_in_place(self):
        const_counts = {"hz": {"10": 3}}
        nodes = build_parameter_nodes(
            const_counts, source_parameters={"hz": Parameter(10)}
        )
        values = nodes[0]["data"]["values"]
        assert len(values) == 1
        assert values[0] == {
            "value": "10",
            "record_count": 3,
            "checked": True,
            "is_current_source_value": True,
        }

    def test_registry_only_constant_with_no_history_still_gets_a_node(self):
        nodes = build_parameter_nodes(
            {}, source_parameters={"hz": Parameter(5)}
        )
        assert len(nodes) == 1
        assert nodes[0]["id"] == "param__hz"
        assert nodes[0]["data"]["values"] == [
            {
                "value": "5",
                "record_count": 0,
                "checked": True,
                "is_current_source_value": True,
            }
        ]

    def test_no_hidden_values_defaults_checked_true(self):
        const_counts = {"hz": {"10": 3}}
        nodes = build_parameter_nodes(const_counts, {"hz": Parameter(10)})
        [value] = nodes[0]["data"]["values"]
        assert value["checked"] is True

    def test_hidden_value_reported_unchecked(self):
        const_counts = {"hz": {"10": 3, "20": 1}}
        nodes = build_parameter_nodes(
            const_counts, {"hz": Parameter(10, 20)}, hidden_values={"hz": {"10"}}
        )
        values = {v["value"]: v["checked"] for v in nodes[0]["data"]["values"]}
        assert values == {"10": False, "20": True}

    def test_hidden_pending_value_reported_unchecked(self):
        nodes = build_parameter_nodes(
            {"hz": {"5": 1}},
            source_parameters={"hz": Parameter(5, 99)},
            hidden_values={"hz": {"99"}},
        )
        values = {v["value"]: v["checked"] for v in nodes[0]["data"]["values"]}
        assert values == {"5": True, "99": False}

    def test_hidden_new_source_value_reported_unchecked(self):
        nodes = build_parameter_nodes(
            {},
            source_parameters={"hz": Parameter(5)},
            hidden_values={"hz": {"5"}},
        )
        values = nodes[0]["data"]["values"]
        assert values[0]["checked"] is False
        assert values[0]["is_current_source_value"] is True


class TestParameterNodeSourceLocation:
    """source_file/source_line/declared_in_entities_file power the canvas
    context menu's "Refresh from file" / "Open source" actions (see
    docs/claude/entity-editability-model.md and PipelineDAG.tsx's
    onNodeContextMenu)."""

    def test_declared_in_entities_file_when_source_matches(self):
        p = Parameter(5)
        p.source_file = "/proj/src/scistack_entities.toml"
        p.source_line = 12
        nodes = build_parameter_nodes(
            {},
            source_parameters={"hz": p},
            entities_file="/proj/src/scistack_entities.toml",
        )
        data = nodes[0]["data"]
        assert data["source_file"] == "/proj/src/scistack_entities.toml"
        assert data["source_line"] == 12
        assert data["declared_in_entities_file"] is True

    def test_not_declared_in_entities_file_when_source_is_a_legacy_module(self):
        # Legacy .py-declared Parameter: source_file points elsewhere, so a
        # reload of the entities file wouldn't change this value — the GUI
        # must not offer "Refresh from file" for it.
        p = Parameter(5)
        p.source_file = "/proj/src/params.py"
        p.source_line = 42
        nodes = build_parameter_nodes(
            {},
            source_parameters={"hz": p},
            entities_file="/proj/src/scistack_entities.toml",
        )
        data = nodes[0]["data"]
        assert data["source_file"] == "/proj/src/params.py"
        assert data["source_line"] == 42
        assert data["declared_in_entities_file"] is False

    def test_no_entities_file_configured_is_never_declared_in_it(self):
        p = Parameter(5)
        p.source_file = "/proj/src/scistack_entities.toml"
        p.source_line = 12
        nodes = build_parameter_nodes(
            {}, source_parameters={"hz": p}, entities_file=None
        )
        assert nodes[0]["data"]["declared_in_entities_file"] is False

    def test_db_only_value_with_no_current_source_gets_no_location(self):
        # A const with DB history but no matching entry in source_parameters
        # (declaration was removed / never in this scan) -- see
        # build_parameter_nodes' own "DB is the record of what actually
        # ran" comment for why the node still exists.
        nodes = build_parameter_nodes(
            {"hz": {"10": 3}},
            source_parameters={},
            entities_file="/proj/src/scistack_entities.toml",
        )
        data = nodes[0]["data"]
        assert data["source_file"] is None
        assert data["source_line"] is None
        assert data["declared_in_entities_file"] is False


class TestGeneratedValueGroups:
    """Values written in one go by the panel's "Replace values" collapse to
    ONE row with a compact label and one checkbox. Values added individually
    are untouched by any of this — that is the whole point of the split."""

    RANGE = {
        "kind": "range",
        "spec": {"start": 0, "end": 6, "step": 2},
        "values": ["0", "2", "4", "6"],
    }

    def test_collapses_to_one_row_with_a_label(self):
        nodes = build_parameter_nodes(
            {},
            source_parameters={"hz": Parameter(0, 2, 4, 6)},
            value_groups={"hz": self.RANGE},
        )
        values = nodes[0]["data"]["values"]
        assert len(values) == 1
        assert values[0]["kind"] == "generated"
        assert values[0]["value"] == "0:2:6 — 4 values"
        assert values[0]["members"] == ["0", "2", "4", "6"]
        assert values[0]["is_current_source_value"] is True

    def test_record_counts_are_summed_across_members(self):
        nodes = build_parameter_nodes(
            {"hz": {"0": 3, "2": 4, "4": 0, "6": 1}},
            source_parameters={"hz": Parameter(0, 2, 4, 6)},
            value_groups={"hz": self.RANGE},
        )
        assert nodes[0]["data"]["values"][0]["record_count"] == 8

    def test_one_hidden_member_unchecks_the_whole_set(self):
        nodes = build_parameter_nodes(
            {},
            source_parameters={"hz": Parameter(0, 2, 4, 6)},
            hidden_values={"hz": {"4"}},
            value_groups={"hz": self.RANGE},
        )
        assert nodes[0]["data"]["values"][0]["checked"] is False

    def test_individually_added_value_stays_its_own_row(self):
        """Adding a value after generating leaves the set intact: one group
        row, plus the extra value rendered exactly as it always was."""
        nodes = build_parameter_nodes(
            {},
            source_parameters={"hz": Parameter(0, 2, 4, 6, 99)},
            value_groups={"hz": self.RANGE},
        )
        values = nodes[0]["data"]["values"]
        assert len(values) == 2
        assert values[0]["kind"] == "generated"
        assert values[1] == {
            "value": "99",
            "record_count": 0,
            "checked": True,
            "is_current_source_value": True,
        }

    def test_stale_group_is_ignored_and_every_value_renders_individually(self):
        """A member removed from source (a hand edit, or the panel's ×)
        makes the grouping stale. Source is the truth for which values
        exist, so the group must never mask a value that is really
        declared — or keep claiming one that is not."""
        nodes = build_parameter_nodes(
            {},
            source_parameters={"hz": Parameter(0, 2, 6)},  # "4" is gone
            value_groups={"hz": self.RANGE},
        )
        values = nodes[0]["data"]["values"]
        assert [v["value"] for v in values] == ["0", "2", "6"]
        assert all("kind" not in v for v in values)

    def test_no_group_leaves_values_exactly_as_before(self):
        with_group = build_parameter_nodes(
            {"hz": {"10": 3}}, value_groups={}
        )
        without = build_parameter_nodes({"hz": {"10": 3}})
        assert with_group == without

    def test_list_generation_label_shows_members(self):
        from scistack_gui.domain.graph_builder import render_value_group_label

        assert (
            render_value_group_label("list", {"members": [1, 2, 5, 10]}, 4)
            == "1, 2, 5, 10"
        )

    def test_long_list_label_truncates_with_a_count(self):
        from scistack_gui.domain.graph_builder import render_value_group_label

        label = render_value_group_label("list", {"members": list(range(12))}, 12)
        assert label == "0, 1, 2, 3, 4, 5 — 12 values"

    def test_whole_floats_render_without_a_trailing_zero(self):
        from scistack_gui.domain.graph_builder import render_value_group_label

        label = render_value_group_label(
            "range", {"start": 0.0, "end": 20.0, "step": 2.0}, 11
        )
        assert label == "0:2:20 — 11 values"


class TestParameterMerge:
    """One Parameter class, one node kind (D6). A Parameter keeps its id,
    type and position whatever its value count -- adding a value is adding
    an argument, never a change of form."""

    def test_multi_value_parameter_renders_as_a_parameter_node(self):
        nodes = build_parameter_nodes(
            {}, source_parameters={"hz": Parameter(1, 2)}
        )
        assert len(nodes) == 1
        assert nodes[0]["type"] == "parameterNode"
        assert nodes[0]["id"] == "param__hz"

    def test_one_and_many_values_share_one_id(self):
        """The id must not encode the value count, or adding a second value
        would move the node."""
        one = build_parameter_nodes({}, source_parameters={"hz": Parameter(1)})
        many = build_parameter_nodes(
            {}, source_parameters={"hz": Parameter(1, 2)}
        )
        assert one[0]["id"] == many[0]["id"] == "param__hz"
        assert one[0]["type"] == many[0]["type"] == "parameterNode"

    def test_all_declared_values_badged_as_current_source(self):
        nodes = build_parameter_nodes(
            {}, source_parameters={"hz": Parameter(10, 20)}
        )
        values = nodes[0]["data"]["values"]
        assert [v["value"] for v in values] == ["10", "20"]
        assert all(v["is_current_source_value"] for v in values)

    def test_multi_value_parameter_has_per_value_checkboxes(self):
        """The old build_sweep_nodes emitted no `checked` at all, so sweeps
        had no persisted include/exclude. Every Parameter value has one now,
        whatever the count."""
        nodes = build_parameter_nodes(
            {},
            source_parameters={"hz": Parameter(10, 20)},
            hidden_values={"hz": {"20"}},
        )
        values = {v["value"]: v["checked"] for v in nodes[0]["data"]["values"]}
        assert values == {"10": True, "20": False}


# ---------------------------------------------------------------------------
# resolve_path_input_name / path_input_display / seed_undiscovered_path_inputs
# ---------------------------------------------------------------------------


class TestPathInputDisplay:
    def test_bare_path_input(self):
        display = path_input_display(PathInput("{s}/f.csv", root_folder="/data", name="{s}/f.csv"))
        assert display == {
            "template": "{s}/f.csv",
            "root_folder": "/data",
            "aliases": {},
            "key_regex": {},
            "alternate_templates": [],
        }

    def test_each_of_path_inputs_first_is_primary(self):
        from scifor import EachOf

        obj = EachOf(PathInput("{s}/a.csv", name="{s}/a.csv"), PathInput("{s}/b.csv", root_folder="/x", name="{s}/a.csv"))
        display = path_input_display(obj)
        assert display["template"] == "{s}/a.csv"
        assert display["alternate_templates"] == [
            {"template": "{s}/b.csv", "root_folder": "/x", "aliases": {}, "key_regex": {}}
        ]


class TestResolvePathInputName:
    def test_matches_registry_by_content(self):
        registry = {"RAW_EMG": PathInput("{s}/f.csv", root_folder="/data", name="{s}/f.csv")}
        name, display = resolve_path_input_name(
            {"template": "{s}/f.csv", "root_folder": "/data"}, registry
        )
        assert name == "RAW_EMG"
        assert display["template"] == "{s}/f.csv"

    def test_falls_back_to_unresolved_key_on_no_match(self):
        name, display = resolve_path_input_name(
            {"template": "{s}/f.csv", "root_folder": None}, {}
        )
        assert name == "__unresolved__:{s}/f.csv"
        assert display["template"] == "{s}/f.csv"

    def test_recorded_history_reattaches_an_overwritten_template(self):
        """D7: after a GUI template edit, a run recorded against the OLD
        template must still resolve to the node instead of detaching into
        __unresolved__."""
        registry = {"RAW": PathInput("new.csv", name="new.csv")}
        history = {("old.csv", None): "RAW"}

        name, display = resolve_path_input_name(
            {"template": "old.csv", "root_folder": None}, registry, history
        )

        assert name == "RAW"
        # Display comes from the CURRENT declaration — the node shows what
        # source says now, while keeping its history attached.
        assert display["template"] == "new.csv"

    def test_live_registry_wins_over_history(self):
        registry = {"RAW": PathInput("old.csv", name="old.csv")}
        history = {("old.csv", None): "SOMETHING_ELSE"}

        name, _ = resolve_path_input_name(
            {"template": "old.csv", "root_folder": None}, registry, history
        )

        assert name == "RAW"

    def test_history_for_a_removed_declaration_still_unresolved(self):
        """History only re-attributes to a name that still EXISTS — a deleted
        declaration has no node to attach to."""
        history = {("old.csv", None): "GONE"}

        name, _ = resolve_path_input_name(
            {"template": "old.csv", "root_folder": None}, {}, history
        )

        assert name == "__unresolved__:old.csv"

    def test_root_folder_distinguishes_history_entries(self):
        registry = {"RAW": PathInput("new.csv", name="new.csv")}
        history = {("old.csv", "/data"): "RAW"}

        assert resolve_path_input_name(
            {"template": "old.csv", "root_folder": "/data"}, registry, history
        )[0] == "RAW"
        assert resolve_path_input_name(
            {"template": "old.csv", "root_folder": None}, registry, history
        )[0].startswith("__unresolved__")


class TestResolvePathInputNameProjectRoot:
    """A run recorded with the project root as its ``root_folder`` belongs to
    the rootless declaration that produced it.

    Generated MATLAB commands used to substitute the project root for a missing
    ``root_folder``, so the run went into the DB under a key its own
    declaration does not have and the canvas grew an ``__unresolved__`` ghost
    node beside the real one after the first successful run. The generator no
    longer does that, but those rows are permanent — see
    ``.claude/plan-pathinput-unresolved-after-run.md``.
    """

    ROOT = "/projects/myexp"

    def test_project_rooted_history_attributes_to_rootless_declaration(self):
        registry = {"delsysEMG": PathInput("data/10MWT_{pass}.mat", name="data/10MWT_{pass}.mat")}

        name, display = resolve_path_input_name(
            {"template": "data/10MWT_{pass}.mat", "root_folder": self.ROOT},
            registry,
            None,
            self.ROOT,
        )

        assert name == "delsysEMG"
        # The declaration is still the display authority: rootless is what
        # source says, and what the next run will record.
        assert display["root_folder"] is None

    def test_a_different_root_is_still_unresolved(self):
        """Only the project root is equivalent to no root. Another absolute
        root is a genuinely different input and must not be absorbed."""
        registry = {"delsysEMG": PathInput("data/10MWT_{pass}.mat", name="data/10MWT_{pass}.mat")}

        name, _ = resolve_path_input_name(
            {"template": "data/10MWT_{pass}.mat", "root_folder": "/somewhere/else"},
            registry,
            None,
            self.ROOT,
        )

        assert name.startswith("__unresolved__")

    def test_exact_match_still_wins(self):
        """A declaration that really does declare the project root as its root
        must win over the rootless one — the normalization is a fallback."""
        registry = {
            "ROOTLESS": PathInput("data/f.csv", name="data/f.csv"),
            "ROOTED": PathInput("data/f.csv", root_folder=self.ROOT, name="data/f.csv"),
        }

        name, _ = resolve_path_input_name(
            {"template": "data/f.csv", "root_folder": self.ROOT},
            registry,
            None,
            self.ROOT,
        )

        assert name == "ROOTED"

    def test_unnormalized_root_still_matches(self):
        registry = {"delsysEMG": PathInput("data/f.csv", name="data/f.csv")}

        name, _ = resolve_path_input_name(
            {"template": "data/f.csv", "root_folder": f"{self.ROOT}/./"},
            registry,
            None,
            self.ROOT,
        )

        assert name == "delsysEMG"

    def test_project_rooted_history_reaches_the_name_history_table(self):
        """The two repair paths compose: a template edited in the GUI *and*
        recorded under the injected root still finds its node."""
        registry = {"RAW": PathInput("new.csv", name="new.csv")}
        history = {("old.csv", None): "RAW"}

        name, _ = resolve_path_input_name(
            {"template": "old.csv", "root_folder": self.ROOT},
            registry,
            history,
            self.ROOT,
        )

        assert name == "RAW"

    def test_no_project_root_leaves_behavior_unchanged(self):
        """Callers that pass no project root keep the old three-strategy
        behavior — there is nothing to normalize against."""
        registry = {"delsysEMG": PathInput("data/f.csv", name="data/f.csv")}

        name, _ = resolve_path_input_name(
            {"template": "data/f.csv", "root_folder": self.ROOT}, registry
        )

        assert name.startswith("__unresolved__")

    def test_convert_scidb_path_inputs_passes_the_root_through(self):
        """The shared converter must resolve the same name its callers'
        hidden-edge-id lookups expect — the root has to reach it."""
        from scistack_gui.domain.graph_builder import convert_scidb_path_inputs

        result = convert_scidb_path_inputs(
            {
                "spec": {
                    "template": "data/f.csv",
                    "root_folder": self.ROOT,
                    "functions": [(("load_file", "call1"), "filepath")],
                }
            },
            {"delsysEMG": PathInput("data/f.csv", name="data/f.csv")},
            None,
            self.ROOT,
        )

        assert list(result) == ["delsysEMG"]


class TestSeedUndiscoveredPathInputs:
    def test_adds_registry_entries_with_no_history(self):
        result = seed_undiscovered_path_inputs(
            {}, {"newpath": PathInput("{s}/x.csv", name="{s}/x.csv")}
        )
        assert "newpath" in result
        assert result["newpath"]["functions"] == set()

    def test_does_not_overwrite_existing_entry(self):
        path_inputs = {
            "p": {"template": "existing", "root_folder": None, "functions": set()}
        }
        seed_undiscovered_path_inputs(path_inputs, {"p": PathInput("{s}/new.csv", name="{s}/new.csv")})
        # Already has DB-history-derived data — not clobbered by the seed step.
        assert path_inputs["p"]["template"] == "existing"


# ---------------------------------------------------------------------------
# build_path_input_nodes
# ---------------------------------------------------------------------------


class TestBuildPathInputNodes:
    def test_node_structure(self):
        path_inputs = {
            "mypath": {
                "template": "{s}/f.csv",
                "root_folder": "/data",
                "functions": set(),
            }
        }
        nodes = build_path_input_nodes(path_inputs)
        assert len(nodes) == 1
        n = nodes[0]
        assert n["id"] == "pathInput__mypath"
        assert n["type"] == "pathInputNode"
        assert n["data"]["template"] == "{s}/f.csv"
        assert n["data"]["root_folder"] == "/data"


# ---------------------------------------------------------------------------
# build_function_nodes
# ---------------------------------------------------------------------------


class TestBuildFunctionNodes:
    BP_CID = _cid("bp-test")
    BP_KEY = ("bandpass", BP_CID)
    BP_NODE = f"fn__bandpass__{BP_CID}"

    def _make(self, **overrides):
        defaults = {
            "fn_input_params": {self.BP_KEY: {"signal": "Raw"}},
            "fn_outputs": {self.BP_KEY: {"Filtered"}},
            "fn_constants": {self.BP_KEY: {"hz"}},
            "fn_variants_map": {self.BP_KEY: []},
            "fn_params_map": {"bandpass": ["signal", "hz"]},
            "run_states": {self.BP_NODE: "green"},
            "matlab_functions": set(),
            "saved_configs": {"bandpass": None},
        }
        defaults.update(overrides)
        return build_function_nodes(**defaults)

    def test_node_structure(self):
        nodes = self._make()
        assert len(nodes) == 1
        n = nodes[0]
        assert n["id"] == self.BP_NODE
        assert n["type"] == "functionNode"
        assert n["data"]["label"] == "bandpass"
        assert n["data"]["call_id"] == self.BP_CID

    def test_run_state_applied(self):
        nodes = self._make(run_states={self.BP_NODE: "pending"})
        assert nodes[0]["data"]["run_state"] == "pending"

    def test_matlab_language_flag(self):
        nodes = self._make(matlab_functions={"bandpass"})
        assert nodes[0]["data"]["language"] == "matlab"

    def test_non_matlab_has_no_language_flag(self):
        nodes = self._make()
        assert "language" not in nodes[0]["data"]

    def test_saved_config_applied(self):
        nodes = self._make(
            saved_configs={"bandpass": {"schemaSelection": {"include": [[["subject", "1"]]]}}}
        )
        assert nodes[0]["data"]["schemaSelection"] == {"include": [[["subject", "1"]]]}

    def test_unknown_param_filled_with_empty_string(self):
        nodes = self._make(
            fn_input_params={self.BP_KEY: {"signal": "Raw"}},
            fn_constants={},
            fn_params_map={"bandpass": ["signal", "low_hz"]},
        )
        assert nodes[0]["data"]["input_params"].get("low_hz") == ""

    def test_output_types_sorted(self):
        nodes = self._make(fn_outputs={self.BP_KEY: {"C", "A", "B"}})
        assert nodes[0]["data"]["output_types"] == ["A", "B", "C"]

    def test_constant_params_ordered_by_signature_not_alphabetically(self):
        # Regression: compute_rolling_vo2(signal, window_seconds, sample_interval)
        # — alphabetical sort would put sample_interval before window_seconds,
        # flipping the order from what the manual (pre-run) node showed.
        nodes = self._make(
            fn_constants={self.BP_KEY: {"window_seconds", "sample_interval"}},
            fn_params_map={"bandpass": ["signal", "window_seconds", "sample_interval"]},
        )
        assert nodes[0]["data"]["constant_params"] == [
            "window_seconds",
            "sample_interval",
        ]

    def test_input_params_ordered_by_signature_not_alphabetically(self):
        nodes = self._make(
            fn_input_params={self.BP_KEY: {"zeta": "Z", "alpha": "A"}},
            fn_constants={},
            fn_params_map={"bandpass": ["zeta", "alpha"]},
        )
        assert list(nodes[0]["data"]["input_params"].keys()) == ["zeta", "alpha"]

    def test_two_call_sites_produce_two_nodes(self):
        cid_a, cid_b = _cid("a"), _cid("b")
        ka, kb = ("bandpass", cid_a), ("bandpass", cid_b)
        nodes = build_function_nodes(
            fn_input_params={ka: {"signal": "Raw"}, kb: {"signal": "Raw"}},
            fn_outputs={ka: {"Filtered"}, kb: {"Filtered"}},
            fn_constants={ka: {"hz"}, kb: {"hz"}},
            fn_variants_map={
                ka: [{"constants": {"hz": 20}}],
                kb: [{"constants": {"hz": 50}}],
            },
            fn_params_map={"bandpass": ["signal", "hz"]},
            run_states={
                f"fn__bandpass__{cid_a}": "green",
                f"fn__bandpass__{cid_b}": "red",
            },
            matlab_functions=set(),
            saved_configs={"bandpass": None},
        )
        ids = {n["id"] for n in nodes}
        assert ids == {f"fn__bandpass__{cid_a}", f"fn__bandpass__{cid_b}"}
        states = {n["id"]: n["data"]["run_state"] for n in nodes}
        assert states[f"fn__bandpass__{cid_a}"] == "green"
        assert states[f"fn__bandpass__{cid_b}"] == "red"

    def test_unrecorded_param_keeps_its_signature_slot(self):
        # Regression 2026-10-21: the fill-in ran AFTER the sort, so an
        # argument the DB never recorded was appended last.
        nodes = self._make(
            fn_input_params={self.BP_KEY: {"c": "C"}},
            fn_constants={},
            fn_params_map={"bandpass": ["a", "b", "c"]},
        )
        assert list(nodes[0]["data"]["input_params"]) == ["a", "b", "c"]


# ---------------------------------------------------------------------------
# input_port_order / assign_input_ports
# ---------------------------------------------------------------------------


class TestInputPorts:
    """One order for a function node's input ports, whatever feeds each one.

    Regression 2026-10-21: load_xsens_one_file(xsens_file_path, col_names,
    sheet_name) drew col_names third — it was Parameter-fed, and the node drew
    every variable-fed/unwired port before any Parameter-fed one.
    """

    SIG = ["xsens_file_path", "col_names", "sheet_name"]
    ARGS = [Argument(n, inspect.Parameter.POSITIONAL_OR_KEYWORD) for n in SIG]

    def _node(self, input_params, constant_params, label="load_xsens_one_file"):
        return {
            "id": f"fn__{label}__abc",
            "type": "functionNode",
            "data": {
                "label": label,
                "input_params": input_params,
                "constant_params": constant_params,
            },
        }

    def test_order_is_signature_then_alphabetical(self):
        assert input_port_order(["b", "a"], {"z", "a", "y", "b"}) == ["b", "a", "y", "z"]

    def test_parameter_fed_port_stays_in_the_middle(self):
        node = self._node({"xsens_file_path": "", "sheet_name": ""}, ["col_names"])
        assign_input_ports([node], {"load_xsens_one_file": self.ARGS})
        assert node["data"]["input_ports"] == self.SIG
        assert node["data"]["constant_params"] == ["col_names"]
        # Parameter-fed ports never become variable inputs.
        assert "col_names" not in node["data"]["input_params"]

    def test_overlay_added_param_is_reordered(self):
        # The manual-edge overlay appends keys to input_params after
        # build_function_nodes sorted it.
        node = self._node({"sheet_name": "", "xsens_file_path": ""}, [])
        node["data"]["input_params"]["col_names"] = "ColNames"
        assign_input_ports([node], {"load_xsens_one_file": self.ARGS})
        assert node["data"]["input_ports"] == self.SIG
        assert list(node["data"]["input_params"]) == self.SIG
        assert node["data"]["input_params"]["col_names"] == "ColNames"

    def test_missing_signature_param_gets_an_unwired_port(self):
        node = self._node({"xsens_file_path": ""}, ["col_names"])
        assign_input_ports([node], {"load_xsens_one_file": self.ARGS})
        assert node["data"]["input_ports"] == self.SIG
        assert node["data"]["input_params"]["sheet_name"] == ""

    def test_an_argument_the_function_no_longer_takes_has_no_port(self):
        """parse_df_rom(df, group_column_name) became parse_df_rom(df) and kept
        drawing group_column_name from its history (2026-12-17)."""
        node = self._node({"gone_var": "S", "xsens_file_path": ""}, ["col_names", "gone_param"])
        assign_input_ports([node], {"load_xsens_one_file": self.ARGS})
        assert node["data"]["input_ports"] == self.SIG
        assert list(node["data"]["input_params"]) == ["xsens_file_path", "sheet_name"]
        assert node["data"]["constant_params"] == ["col_names"]

    def test_glue_nodes_get_ports_other_nodes_do_not(self):
        glue = {
            "id": "var__glue_x__1",
            "type": "glueNode",
            "data": {"label": "glue_x", "input_params": {"b": "", "a": ""}},
        }
        var = {"id": "var__X", "type": "variableNode", "data": {"label": "X"}}
        assert assign_input_ports([glue, var], {"glue_x": _required("a", "b")}) == 1
        assert glue["data"]["input_ports"] == ["a", "b"]
        assert "input_ports" not in var["data"]


def _required(*names):
    return [Argument(n, inspect.Parameter.POSITIONAL_OR_KEYWORD) for n in names]


def _read_csv_like():
    """A many-argument loader: one required argument, the rest defaulted."""
    P = inspect.Parameter
    return [
        Argument("filepath_or_buffer", P.POSITIONAL_OR_KEYWORD),
        Argument("sep", P.KEYWORD_ONLY, ","),
        Argument("header", P.KEYWORD_ONLY, "infer"),
        Argument("usecols", P.KEYWORD_ONLY, None),
        Argument("kwargs", P.VAR_KEYWORD),
        Argument("_internal", P.KEYWORD_ONLY, 0),
    ]


class TestOptionalPorts:
    """plan-optional-argument-ports: a node draws required and fed arguments;
    every other defaulted one waits behind "+ argument" (port_visibility)."""

    def _node(self, input_params=None, constant_params=None, node_id="fn__read_csv__1", **data):
        return {
            "id": node_id,
            "type": "functionNode",
            "data": {
                "label": "pandas.read_csv",
                "input_params": dict(input_params or {}),
                "constant_params": list(constant_params or []),
                **data,
            },
        }

    def _assign(self, node, fed=None):
        assign_input_ports([node], {"pandas.read_csv": _read_csv_like()}, fed)
        return node["data"]

    def test_fresh_node_shows_only_the_required_argument(self):
        data = self._assign(self._node({"filepath_or_buffer": "", "sep": "", "header": ""}))
        assert data["input_ports"] == ["filepath_or_buffer"]
        assert [o["name"] for o in data["optional_ports"]] == ["sep", "header", "usecols", "kwargs"]
        assert data["optional_ports"][0] == {"name": "sep", "default": "','"}
        # The Inputs panel lists exactly the drawn ports.
        assert list(data["input_params"]) == ["filepath_or_buffer"]

    def test_private_arguments_are_never_offered(self):
        data = self._assign(self._node())
        assert "_internal" not in data["input_ports"]
        assert "_internal" not in [o["name"] for o in data["optional_ports"]]

    def test_parameter_fed_argument_is_shown(self):
        data = self._assign(self._node(constant_params=["sep"]))
        assert data["input_ports"] == ["filepath_or_buffer", "sep"]
        assert "sep" not in [o["name"] for o in data["optional_ports"]]

    def test_drawn_edge_shows_the_argument(self):
        node = self._node()
        data = self._assign(node, fed={node["id"]: {"header"}})
        assert data["input_ports"] == ["filepath_or_buffer", "header"]

    def test_edge_onto_another_node_does_not_count(self):
        data = self._assign(self._node(), fed={"fn__other__2": {"header"}})
        assert data["input_ports"] == ["filepath_or_buffer"]

    def test_variable_fed_argument_is_shown(self):
        data = self._assign(self._node({"usecols": "Cols"}))
        assert data["input_ports"] == ["filepath_or_buffer", "usecols"]
        assert data["input_params"]["usecols"] == "Cols"

    def test_column_selection_shows_the_argument(self):
        node = self._node(columnSelections={"usecols": {"columns": ["a"], "iterate": False}})
        assert self._assign(node)["input_ports"] == ["filepath_or_buffer", "usecols"]

    def test_revealed_argument_is_shown_in_signature_order(self):
        data = self._assign(self._node(shownArguments=["usecols", "sep"]))
        assert data["input_ports"] == ["filepath_or_buffer", "sep", "usecols"]
        assert [o["name"] for o in data["optional_ports"]] == ["header", "kwargs"]

    def test_unknown_signature_shows_everything_it_has(self):
        node = self._node({"a": "", "b": "B"}, ["c"], label="mystery")
        assign_input_ports([node], {"mystery": None})
        assert node["data"]["input_ports"] == ["a", "b", "c"]
        assert node["data"]["optional_ports"] == []

    def test_required_only_signature_hides_nothing(self):
        node = self._node(label="matlab_fn")
        assign_input_ports([node], {"matlab_fn": _required("x", "y")})
        assert node["data"]["input_ports"] == ["x", "y"]
        assert node["data"]["optional_ports"] == []

    def test_a_name_outside_the_signature_stays_shown_with_kwargs(self):
        data = self._assign(self._node({"stale": "S"}))
        assert data["input_ports"] == ["filepath_or_buffer", "stale"]

    def test_port_visibility_matches_assign_for_a_dropped_node(self):
        """The drop path (get_function_full_info) and the canvas use one rule."""
        ports, optional = port_visibility(_read_csv_like(), {}, [], set())
        data = self._assign(self._node())
        assert ports == data["input_ports"]
        assert optional == data["optional_ports"]


# ---------------------------------------------------------------------------
# build_edges
# ---------------------------------------------------------------------------


class TestBuildEdges:
    F_CID = _cid("f-call")
    F_KEY = ("f", F_CID)
    F_NODE = f"fn__f__{F_CID}"

    def test_var_to_fn_edge(self):
        edges = build_edges(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={self.F_KEY: set()},
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
        )
        assert any(
            e["source"] == "var__Raw" and e["target"] == self.F_NODE for e in edges
        )

    def test_fn_to_var_edge(self):
        edges = build_edges(
            fn_input_params={},
            fn_outputs={self.F_KEY: {"Out"}},
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
        )
        assert any(
            e["source"] == self.F_NODE and e["target"] == "var__Out" for e in edges
        )

    def test_const_to_fn_edge(self):
        edges = build_edges(
            fn_input_params={},
            fn_outputs={},
            const_fns={"hz": {self.F_KEY}},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
        )
        assert any(
            e["source"] == "param__hz" and e["target"] == self.F_NODE for e in edges
        )

    def test_path_input_to_fn_edge(self):
        edges = build_edges(
            fn_input_params={},
            fn_outputs={},
            const_fns={},
            path_inputs={
                "mypath": {
                    "template": "",
                    "root_folder": None,
                    "functions": {(self.F_KEY, "filepath")},
                }
            },
            manual_edges=[],
            hidden_ids=set(),
        )
        assert any(
            e["source"] == "pathInput__mypath"
            and e["target"] == self.F_NODE
            and e["targetHandle"] == "in__filepath"
            for e in edges
        )

    def test_manual_edge_included(self):
        me = {
            "id": "manual-1",
            "source": "uuid-var",
            "target": self.F_NODE,
            "sourceHandle": "",
            "targetHandle": "in__x",
        }
        edges = build_edges({}, {}, {}, {}, [me], set())
        assert any(e["id"] == "manual-1" for e in edges)

    def test_manual_edge_skipped_if_hidden(self):
        me = {
            "id": "manual-1",
            "source": "uuid-var",
            "target": self.F_NODE,
            "sourceHandle": "",
            "targetHandle": "",
        }
        edges = build_edges({}, {}, {}, {}, [me], hidden_ids={"uuid-var"})
        assert not any(e["id"] == "manual-1" for e in edges)

    @pytest.mark.parametrize("drawn", [False, True])
    def test_one_variable_into_two_inputs_is_two_edges(self, drawn):
        """One per argument, from history alone or beside the user's own rows
        for the same lines. Until 2026-12-21 one was drawn for all of them."""
        manual = [
            {"id": f"manual__{p}", "source": "var__Raw::pipe_x", "target": self.F_NODE,
             "targetHandle": f"in__{p}"}
            for p in ("a", "b") if drawn
        ]
        edges = build_edges(
            fn_input_params={self.F_KEY: {"a": "Raw", "b": "Raw"}},
            fn_outputs={},
            const_fns={},
            path_inputs={},
            manual_edges=manual,
            hidden_ids=set(),
        )
        assert sorted(e["targetHandle"] for e in edges) == ["in__a", "in__b"]

    def test_hiding_one_of_two_lines_keeps_the_other(self):
        edges = build_edges(
            fn_input_params={self.F_KEY: {"a": "Raw", "b": "Raw"}},
            fn_outputs={},
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
            hidden_edge_ids={connection_id("var__Raw", self.F_NODE, "in__a")},
        )
        assert [e["targetHandle"] for e in edges] == ["in__b"]

    def test_a_drawn_row_without_a_port_is_the_history_line(self):
        edges = build_edges(
            fn_input_params={self.F_KEY: {"a": "Raw"}},
            fn_outputs={},
            const_fns={},
            path_inputs={},
            manual_edges=[{"id": "manual__old", "source": "var__Raw", "target": self.F_NODE}],
            hidden_ids=set(),
        )
        assert [e["targetHandle"] for e in edges] == ["in__a"]

    def test_manual_edge_not_duplicated_if_already_in_db_edges(self):
        edge_id = connection_id("var__Raw", self.F_NODE, "in__signal")
        edges = build_edges(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            const_fns={},
            path_inputs={},
            manual_edges=[
                {
                    "id": edge_id,
                    "source": "var__Raw",
                    "target": self.F_NODE,
                    "sourceHandle": "",
                    "targetHandle": "in__signal",
                }
            ],
            hidden_ids=set(),
        )
        matching = [e for e in edges if e["id"] == edge_id]
        assert len(matching) == 1

    def test_manual_edge_superseded_by_db_edge_for_same_connection(self):
        """A manual edge keeps its random ``manual__xxxx`` id forever, and
        graduation rewrites its endpoints onto the DB-derived node ids — so it
        describes the same connection as an ``e__...`` edge while never
        colliding by id. Both used to render: 4 edges for 2 connections
        (examples/vo2max/scidb.model.log), and deleting one left its twin.
        """
        edges = build_edges(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={self.F_KEY: {"Out"}},
            const_fns={},
            path_inputs={},
            manual_edges=[
                {
                    "id": "manual__u0cfjq",
                    "source": "var__Raw",
                    "target": self.F_NODE,
                    "sourceHandle": "",
                    "targetHandle": "in__signal",
                },
                {
                    "id": "manual__n6rg9z",
                    "source": self.F_NODE,
                    "target": "var__Out",
                    "sourceHandle": "",
                    "targetHandle": "",
                },
            ],
            hidden_ids=set(),
        )
        assert len(edges) == 2, [(e["id"], e["source"], e["target"]) for e in edges]
        assert not any(e["id"].startswith("manual__") for e in edges)

    def test_manual_path_input_edge_deduped_by_source_target_and_param(self):
        edges = build_edges(
            fn_input_params={},
            fn_outputs={},
            const_fns={},
            path_inputs={
                "mypath": {
                    "template": "",
                    "root_folder": None,
                    "functions": {(self.F_KEY, "filepath")},
                }
            },
            manual_edges=[
                {
                    "id": "manual__aaa",
                    "source": "pathInput__mypath",
                    "target": self.F_NODE,
                    "sourceHandle": "",
                    "targetHandle": "in__filepath",
                }
            ],
            hidden_ids=set(),
        )
        pi_edges = [e for e in edges if e["source"] == "pathInput__mypath"]
        assert len(pi_edges) == 1
        assert not pi_edges[0]["id"].startswith("manual__")

    def test_manual_path_input_edge_to_different_param_is_kept(self):
        """Same PathInput feeding a DIFFERENT parameter is a real second
        connection, not a duplicate."""
        edges = build_edges(
            fn_input_params={},
            fn_outputs={},
            const_fns={},
            path_inputs={
                "mypath": {
                    "template": "",
                    "root_folder": None,
                    "functions": {(self.F_KEY, "filepath")},
                }
            },
            manual_edges=[
                {
                    "id": "manual__aaa",
                    "source": "pathInput__mypath",
                    "target": self.F_NODE,
                    "sourceHandle": "",
                    "targetHandle": "in__other_path",
                }
            ],
            hidden_ids=set(),
        )
        pi_edges = [e for e in edges if e["source"] == "pathInput__mypath"]
        assert len(pi_edges) == 2

    def test_hidden_db_edge_is_not_resurrected_by_a_manual_twin(self):
        """Hiding a connection must stay hidden: the DB branch records its
        endpoint key BEFORE the hidden check, so the manual duplicate is
        suppressed too."""
        edges = build_edges(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            const_fns={},
            path_inputs={},
            manual_edges=[
                {
                    "id": "manual__dupe",
                    "source": "var__Raw",
                    "target": self.F_NODE,
                    "sourceHandle": "",
                    "targetHandle": "in__signal",
                }
            ],
            hidden_ids=set(),
            hidden_edge_ids={connection_id("var__Raw", self.F_NODE, "in__signal")},
        )
        assert not [
            e for e in edges if e["source"] == "var__Raw" and e["target"] == self.F_NODE
        ]

    def test_manual_edge_with_no_db_counterpart_still_renders(self):
        edges = build_edges(
            fn_input_params={},
            fn_outputs={},
            const_fns={},
            path_inputs={},
            manual_edges=[
                {
                    "id": "manual__lonely",
                    "source": "var__Raw",
                    "target": self.F_NODE,
                    "sourceHandle": "",
                    "targetHandle": "in__signal",
                }
            ],
            hidden_ids=set(),
        )
        assert [e["id"] for e in edges] == ["manual__lonely"]

    def test_two_call_sites_produce_distinct_edges_to_same_input(self):
        cid_a, cid_b = _cid("a"), _cid("b")
        ka, kb = ("f", cid_a), ("f", cid_b)
        edges = build_edges(
            fn_input_params={ka: {"signal": "Raw"}, kb: {"signal": "Raw"}},
            fn_outputs={ka: {"Out"}, kb: {"Out"}},
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
        )
        targets = {
            e["target"]
            for e in edges
            if e["source"] == "var__Raw" and e["target"].startswith("fn__f__")
        }
        assert targets == {f"fn__f__{cid_a}", f"fn__f__{cid_b}"}

    # --- hidden_edge_ids: excluded from rendering, never affects other categories ---

    def test_hidden_var_to_fn_edge_excluded(self):
        edges = build_edges(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
            hidden_edge_ids={connection_id("var__Raw", self.F_NODE, "in__signal")},
        )
        assert not any(e["source"] == "var__Raw" for e in edges)

    def test_hidden_fn_to_var_edge_excluded(self):
        edges = build_edges(
            fn_input_params={},
            fn_outputs={self.F_KEY: {"Out"}},
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
            hidden_edge_ids={connection_id(self.F_NODE, "var__Out")},
        )
        assert not any(e["target"] == "var__Out" for e in edges)

    def test_hidden_const_to_fn_edge_excluded(self):
        edges = build_edges(
            fn_input_params={},
            fn_outputs={},
            const_fns={"hz": {self.F_KEY}},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
            hidden_edge_ids={connection_id("param__hz", self.F_NODE, "in__hz")},
        )
        assert not any(e["source"] == "param__hz" for e in edges)

    def test_hidden_path_input_to_fn_edge_excluded(self):
        edges = build_edges(
            fn_input_params={},
            fn_outputs={},
            const_fns={},
            path_inputs={
                "mypath": {
                    "template": "",
                    "root_folder": None,
                    "functions": {(self.F_KEY, "filepath")},
                }
            },
            manual_edges=[],
            hidden_ids=set(),
            hidden_edge_ids={connection_id("pathInput__mypath", self.F_NODE, "in__filepath")},
        )
        assert not any(e["source"] == "pathInput__mypath" for e in edges)

    def test_hidden_edge_id_only_excludes_matching_edge(self):
        # Hiding the var->fn edge id must not touch the const->fn edge on
        # the SAME function.
        edges = build_edges(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            const_fns={"hz": {self.F_KEY}},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
            hidden_edge_ids={connection_id("var__Raw", self.F_NODE, "in__signal")},
        )
        assert not any(e["source"] == "var__Raw" for e in edges)
        assert any(e["source"] == "param__hz" for e in edges)

    def test_hidden_edge_ids_none_defaults_to_no_filtering(self):
        edges = build_edges(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
        )
        assert any(e["source"] == "var__Raw" for e in edges)


class TestEdgeDedupKey:
    @pytest.mark.parametrize("source", ["pathInput__p", "var__Raw", "param__k"])
    def test_an_input_keys_on_the_argument(self, source):
        a = edge_dedup_key(source, "fn__f", "in__one")
        b = edge_dedup_key(source, "fn__f", "in__two")
        assert a == (source, "fn__f", "one") and b == (source, "fn__f", "two")

    def test_placement_suffix_stripped_from_both_endpoints(self):
        assert edge_dedup_key("fn__f::main", "var__Out::main") == edge_dedup_key(
            "fn__f", "var__Out"
        )

    def test_missing_handle_is_not_an_error(self):
        assert edge_dedup_key("pathInput__p", "fn__f") == ("pathInput__p", "fn__f")


# ---------------------------------------------------------------------------
# Disconnected wirings — hidden_wirings, wiring_disconnected_fkeys,
# wirings_downstream_of, inbound_edge_candidates
# ---------------------------------------------------------------------------


class TestInboundEdgeCandidates:
    """inbound_edge_candidates_by_handle: {connection id: in__ port}, the
    same ids build_edges gives the edges (step 3, D-2026-10-01-1)."""

    def test_builds_all_three_categories(self):
        from scistack_gui.domain.graph_builder import inbound_edge_candidates_by_handle

        target = fn_node_id("f", "wid123")
        got = inbound_edge_candidates_by_handle(
            "f",
            "wid123",
            {"signal": "Raw"},
            const_names=["hz"],
            path_names={"filepath": "p"},
        )
        assert got == {
            connection_id("var__Raw", target, "in__signal"): "in__signal",
            connection_id("param__hz", target, "in__hz"): "in__hz",
            connection_id("pathInput__p", target, "in__filepath"): "in__filepath",
        }

    def test_a_parameter_is_named_by_its_declaration(self):
        from scistack_gui.domain.graph_builder import inbound_edge_candidates_by_handle

        got = inbound_edge_candidates_by_handle(
            "f", "wid123", {}, const_names=["arg"], parameter_names={"arg": "declared"}
        )
        assert got == {
            connection_id("param__declared", fn_node_id("f", "wid123"), "in__arg"): "in__arg"
        }

    def test_empty_by_default(self):
        from scistack_gui.domain.graph_builder import inbound_edge_candidates_by_handle

        assert inbound_edge_candidates_by_handle("f", "wid123", {}) == {}


class TestHiddenWirings:
    F_CID = _cid("f-call")
    F_KEY = ("f", F_CID)

    def test_hidden_var_input_marks_wiring(self):
        wid = wiring_id("f", {"signal": "Raw"}, set(), {})
        result = hidden_wirings(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            fn_constants={},
            path_inputs={},
            hidden_edge_ids={connection_id("var__Raw", fn_node_id("f", wid), "in__signal")},
            token_for=identity_token,
            is_current=_all_current,
        )
        assert result == {("f", wid)}

    def test_hidden_const_input_marks_wiring(self):
        wid = wiring_id("f", {}, set(), {})
        result = hidden_wirings(
            fn_input_params={self.F_KEY: {}},
            fn_outputs={},
            fn_constants={self.F_KEY: {"hz"}},
            path_inputs={},
            hidden_edge_ids={connection_id("param__hz", fn_node_id("f", wid), "in__hz")},
            token_for=identity_token,
            is_current=_all_current,
        )
        assert result == {("f", wid)}

    def test_hidden_path_input_marks_wiring(self):
        # The PathInput is part of the wiring shape now, so its id must be
        # computed WITH the binding — computing it without would produce the
        # id of a different (PathInput-less) wiring and match nothing.
        wid = wiring_id("f", {}, set(), {"filepath": "mypath"})
        result = hidden_wirings(
            fn_input_params={self.F_KEY: {}},
            fn_outputs={},
            fn_constants={},
            path_inputs={"mypath": {"functions": {(self.F_KEY, "filepath")}}},
            hidden_edge_ids={connection_id("pathInput__mypath", fn_node_id("f", wid), "in__filepath")},
            token_for=identity_token,
            is_current=_all_current,
        )
        assert result == {("f", wid)}

    def test_hidden_output_edge_does_not_mark_wiring(self):
        # fn -> var (output) hides are cosmetic only — never disconnect.
        wid = wiring_id("f", {}, {"Out"}, {})
        result = hidden_wirings(
            fn_input_params={self.F_KEY: {}},
            fn_outputs={self.F_KEY: {"Out"}},
            fn_constants={},
            path_inputs={},
            hidden_edge_ids={connection_id(fn_node_id("f", wid), "var__Out")},
            token_for=identity_token,
            is_current=_all_current,
        )
        assert result == set()

    def test_no_hidden_edges_is_empty(self):
        result = hidden_wirings(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            fn_constants={},
            path_inputs={},
            hidden_edge_ids=set(),
            token_for=identity_token,
            is_current=_all_current,
        )
        assert result == set()

    def test_every_call_site_of_a_wiring_recomputes_same_wiring(self):
        # Two call sites (different constant values) of the SAME wiring —
        # hiding the shared var input marks the wiring once, not per-call-site.
        ka, kb = ("f", _cid("a")), ("f", _cid("b"))
        wid = wiring_id("f", {"signal": "Raw"}, set(), {})
        result = hidden_wirings(
            fn_input_params={ka: {"signal": "Raw"}, kb: {"signal": "Raw"}},
            fn_outputs={},
            fn_constants={},
            path_inputs={},
            hidden_edge_ids={connection_id("var__Raw", fn_node_id("f", wid), "in__signal")},
            token_for=identity_token,
            is_current=_all_current,
        )
        assert result == {("f", wid)}

    def test_manual_reconnect_to_same_handle_clears_disconnected(self):
        # A manual edge onto the SAME handle (in__signal) a hidden inbound
        # edge used to feed — even with a DIFFERENT source variable — must
        # clear the disconnected state (the "stuck disconnected" bug).
        wid = wiring_id("f", {"signal": "Raw"}, set(), {})
        result = hidden_wirings(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            fn_constants={},
            path_inputs={},
            hidden_edge_ids={connection_id("var__Raw", fn_node_id("f", wid), "in__signal")},
            manual_edges=[
                {
                    "target": fn_node_id("f", wid),
                    "targetHandle": "in__signal",
                    "source": "var__Other",
                }
            ],
            token_for=identity_token,
            is_current=_all_current,
        )
        assert result == set()

    def test_manual_reconnect_to_different_handle_stays_disconnected(self):
        # A manual edge onto an UNRELATED handle does not cover the hidden
        # one — the wiring must stay disconnected.
        wid = wiring_id("f", {"signal": "Raw"}, set(), {})
        result = hidden_wirings(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            fn_constants={},
            path_inputs={},
            hidden_edge_ids={connection_id("var__Raw", fn_node_id("f", wid), "in__signal")},
            manual_edges=[
                {
                    "target": fn_node_id("f", wid),
                    "targetHandle": "in__other_param",
                    "source": "var__Other",
                }
            ],
            token_for=identity_token,
            is_current=_all_current,
        )
        assert result == {("f", wid)}

    def test_partial_reconnection_stays_disconnected(self):
        # Two hidden handles (var + const); only the var one is covered by
        # a manual edge. The wiring must stay disconnected until BOTH are.
        wid = wiring_id("f", {"signal": "Raw"}, set(), {})
        result = hidden_wirings(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            fn_constants={self.F_KEY: {"hz"}},
            path_inputs={},
            hidden_edge_ids={connection_id("var__Raw", fn_node_id("f", wid), "in__signal"), connection_id("param__hz", fn_node_id("f", wid), "in__hz")},
            manual_edges=[
                {
                    "target": fn_node_id("f", wid),
                    "targetHandle": "in__signal",
                    "source": "var__Other",
                }
            ],
            token_for=identity_token,
            is_current=_all_current,
        )
        assert result == {("f", wid)}

    def test_manual_edge_scope_suffixed_target_still_matches(self):
        # A manual edge targeting a scope-placed node id (canonical id ::
        # pipeline_id) must still be recognized as covering the handle.
        wid = wiring_id("f", {"signal": "Raw"}, set(), {})
        result = hidden_wirings(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            fn_constants={},
            path_inputs={},
            hidden_edge_ids={connection_id("var__Raw", fn_node_id("f", wid), "in__signal")},
            manual_edges=[
                {
                    "target": f"{fn_node_id('f', wid)}::pipe_xyz",
                    "targetHandle": "in__signal",
                    "source": "var__Other",
                }
            ],
            token_for=identity_token,
            is_current=_all_current,
        )
        assert result == set()

    # GitHub #27: a step fed by a submodule input port with nothing connected
    # outside is connected on its own canvas; the placement is badged instead.

    def test_an_input_fed_by_an_open_port_is_covered(self):
        wid = wiring_id("f", {"signal": "Raw"}, set(), {})
        node = fn_node_id("f", wid)
        common = dict(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            fn_constants={},
            path_inputs={},
            hidden_edge_ids={connection_id("var__Raw", node, "in__signal")},
            token_for=identity_token,
            is_current=_all_current,
        )
        assert hidden_wirings(**common, open_arguments=lambda n: ["signal"] if n == node else []) == set()
        # Control: without the port, the same hide disconnects it.
        assert hidden_wirings(**common, open_arguments=lambda n: []) == {("f", wid)}

    def test_an_open_port_on_another_argument_does_not_cover(self):
        wid = wiring_id("f", {"signal": "Raw"}, set(), {})
        result = hidden_wirings(
            fn_input_params={self.F_KEY: {"signal": "Raw"}},
            fn_outputs={},
            fn_constants={},
            path_inputs={},
            hidden_edge_ids={connection_id("var__Raw", fn_node_id("f", wid), "in__signal")},
            token_for=identity_token,
            is_current=_all_current,
            open_arguments=lambda n: ["other"],
        )
        assert result == {("f", wid)}

    def test_a_path_input_fed_by_an_open_port_is_covered(self):
        wid = wiring_id("f", {}, set(), {"filepath": "mypath"})
        result = hidden_wirings(
            fn_input_params={self.F_KEY: {}},
            fn_outputs={},
            fn_constants={},
            path_inputs={"mypath": {"functions": {(self.F_KEY, "filepath")}}},
            hidden_edge_ids={connection_id("pathInput__mypath", fn_node_id("f", wid), "in__filepath")},
            token_for=identity_token,
            is_current=_all_current,
            open_arguments=lambda n: ["filepath"],
        )
        assert result == set()

    def test_a_path_input_is_judged_by_its_own_canvas(self):
        """The PathInput branch reads hidden_edge_ids_of, like the variable
        branch: a hide on the asking canvas alone doesn't disconnect a node on
        another canvas (fa55b45b left this branch on the shared set)."""
        wid = wiring_id("f", {}, set(), {"filepath": "mypath"})
        pi_edge = connection_id("pathInput__mypath", fn_node_id("f", wid), "in__filepath")
        common = dict(
            fn_input_params={self.F_KEY: {}},
            fn_outputs={},
            fn_constants={},
            path_inputs={"mypath": {"functions": {(self.F_KEY, "filepath")}}},
            token_for=identity_token,
            is_current=_all_current,
        )
        assert hidden_wirings(**common, hidden_edge_ids={pi_edge}, hidden_edge_ids_of=lambda n: set()) == set()
        assert hidden_wirings(**common, hidden_edge_ids=set(), hidden_edge_ids_of=lambda n: {pi_edge}) == {("f", wid)}


class TestWiringDisconnectedFkeys:
    def test_maps_wirings_back_to_call_sites(self):
        ka, kb = ("f", _cid("a")), ("f", _cid("b"))
        wid = wiring_id("f", {"signal": "Raw"}, set(), {})
        result = wiring_disconnected_fkeys(
            fn_input_params={ka: {"signal": "Raw"}, kb: {"signal": "Raw"}},
            fn_outputs={},
            wirings={("f", wid)},
            path_inputs={},
            token_for=identity_token,
        )
        assert result == {ka, kb}

    def test_unrelated_wiring_not_included(self):
        ka = ("f", _cid("a"))
        other_wid = wiring_id("f", {"signal": "Other"}, set(), {})
        result = wiring_disconnected_fkeys(
            fn_input_params={ka: {"signal": "Raw"}},
            fn_outputs={},
            wirings={("f", other_wid)},
            path_inputs={},
            token_for=identity_token,
        )
        assert result == set()

    def test_empty_wirings_is_empty(self):
        result = wiring_disconnected_fkeys(
            fn_input_params={("f", _cid()): {}},
            fn_outputs={},
            wirings=set(),
            path_inputs={},
            token_for=identity_token,
        )
        assert result == set()


class TestWiringsDownstreamOf:
    def test_direct_consumer_marked_downstream(self):
        a_key, b_key = ("A", _cid("a")), ("B", _cid("b"))
        wid_a = wiring_id("A", {}, {"Out"}, {})
        wid_b = wiring_id("B", {"x": "Out"}, set(), {})
        result = wirings_downstream_of(
            fn_input_params={a_key: {}, b_key: {"x": "Out"}},
            fn_outputs={a_key: {"Out"}, b_key: set()},
            seed_wirings={("A", wid_a)},
            path_inputs={},
            token_for=identity_token,
        )
        assert result == {("B", wid_b)}

    def test_transitive_chain_marked_downstream(self):
        a_key = ("A", _cid("a"))
        b_key = ("B", _cid("b"))
        c_key = ("C", _cid("c"))
        wid_a = wiring_id("A", {}, {"Mid"}, {})
        wid_b = wiring_id("B", {"x": "Mid"}, {"Final"}, {})
        wid_c = wiring_id("C", {"y": "Final"}, set(), {})
        result = wirings_downstream_of(
            fn_input_params={a_key: {}, b_key: {"x": "Mid"}, c_key: {"y": "Final"}},
            fn_outputs={a_key: {"Mid"}, b_key: {"Final"}, c_key: set()},
            seed_wirings={("A", wid_a)},
            path_inputs={},
            token_for=identity_token,
        )
        assert result == {("B", wid_b), ("C", wid_c)}

    def test_seed_itself_excluded_from_result(self):
        # A both produces AND consumes "Out" (self-referencing wiring) — a
        # naive BFS would re-add the seed to its own downstream set.
        a_key = ("A", _cid("a"))
        wid_a = wiring_id("A", {"x": "Out"}, {"Out"}, {})
        result = wirings_downstream_of(
            fn_input_params={a_key: {"x": "Out"}},
            fn_outputs={a_key: {"Out"}},
            seed_wirings={("A", wid_a)},
            path_inputs={},
            token_for=identity_token,
        )
        assert result == set()

    def test_unrelated_wiring_not_marked(self):
        a_key = ("A", _cid("a"))
        unrelated_key = ("U", _cid("u"))
        wid_a = wiring_id("A", {}, {"Out"}, {})
        wid_u = wiring_id("U", {}, {"Unrelated"}, {})
        result = wirings_downstream_of(
            fn_input_params={a_key: {}, unrelated_key: {}},
            fn_outputs={a_key: {"Out"}, unrelated_key: {"Unrelated"}},
            seed_wirings={("A", wid_a)},
            path_inputs={},
            token_for=identity_token,
        )
        assert ("U", wid_u) not in result

    def test_empty_seed_is_empty(self):
        assert wirings_downstream_of({}, {}, set(), {}, token_for=identity_token) == set()


class TestConnectionId:
    """graph_builder.connection_id: THE id of a connection (step 3,
    D-2026-10-01-1). History edges take it as their id; a drawn edge over the
    same connection computes the same one from its own endpoints, whatever
    kind they are. It replaced history_twin_edge_id and the four per-kind id
    formats it translated between."""

    F_CID = _cid("f-call")
    F_KEY = ("f", F_CID)
    F_NODE = f"fn__f__{F_CID}"

    def _history_id(self, source_prefix, **build):
        edges = build_edges(
            **{
                "fn_input_params": {},
                "fn_outputs": {},
                "const_fns": {},
                "path_inputs": {},
                "manual_edges": [],
                "hidden_ids": set(),
                **build,
            }
        )
        return next(e["id"] for e in edges if e["source"].startswith(source_prefix))

    def test_variable_matches_build_edges(self):
        real = self._history_id("var__", fn_input_params={self.F_KEY: {"signal": "Raw"}})
        assert connection_id("var__Raw", self.F_NODE, "in__signal") == real

    def test_output_matches_build_edges(self):
        real = self._history_id("fn__", fn_outputs={self.F_KEY: {"Out"}})
        assert connection_id(self.F_NODE, "var__Out") == real

    def test_path_input_matches_build_edges(self):
        real = self._history_id(
            "pathInput__",
            path_inputs={
                "mypath": {
                    "template": "",
                    "root_folder": None,
                    "functions": {(self.F_KEY, "filepath")},
                }
            },
        )
        assert connection_id("pathInput__mypath", self.F_NODE, "in__filepath") == real

    def test_renamed_parameter_matches_build_edges(self):
        """A Parameter declared gaitrite_config feeding the argument
        gaitRiteConfig: the source is the declaration, the port the argument."""
        real = self._history_id(
            "param__",
            fn_input_params={self.F_KEY: {}},
            const_fns={"gaitrite_config": {self.F_KEY}},
            fn_parameter_names={self.F_KEY: {"gaitRiteConfig": "gaitrite_config"}},
        )
        assert (
            connection_id("param__gaitrite_config", self.F_NODE, "in__gaitRiteConfig")
            == real
        )

    def test_hand_placed_nodes_resolve_through_their_labels(self):
        nodes = {
            "param__hz__bofsh3": {"type": "parameterNode", "label": "hz"},
            "var__Raw__x1y2z3": {"type": "variableNode", "label": "Raw"},
            "pathInput__mypath__abc123": {"type": "pathInputNode", "label": "mypath"},
        }
        assert connection_id("param__hz__bofsh3", self.F_NODE, "in__hz", nodes) == (
            connection_id("param__hz", self.F_NODE, "in__hz")
        )
        assert connection_id("var__Raw__x1y2z3", self.F_NODE, "in__signal", nodes) == (
            connection_id("var__Raw", self.F_NODE, "in__signal")
        )
        assert connection_id(
            "pathInput__mypath__abc123", self.F_NODE, "in__filepath", nodes
        ) == connection_id("pathInput__mypath", self.F_NODE, "in__filepath")

    def test_placements_do_not_matter(self):
        assert connection_id("var__Raw::main", f"{self.F_NODE}::pipe_x", "in__signal") == (
            connection_id("var__Raw", self.F_NODE, "in__signal")
        )

    def test_a_different_source_or_port_is_a_different_connection(self):
        base = connection_id("var__Raw", self.F_NODE, "in__signal")
        assert connection_id("var__Other", self.F_NODE, "in__signal") != base
        assert connection_id("var__Raw", self.F_NODE, "in__other") != base
        # One PathInput per port, but a DIFFERENT PathInput is a different
        # connection: hiding A must not hide a drawn B.
        assert connection_id("pathInput__A", self.F_NODE, "in__p") != connection_id(
            "pathInput__B", self.F_NODE, "in__p"
        )

    def test_a_variable_feeding_two_arguments_is_two_connections(self):
        """The old `e__{type}__{fn}__{tok}` id had no port, so hiding one
        hid both."""
        assert connection_id("var__Raw", self.F_NODE, "in__a") != connection_id(
            "var__Raw", self.F_NODE, "in__b"
        )


# ---------------------------------------------------------------------------
# build_manual_node
# ---------------------------------------------------------------------------


class TestBuildManualNode:
    def test_variable_node(self):
        n = build_manual_node(
            "uuid-1",
            {"type": "variableNode", "label": "MyVar", "config": None},
            manual_fn_state=None,
            resolved_input_params=None,
            resolved_output_types=None,
            matlab_functions=set(),
        )
        assert n["id"] == "uuid-1"
        assert n["type"] == "variableNode"
        assert n["data"]["run_state"] == "red"
        assert n["data"]["total_records"] == 0

    def test_an_undeclared_parameter_node_has_no_value(self):
        n = build_manual_node(
            "uuid-2",
            {"type": "parameterNode", "label": "hz", "config": None},
            manual_fn_state=None,
            resolved_input_params=None,
            resolved_output_types=None,
            matlab_functions=set(),
        )
        assert n["type"] == "parameterNode"
        assert n["data"]["values"] == []
        assert n["data"]["not_declared"] is True

    def test_function_node(self):
        n = build_manual_node(
            "uuid-3",
            {"type": "functionNode", "label": "my_fn", "config": None},
            manual_fn_state="pending",
            resolved_input_params={"signal": "Raw"},
            resolved_output_types=["Filtered"],
            matlab_functions=set(),
        )
        assert n["type"] == "functionNode"
        assert n["data"]["run_state"] == "pending"
        assert n["data"]["input_params"] == {"signal": "Raw"}
        assert n["data"]["output_types"] == ["Filtered"]

    def test_function_node_matlab_language(self):
        n = build_manual_node(
            "uuid-4",
            {"type": "functionNode", "label": "my_fn", "config": None},
            manual_fn_state="red",
            resolved_input_params={},
            resolved_output_types=[],
            matlab_functions={"my_fn"},
        )
        assert n["data"]["language"] == "matlab"

    def test_path_input_node(self):
        n = build_manual_node(
            "uuid-5",
            {"type": "pathInputNode", "label": "mypath", "config": None},
            manual_fn_state=None,
            resolved_input_params=None,
            resolved_output_types=None,
            matlab_functions=set(),
        )
        assert n["type"] == "pathInputNode"
        assert n["data"]["template"] == ""

    def test_function_node_default_state_red(self):
        n = build_manual_node(
            "uuid-6",
            {"type": "functionNode", "label": "fn", "config": None},
            manual_fn_state=None,
            resolved_input_params={},
            resolved_output_types=[],
            matlab_functions=set(),
        )
        assert n["data"]["run_state"] == "red"


# ---------------------------------------------------------------------------
# merge_manual_nodes
# ---------------------------------------------------------------------------


class TestMergeManualNodes:
    def _db_node(self, node_id, ntype, label):
        return {"id": node_id, "type": ntype, "data": {"label": label}}

    def test_manual_node_not_in_db_added(self):
        existing = [self._db_node("var__Raw", "variableNode", "Raw")]
        manual = {"uuid-new": {"type": "variableNode", "label": "NewVar"}}
        to_add, _ = merge_manual_nodes(existing, manual, saved_positions={})
        assert "uuid-new" in to_add

    def test_manual_node_already_in_db_skipped(self):
        existing = [self._db_node("var__Raw", "variableNode", "Raw")]
        manual = {"var__Raw": {"type": "variableNode", "label": "Raw"}}
        to_add, _ = merge_manual_nodes(existing, manual, saved_positions={})
        assert "var__Raw" not in to_add

    def test_graduated_node_produces_graduation_action(self):
        """Graduation targets the manual node's OWN placement
        (canonical_id::pipeline_id), not the bare canonical id — this is
        what lets two same-label manual nodes in different scopes
        graduate independently instead of racing for one shared slot."""
        existing = [self._db_node("var__Raw", "variableNode", "Raw")]
        manual = {"uuid-old": {"type": "variableNode", "label": "Raw", "pipeline_id": "main"}}
        to_add, graduations = merge_manual_nodes(existing, manual, saved_positions={})
        assert "uuid-old" not in to_add
        assert len(graduations) == 1
        assert graduations[0].old_id == "uuid-old"
        assert graduations[0].new_id == "var__Raw::main"

    def test_an_entity_node_graduates_onto_an_already_placed_twin(self):
        """Regression (2026-10-01, GaitRiteLoaded_UA): a stale saved position for
        the twin's placement used to block graduation forever, leaving a duplicate
        variable node. A variable names ONE entity, so the hand-placed node now
        folds in and its position wins (user decision)."""
        existing = [self._db_node("var__Raw", "variableNode", "Raw")]
        manual = {"uuid-old": {"type": "variableNode", "label": "Raw", "pipeline_id": "main"}}
        to_add, graduations = merge_manual_nodes(
            existing, manual, saved_positions={"var__Raw::main": {"x": 10, "y": 20}}
        )
        assert "uuid-old" not in to_add
        assert [(g.old_id, g.new_id, g.take_old_position) for g in graduations] == [
            ("uuid-old", "var__Raw::main", True)
        ]

    def test_a_function_node_still_skips_an_already_placed_twin(self):
        """Function nodes keep the old rule: a second same-named function node can
        be a genuinely new call site, so it is not folded in by label."""
        existing = [self._db_node("fn__f__abcdef0123456789", "functionNode", "f")]
        manual = {"uuid-fn": {"type": "functionNode", "label": "f", "pipeline_id": "main"}}
        to_add, graduations = merge_manual_nodes(
            existing,
            manual,
            saved_positions={"fn__f__abcdef0123456789::main": {"x": 1, "y": 2}},
        )
        assert "uuid-fn" in to_add
        assert graduations == []

    def test_same_label_different_scopes_graduate_independently(self):
        """The core regression test for the placement rework: two manual
        nodes with the SAME label in DIFFERENT scopes (e.g. a duplicated
        pipeline re-running identical, unedited wiring) must both
        graduate to their OWN placement, not collide over one shared slot
        (the bug: an earlier design stole the position from whichever
        scope claimed it second)."""
        existing = [self._db_node("var__Raw", "variableNode", "Raw")]
        manual = {
            "uuid-a": {"type": "variableNode", "label": "Raw", "pipeline_id": "main"},
            "uuid-b": {"type": "variableNode", "label": "Raw", "pipeline_id": "pipe_dup"},
        }
        to_add, graduations = merge_manual_nodes(existing, manual, saved_positions={})
        assert to_add == []
        assert len(graduations) == 2
        new_ids = {g.new_id for g in graduations}
        assert new_ids == {"var__Raw::main", "var__Raw::pipe_dup"}

    def test_empty_manual_nodes(self):
        existing = [self._db_node("var__Raw", "variableNode", "Raw")]
        to_add, graduations = merge_manual_nodes(existing, {}, saved_positions={})
        assert to_add == []
        assert graduations == []

    def test_a_function_node_never_graduates(self):
        """plan-canvas-as-document Stage 5: one same-named history node used to
        swallow a hand-placed function node (an id swap that orphaned its
        config). A function node is now always its own step."""
        cid = _cid("only")
        existing = [self._db_node(f"fn__bp__{cid}", "functionNode", "bp")]
        manual = {"uuid-old": {"type": "functionNode", "label": "bp", "pipeline_id": "main"}}
        to_add, graduations = merge_manual_nodes(existing, manual, saved_positions={})
        assert "uuid-old" in to_add
        assert graduations == []

    def test_function_no_graduation_when_multiple_call_sites(self):
        """Multiple DB-derived call sites for the same fn → manual node stays
        independent (we cannot pick a canonical target unambiguously)."""
        cid_a, cid_b = _cid("a"), _cid("b")
        existing = [
            self._db_node(f"fn__bp__{cid_a}", "functionNode", "bp"),
            self._db_node(f"fn__bp__{cid_b}", "functionNode", "bp"),
        ]
        manual = {"uuid-old": {"type": "functionNode", "label": "bp"}}
        to_add, graduations = merge_manual_nodes(existing, manual, saved_positions={})
        assert "uuid-old" in to_add
        assert graduations == []


# ---------------------------------------------------------------------------
# MATLAB param-name handles (Fix B)
# ---------------------------------------------------------------------------


class TestMatlabParamNameHandles:
    """Exercises the path where MATLAB param names differ from Variable class
    names (e.g. ``output1 → Result``), to prove the graph_builder uses the
    explicit mapping rather than any naming convention."""

    EX_CID = _cid("fn_ex-call")
    EX_KEY = ("fn_ex", EX_CID)
    EX_NODE = f"fn__fn_ex__{EX_CID}"

    def _make_nodes(self, **overrides):
        defaults = {
            "fn_input_params": {self.EX_KEY: {}},
            "fn_outputs": {self.EX_KEY: {"Result"}},
            "fn_constants": {self.EX_KEY: set()},
            "fn_variants_map": {self.EX_KEY: []},
            "fn_params_map": {"fn_ex": []},
            "run_states": {},
            "matlab_functions": {"fn_ex"},
            "saved_configs": {"fn_ex": None},
            "matlab_output_order": {"fn_ex": ["output1"]},
            "matlab_param_to_class": {"fn_ex": {"output1": "Result"}},
        }
        defaults.update(overrides)
        return build_function_nodes(**defaults)

    def test_handles_use_param_name_not_class_name(self):
        nodes = self._make_nodes()
        assert nodes[0]["data"]["output_types"] == ["output1"]

    def test_output_classes_name_the_stored_type_per_handle(self):
        """The step verdict asks scidb about ``output_classes``; with the
        handle name instead it counted 0 ``output1`` records and showed
        "N not run" on a green node (loadDelsysEMGOneFile, 2026-12-02)."""
        nodes = self._make_nodes()
        assert nodes[0]["data"]["output_classes"] == ["Result"]

    def test_python_output_classes_equal_handles(self):
        nodes = self._make_nodes(matlab_functions=set(), matlab_output_order={})
        data = nodes[0]["data"]
        assert data["output_classes"] == data["output_types"] == ["Result"]

    def test_step_verdict_asks_scidb_about_classes_not_handles(self, monkeypatch):
        import scidb.provenance.status as status_mod
        from scistack_gui.services import graph_service, step_status_service

        seen = {}
        nodes = self._make_nodes()

        def fake_step_status(db, fn, outputs, **kw):
            seen["outputs"] = outputs
            raise RuntimeError("stop here")  # attach_step_verdicts swallows it

        monkeypatch.setattr(status_mod, "step_status", fake_step_status)
        # No database here (db=None): the upstream functions the registry
        # also asks scidb for (status.recorded_functions) are none.
        monkeypatch.setattr(status_mod, "recorded_functions", lambda db: [])
        monkeypatch.setattr(graph_service, "fn_registry_for", lambda names: {})
        monkeypatch.setattr(step_status_service, "_attach_outdated_variants",
                            lambda db, nodes, reg, variant_cards: None)
        step_status_service.attach_step_verdicts(None, nodes, {n["id"]: set() for n in nodes})
        assert seen["outputs"] == ["Result"]

    def test_edges_use_param_name_in_source_handle(self):
        edges = build_edges(
            fn_input_params={},
            fn_outputs={self.EX_KEY: {"Result"}},
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
            matlab_param_to_class={"fn_ex": {"output1": "Result"}},
        )
        fn_to_var = [e for e in edges if e.get("source") == self.EX_NODE]
        assert len(fn_to_var) == 1
        assert fn_to_var[0]["target"] == "var__Result"
        assert fn_to_var[0]["sourceHandle"] == "out__output1"

    def test_multi_output_preserves_signature_order(self):
        cid = _cid("load_csv-call")
        key = ("load_csv", cid)
        nodes = build_function_nodes(
            fn_input_params={key: {}},
            fn_outputs={key: {"Time", "Force_Left", "Force_Right"}},
            fn_constants={key: set()},
            fn_variants_map={key: []},
            fn_params_map={"load_csv": []},
            run_states={},
            matlab_functions={"load_csv"},
            saved_configs={"load_csv": None},
            matlab_output_order={"load_csv": ["time", "force_left", "force_right"]},
            matlab_param_to_class={
                "load_csv": {
                    "time": "Time",
                    "force_left": "Force_Left",
                    "force_right": "Force_Right",
                }
            },
        )
        assert nodes[0]["data"]["output_types"] == ["time", "force_left", "force_right"]

    def test_non_matlab_fn_unaffected(self):
        cid = _cid("py-call")
        key = ("py_fn", cid)
        edges = build_edges(
            fn_input_params={},
            fn_outputs={key: {"Out"}},
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
            matlab_param_to_class={},
        )
        node_id = f"fn__py_fn__{cid}"
        fn_to_var = [e for e in edges if e.get("source") == node_id]
        assert fn_to_var[0]["sourceHandle"] == "out__Out"

    def test_unmapped_class_falls_back_to_class_handle(self):
        edges = build_edges(
            fn_input_params={},
            fn_outputs={self.EX_KEY: {"Unmapped"}},
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
            matlab_param_to_class={"fn_ex": {}},
        )
        fn_to_var = [e for e in edges if e.get("source") == self.EX_NODE]
        assert fn_to_var[0]["sourceHandle"] == "out__Unmapped"


# ---------------------------------------------------------------------------
# Wiring grouping (group_call_sites_by_wiring + migration helpers)
# ---------------------------------------------------------------------------

from scistack_gui.domain.graph_builder import (  # noqa: E402
    group_call_sites_by_wiring,
    wiring_id,
)


def _two_site_agg():
    """Two call sites of one fn differing ONLY in a constant value."""
    agg = AggregatedData()
    a = ("bp", "a" * 16)
    b = ("bp", "b" * 16)
    for fkey, hz in ((a, 20), (b, 50)):
        agg.fn_input_params[fkey] = {"signal": "Raw"}
        agg.fn_outputs[fkey] = {"Filtered"}
        agg.fn_constants[fkey] = {"low_hz"}
        agg.fn_variants_map[fkey] = [{"constants": {"low_hz": hz}}]
    agg.const_fns["low_hz"] = {a, b}
    agg.all_var_types = {"Raw", "Filtered"}
    return agg, a, b


class TestWiringId:
    def test_deterministic_and_constant_independent(self):
        wid = wiring_id("bp", {"signal": "Raw"}, {"Filtered"}, {})
        assert wid == wiring_id("bp", {"signal": "Raw"}, {"Filtered"}, {})
        assert len(wid) == 16

    def test_different_wiring_different_id(self):
        base = wiring_id("bp", {"signal": "Raw"}, {"Filtered"}, {})
        assert wiring_id("bp", {"signal": "Other"}, {"Filtered"}, {}) != base
        assert wiring_id("bp", {"signal": "Raw"}, {"Smoothed"}, {}) != base
        assert wiring_id("other", {"signal": "Raw"}, {"Filtered"}, {}) != base


class TestWiringIdPathInputNormalisation:
    """The canvas hashes ``AggregatedData.fn_input_params`` (PathInputs already
    partitioned out); the run path hashes a raw variant's ``input_types``
    (PathInput spec still in it). When those disagreed, a graduated
    PathInput-fed node hashed one way on the canvas and another in
    derive_target_for_node, matched no history, and reported "No pipeline
    history or output connections found" for a green, fully wired, already-run
    node. Both views must hash identically.
    """

    PI_JSON = json.dumps(
        {
            "__type": "PathInput",
            "template": "{subject}/{subject}_{session}_CPET.csv",
            "root_folder": "examples/vo2max/data",
        }
    )

    def test_raw_and_partitioned_views_agree(self):
        canvas = wiring_id("read_csv", {}, {"cpet_data_raw"}, {"fp": "test_pi"})
        run_path = wiring_id(
            "read_csv", {"fp": self.PI_JSON}, {"cpet_data_raw"}, {"fp": "test_pi"}
        )
        assert canvas == run_path

    def test_agreement_holds_with_variable_inputs_alongside(self):
        canvas = wiring_id("process", {"signal": "Raw"}, {"Out"}, {"fp": "p"})
        run_path = wiring_id(
            "process", {"signal": "Raw", "fp": self.PI_JSON}, {"Out"}, {"fp": "p"}
        )
        assert canvas == run_path

    def test_path_input_term_still_discriminates(self):
        """Stripping the spec must not collapse two call sites fed by
        DIFFERENT PathInputs — that's what the path_inputs term is for."""
        a = wiring_id("load", {"fp": self.PI_JSON}, {"Out"}, {"fp": "pi_a"})
        b = wiring_id("load", {"fp": self.PI_JSON}, {"Out"}, {"fp": "pi_b"})
        assert a != b

    def test_variable_inputs_are_never_stripped(self):
        assert strip_path_input_params({"signal": "Raw", "fp": self.PI_JSON}) == {
            "signal": "Raw"
        }

    def test_non_string_values_survive(self):
        """Multi-type inputs arrive as lists; they must not trip the parser."""
        params = {"signal": ["Raw", "Filtered"], "n": 5, "missing": None}
        assert strip_path_input_params(params) == params

    def test_canvas_ids_are_unchanged_by_the_normalisation(self):
        """The canvas side never had a spec to strip, so no stored node id,
        saved position or scope membership may shift."""
        params = {"signal": "Raw"}
        assert strip_path_input_params(params) == params


class TestGroupCallSitesByWiring:
    def test_same_wiring_groups_to_one_key(self):
        agg, a, b = _two_site_agg()
        states = {
            fn_node_id(*a): "green",
            fn_node_id(*b): "red",
            "var__Filtered": "red",
        }

        grouped, node_states, member_map = group_call_sites_by_wiring(
            agg, states, token_for=identity_token, is_current=_all_current
        )

        wid = wiring_id("bp", {"signal": "Raw"}, {"Filtered"}, {})
        gkey = ("bp", wid)
        assert list(grouped.fn_input_params) == [gkey]
        # Variant rows keep per-call-site call_id and state.
        rows = grouped.fn_variants_map[gkey]
        by_hz = {r["constants"]["low_hz"]: r for r in rows}
        assert by_hz[20]["state"] == "green" and by_hz[20]["call_id"] == "a" * 16
        assert by_hz[50]["state"] == "red" and by_hz[50]["call_id"] == "b" * 16
        # Node state = worst member; var states pass through.
        assert node_states[fn_node_id("bp", wid)] == "red"
        assert node_states["var__Filtered"] == "red"
        # const edge targets re-keyed to the group.
        assert grouped.const_fns["low_hz"] == {gkey}
        # member map records both legacy ids.
        assert set(member_map[fn_node_id("bp", wid)]) == {
            fn_node_id(*a),
            fn_node_id(*b),
        }

    def test_one_row_per_call_not_per_output(self):
        """scidb reports a variant per output type; one call is one chip."""
        agg = AggregatedData()
        fkey = ("two", "a" * 16)
        agg.fn_input_params[fkey] = {"signal": "Raw"}
        agg.fn_outputs[fkey] = {"Left", "Right"}
        agg.fn_constants[fkey] = {"k"}
        agg.fn_variants_map[fkey] = [
            {"output_type": out, "constants": {"k": 1}, "run_options": options}
            for options in ("distribute=group", "distribute=trial")
            for out in ("Left", "Right")
        ]

        grouped, _, _ = group_call_sites_by_wiring(
            agg, {}, token_for=identity_token, is_current=_all_current
        )

        [rows] = grouped.fn_variants_map.values()
        # A call id does not tell two distribute targets apart; the rows must.
        assert [r["distinguishing_options"] for r in rows] == [
            "distribute=group",
            "distribute=trial",
        ]

    def test_a_call_with_no_live_data_gives_no_row(self):
        """2026-12-17: after a clear, pandas.read_excel still drew a chip per
        old run. The canvas shows the live database: a call whose records are
        all gone (scidb's live_record_count) draws no row, and its value reads
        as not run. A call that still holds one of its outputs keeps its row."""
        agg = AggregatedData()
        cleared, half, live = ("f", "a" * 16), ("f", "b" * 16), ("f", "c" * 16)
        for fkey, value, counts in (
            (cleared, "ROM", (0, 0)),
            (half, "MMT", (0, 3)),
            (live, "Grip", (3, 3)),
        ):
            agg.fn_input_params[fkey] = {"signal": "Raw"}
            agg.fn_outputs[fkey] = {"Left", "Right"}
            agg.fn_constants[fkey] = {"sheet"}
            agg.fn_variants_map[fkey] = [
                {"output_type": out, "constants": {"sheet": value}, "live_record_count": n}
                for out, n in zip(("Left", "Right"), counts, strict=True)
            ]
        agg.const_fns["sheet"] = {cleared, half, live}

        grouped, _, _ = group_call_sites_by_wiring(
            agg,
            {},
            current_values={"sheet": {"ROM", "MMT", "Grip"}},
            token_for=identity_token,
            is_current=_all_current,
        )

        [rows] = grouped.fn_variants_map.values()
        assert sorted(
            (r["constants"]["sheet"], bool(r.get("staged"))) for r in rows
        ) == [("Grip", False), ("MMT", False), ("ROM", True)]

    def test_the_rows_left_out_are_kept_apart_as_history(self):
        """Stage 6 (2026-12-17): the calls with no live data are not lost to
        the builder. They sit in ``fn_history_rows``, never among the live
        rows, and ``attach_history_rows`` puts them on the node only when the
        user asks for history."""
        from scistack_gui.domain.graph_builder import attach_history_rows, fn_node_id

        agg = AggregatedData()
        cleared, live = ("f", "a" * 16), ("f", "c" * 16)
        for fkey, value, n, options in (
            (cleared, "ROM", 0, "distribute=group"),
            (live, "Grip", 3, "distribute=false"),
        ):
            agg.fn_input_params[fkey] = {"signal": "Raw"}
            agg.fn_outputs[fkey] = {"Left", "Right"}
            agg.fn_constants[fkey] = {"sheet"}
            # Two outputs of ONE call: one history row, not two.
            agg.fn_variants_map[fkey] = [
                {
                    "output_type": out,
                    "constants": {"sheet": value},
                    "live_record_count": n,
                    "run_options": options,
                    "last_saved": "2026-12-01T10:00:00",
                    "record_count": 4,
                }
                for out in ("Left", "Right")
            ]
        agg.const_fns["sheet"] = {cleared, live}

        grouped, _, _ = group_call_sites_by_wiring(
            agg, {}, current_values={"sheet": {"Grip"}},
            token_for=identity_token, is_current=_all_current,
        )

        [(gkey, live_rows)] = grouped.fn_variants_map.items()
        assert [r["constants"]["sheet"] for r in live_rows] == ["Grip"]
        assert [r["constants"]["sheet"] for r in grouped.fn_history_rows[gkey]] == ["ROM"]

        node = {"id": fn_node_id(*gkey), "type": "functionNode", "data": {"variants": live_rows}}
        other = {"id": "var__Left", "type": "variableNode", "data": {}}
        assert attach_history_rows([node, other], grouped.fn_history_rows) == 1
        assert node["data"]["historyVariants"] == [
            {
                "constants": {"sheet": "ROM"},
                "run_options": "distribute=group",
                "last_saved": "2026-12-01T10:00:00",
                "record_count": 4,
                "history": True,
            }
        ]
        assert node["data"]["variants"] is live_rows, "the live rows are untouched"
        assert "historyVariants" not in other["data"]

    def test_a_cleared_node_with_no_parameters_says_not_run(self):
        """Every node whose data is gone shows "not run", also one with no
        value to hang it on: a bare staged row (user decision 2026-12-17)."""
        agg = AggregatedData()
        fkey = ("f", "a" * 16)
        agg.fn_input_params[fkey] = {"signal": "Raw"}
        agg.fn_outputs[fkey] = {"Out"}
        agg.fn_variants_map[fkey] = [
            {"output_type": "Out", "constants": {}, "live_record_count": 0}
        ]

        grouped, _, _ = group_call_sites_by_wiring(
            agg, {}, token_for=identity_token, is_current=_all_current
        )

        [rows] = grouped.fn_variants_map.values()
        assert rows == [{"constants": {}, "state": "pending", "staged": True}]

    def test_a_wiring_the_node_moved_on_from_gives_no_rows(self):
        """Outputs changed from Left+Right to Left+Other: the old wiring's rows
        stayed and the new ones were added, with states of their own."""
        agg = AggregatedData()
        old, new = ("two", "c#old"), ("two", "c#new")
        for fkey, outs, values in (
            (old, ("Left", "Right"), (20, 50)),
            (new, ("Left", "Other"), (20,)),
        ):
            agg.fn_input_params[fkey] = {"signal": "Raw"}
            agg.fn_outputs[fkey] = set(outs)
            agg.fn_constants[fkey] = {"k"}
            agg.fn_variants_map[fkey] = [
                {"output_type": out, "constants": {"k": v}}
                for v in values
                for out in outs
            ]
        agg.const_fns["k"] = {old, new}
        current = wiring_id("two", {"signal": "Raw"}, {"Left", "Other"}, {})

        grouped, _, _ = group_call_sites_by_wiring(
            agg,
            {fn_node_id(*old): "red", fn_node_id(*new): "green"},
            current_values={"k": {"20", "50"}},
            token_for=lambda _fn, _wiring: "node",
            is_current=lambda _fn, wiring: wiring == current,
        )

        rows = grouped.fn_variants_map[("two", "node")]
        # 50 ran only with the old outputs: it is "not run", and only that.
        assert [(r["constants"]["k"], r["state"], bool(r.get("staged"))) for r in rows] == [
            (20, "green", False),
            ("50", "pending", True),
        ]

    @staticmethod
    def _rewired_states(*, ran_as_current):
        """``two`` read Old, was rewired to read New; ``after`` reads its
        output. The old wiring is red. Returns the final node states."""
        from scistack_gui.domain.graph_builder import superseded_fkeys
        from scistack_gui.domain.run_state import propagate_run_states

        agg = AggregatedData()
        old, new, after = ("two", "a" * 16), ("two", "b" * 16), ("after", "c" * 16)
        sites = {old: ("Old", "Mid"), after: ("Mid", "End")}
        if ran_as_current:
            sites[new] = ("New", "Mid")
        for fkey, (source, out) in sites.items():
            agg.fn_input_params[fkey] = {"signal": source}
            agg.fn_outputs[fkey] = {out}
        current = wiring_id("two", {"signal": "New"}, {"Mid"}, {})

        def token_for(fn, _wiring):
            return f"{fn}-node"

        def is_current(fn, wiring):
            return fn != "two" or wiring == current

        superseded = superseded_fkeys(
            agg.fn_input_params,
            agg.fn_outputs,
            agg.path_inputs,
            token_for=token_for,
            is_current=is_current,
        )
        assert superseded == ({old} if ran_as_current else set())
        own = {f: "red" if f == old else "green" for f in sites}
        states = propagate_run_states(
            own, agg.fn_input_params, agg.fn_outputs, hidden_fkeys=superseded
        )
        _, node_states, _ = group_call_sites_by_wiring(
            agg, states, token_for=token_for, is_current=is_current
        )
        return node_states

    def test_an_old_wiring_does_not_colour_the_node_or_what_follows(self):
        states = self._rewired_states(ran_as_current=True)
        assert states[fn_node_id("two", "two-node")] == "green"
        assert states["var__Mid"] == "green"
        assert states[fn_node_id("after", "after-node")] == "green"

    def test_a_node_never_run_as_its_current_wiring_keeps_its_state(self):
        states = self._rewired_states(ran_as_current=False)
        assert states[fn_node_id("two", "two-node")] == "red"

    def test_different_wiring_stays_separate(self):
        agg = AggregatedData()
        k1 = ("bp", "a" * 16)
        k2 = ("bp", "b" * 16)
        agg.fn_input_params[k1] = {"signal": "Raw"}
        agg.fn_outputs[k1] = {"Filtered"}
        agg.fn_input_params[k2] = {"signal": "Other"}
        agg.fn_outputs[k2] = {"Filtered"}

        grouped, _, _ = group_call_sites_by_wiring(
            agg, {}, token_for=identity_token, is_current=_all_current
        )

        assert len(grouped.fn_input_params) == 2

    def test_a_value_not_run_synthesizes_a_row_and_pending_state(self):
        agg, a, b = _two_site_agg()
        states = {fn_node_id(*a): "green", fn_node_id(*b): "green"}

        grouped, node_states, _ = group_call_sites_by_wiring(
            agg,
            states,
            current_values={"low_hz": {"99"}},
            token_for=identity_token,
            is_current=_all_current,
        )

        wid = wiring_id("bp", {"signal": "Raw"}, {"Filtered"}, {})
        rows = grouped.fn_variants_map[("bp", wid)]
        staged = [r for r in rows if r.get("staged")]
        assert staged == [
            {"constants": {"low_hz": "99"}, "state": "pending", "staged": True}
        ]
        # A green group with a staged value downgrades to pending, not red.
        assert node_states[fn_node_id("bp", wid)] == "pending"

    def test_a_group_that_ran_the_value_stays_green(self):
        """Regression for the bug where running one of two compute_rolling_vo2
        nodes (sharing a constant, different signals) left it stuck on
        "pending" until the sibling node was also (re)run. Once a group's
        OWN real member already recorded the newly-staged value, that
        group must not get a synthesized pending row for it — only the
        sibling wiring that hasn't run it yet should."""
        vo2 = ("compute_rolling_vo2", "a" * 16)
        hr = ("compute_rolling_vo2", "b" * 16)
        agg = AggregatedData()
        agg.fn_input_params[vo2] = {"signal": "RawVO2"}
        agg.fn_outputs[vo2] = {"RollingVO2"}
        agg.fn_constants[vo2] = {"window_seconds"}
        agg.fn_variants_map[vo2] = [{"constants": {"window_seconds": "25"}}]
        agg.fn_input_params[hr] = {"signal": "RawHeartRate"}
        agg.fn_outputs[hr] = {"RollingHR"}
        agg.fn_constants[hr] = {"window_seconds"}
        agg.fn_variants_map[hr] = [{"constants": {"window_seconds": "30"}}]
        agg.const_fns["window_seconds"] = {vo2, hr}
        states = {fn_node_id(*vo2): "green", fn_node_id(*hr): "green"}

        grouped, node_states, _ = group_call_sites_by_wiring(
            agg,
            states,
            current_values={"window_seconds": {"25"}},
            token_for=identity_token,
            is_current=_all_current,
        )

        vo2_wid = wiring_id(
            "compute_rolling_vo2", {"signal": "RawVO2"}, {"RollingVO2"}, {}
        )
        hr_wid = wiring_id(
            "compute_rolling_vo2", {"signal": "RawHeartRate"}, {"RollingHR"}, {}
        )
        vo2_rows = grouped.fn_variants_map[("compute_rolling_vo2", vo2_wid)]
        hr_rows = grouped.fn_variants_map[("compute_rolling_vo2", hr_wid)]
        # VO2 already ran 25 -> no synthesized staged row, node stays green.
        assert not any(r.get("staged") for r in vo2_rows)
        assert node_states[fn_node_id("compute_rolling_vo2", vo2_wid)] == "green"
        # HR hasn't run 25 -> gets the staged row and downgrades to pending.
        assert any(r.get("staged") for r in hr_rows)
        assert node_states[fn_node_id("compute_rolling_vo2", hr_wid)] == "pending"


# ---------------------------------------------------------------------------
# find_cycle
# ---------------------------------------------------------------------------


class TestFindCycle:
    def test_no_edges_no_cycle(self):
        assert find_cycle([], "a", "b") is None

    def test_self_loop_is_a_cycle(self):
        assert find_cycle([], "a", "a") == ["a", "a"]

    def test_disjoint_edges_no_cycle(self):
        edges = [{"source": "a", "target": "b"}, {"source": "c", "target": "d"}]
        assert find_cycle(edges, "b", "c") is None

    def test_direct_two_node_cycle(self):
        # a -> b already exists; adding b -> a would close it.
        edges = [{"source": "a", "target": "b"}]
        path = find_cycle(edges, "b", "a")
        assert path == ["b", "a", "b"]

    def test_transitive_cycle_detected(self):
        # a -> b -> c already exists; adding c -> a would close it.
        edges = [
            {"source": "a", "target": "b"},
            {"source": "b", "target": "c"},
        ]
        path = find_cycle(edges, "c", "a")
        assert path == ["c", "a", "b", "c"]

    def test_reverse_direction_is_not_a_cycle(self):
        # a -> b exists; adding a -> b again (or a totally different forward
        # edge) is not a cycle just because both touch the same nodes.
        edges = [{"source": "a", "target": "b"}]
        assert find_cycle(edges, "a", "c") is None

    def test_mixed_db_derived_and_manual_edges(self):
        # Real DB-derived data-wiring: fn output feeds a variable that's
        # already consumed as this fn's own input (data-lineage edge). A
        # NEW manual edge from that variable back to the function's input
        # would close the loop even though no OTHER manual edge is involved.
        edges = [
            {"source": "fn__f__abc123", "target": "var__Out"},
            {"source": "var__In", "target": "fn__f__abc123"},
        ]
        path = find_cycle(edges, "var__Out", "var__In")
        assert path == ["var__Out", "var__In", "fn__f__abc123", "var__Out"]


class TestMatlabOutputHandleInvariant:
    """A fn→var edge's ``sourceHandle`` must exist on its source node.

    This is the invariant that actually protects the canvas. React Flow
    silently drops an edge whose ``sourceHandle`` names no handle on the
    source node — no error, no warning, the wire just isn't drawn — while
    ``propagate_run_states`` still marks the target variable green because
    states propagate over node ids, not handles. The result is a function
    that looks disconnected from an output it demonstrably produced.

    ``build_function_nodes`` names a MATLAB fn's output handles after its
    SIGNATURE params (``out__loaded_data``), while ``build_edges`` falls back
    to the CLASS name (``out__RawEMG``) whenever ``matlab_param_to_class``
    has no entry. Assert the two agree rather than testing either alone.
    """

    CID = "076c46199b238a69"
    KEY = ("loadDelsysEMGOneFile", CID)
    P2C = {"loadDelsysEMGOneFile": {"loaded_data": "RawEMG"}}

    def _nodes_and_edges(self, p2c):
        from scistack_gui.domain.graph_builder import (
            build_edges,
            build_function_nodes,
        )

        common = dict(
            fn_input_params={self.KEY: {}},
            fn_outputs={self.KEY: {"RawEMG"}},
        )
        nodes = build_function_nodes(
            fn_constants={self.KEY: set()},
            fn_variants_map={self.KEY: []},
            fn_params_map={"loadDelsysEMGOneFile": ["emgFilePath"]},
            run_states={f"fn__loadDelsysEMGOneFile__{self.CID}": "green"},
            matlab_functions={"loadDelsysEMGOneFile"},
            saved_configs={"loadDelsysEMGOneFile": None},
            matlab_output_order={"loadDelsysEMGOneFile": ["loaded_data"]},
            matlab_param_to_class=p2c,
            **common,
        )
        edges = build_edges(
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
            matlab_param_to_class=p2c,
            **common,
        )
        return nodes, edges

    def test_edge_source_handles_exist_on_their_source_node(self):
        nodes, edges = self._nodes_and_edges(self.P2C)

        handles = {
            n["id"]: {f"out__{t}" for t in n["data"]["output_types"]} for n in nodes
        }
        for e in edges:
            sh = e.get("sourceHandle")
            if sh is None or not sh.startswith("out__") or e["source"] not in handles:
                continue
            assert sh in handles[e["source"]], (
                f"edge {e['id']} points at {sh!r}, but node {e['source']} renders "
                f"{sorted(handles[e['source']])} — React Flow will drop this edge "
                f"silently and the canvas will show the function disconnected"
            )

    def test_param_to_class_is_what_makes_them_agree(self):
        """Pin the mechanism, so a regression says *why* it broke.

        With the mapping the node and edge both speak ``out__loaded_data``.
        Without it they diverge — which is the state a placement-id mismatch
        in ``infer_manual_fn_param_to_class`` used to produce.
        """
        nodes, edges = self._nodes_and_edges(self.P2C)
        assert nodes[0]["data"]["output_types"] == ["loaded_data"]
        assert edges[0]["sourceHandle"] == "out__loaded_data"

        nodes, edges = self._nodes_and_edges({})
        assert nodes[0]["data"]["output_types"] == ["loaded_data"]
        assert edges[0]["sourceHandle"] == "out__RawEMG"


class TestSavedConfigRehydration:
    """A saved setting has to come BACK on the next graph build.

    Config is keyed by node_id in _node_config. The fn_name-keyed
    ``saved_configs`` map is built from manual nodes only, so it can never
    answer for a node that has already run -- and a function that has run is
    exactly the case where the user has settings worth keeping. Without the
    node_id lookup every toggle silently reset on rebuild, which is how the
    distribute checkbox appeared not to save (2026-09-14).

    See docs/claude/gui-run-options-flow.md.
    """

    CID = _cid("rehydrate")
    KEY = ("bandpass", CID)
    NODE = f"fn__bandpass__{CID}"

    def _make(self, **overrides):
        from scistack_gui.domain.graph_builder import build_function_nodes

        defaults = {
            "fn_input_params": {self.KEY: {"signal": "Raw"}},
            "fn_outputs": {self.KEY: {"Filtered"}},
            "fn_constants": {self.KEY: {"hz"}},
            "fn_variants_map": {self.KEY: []},
            "fn_params_map": {"bandpass": ["signal", "hz"]},
            "run_states": {},
            "matlab_functions": set(),
            "saved_configs": {"bandpass": None},
        }
        defaults.update(overrides)
        return build_function_nodes(**defaults)

    def test_node_id_config_rehydrates_run_options(self):
        nodes = self._make(
            node_configs={self.NODE: {"runOptions": {"distribute": True}}}
        )
        assert nodes[0]["data"]["runOptions"] == {"distribute": True}

    def test_node_id_config_beats_the_fn_name_fallback(self):
        """Two call sites of one function can hold different settings; the
        fn_name map cannot express that, so node_id has to win."""
        nodes = self._make(
            saved_configs={"bandpass": {"runOptions": {"distribute": False}}},
            node_configs={self.NODE: {"runOptions": {"distribute": True}}},
        )
        assert nodes[0]["data"]["runOptions"] == {"distribute": True}

    def test_fn_name_fallback_still_applies_when_no_node_config(self):
        nodes = self._make(
            saved_configs={"bandpass": {"runOptions": {"distribute": True}}},
            node_configs={},
        )
        assert nodes[0]["data"]["runOptions"] == {"distribute": True}

    def test_every_key_the_panel_writes_is_rehydrated(self):
        """Rehydration must cover the same set FunctionSettingsPanel persists,
        or a setting saves and comes back missing -- indistinguishable, to the
        user, from not saving at all."""
        cfg = {
            "schemaSelection": {"exclude_levels": {"subject": ["SS01"]}},
            "schemaLevel": ["subject", "session"],
            "whereFilters": [{"variable": "x", "op": "==", "value": "1"}],
            "runOptions": {"distribute": True, "save": False},
        }
        data = self._make(node_configs={self.NODE: cfg})[0]["data"]
        for key, value in cfg.items():
            assert data[key] == value

    def test_absent_config_leaves_no_keys_behind(self):
        data = self._make(node_configs={})[0]["data"]
        assert "runOptions" not in data
        assert "schemaSelection" not in data


class TestPlacementQualifiedConfigRehydration:
    """The id the frontend saves config under is the FINAL id it sees --
    ``fn__{fn}__{cid}::{scope}`` for a node with a placement-qualified
    position -- but build_function_nodes runs before scope resolution and
    looks configs up by the bare id. apply_placement_configs is the second
    pass that closes that gap on the resolved node list.

    Symptom without it (2026-09-14, loadGaitRiteOneFile): every toggle
    writes fine (``update_node_config ... keys=['schemaLevel']`` in
    scistack.log), the DuckDB file watcher fires dag_updated ~2 s later, the
    refetched node carries no config, and the checkbox snaps back.

    See docs/claude/placement-qualified-ids.md.
    """

    CID = _cid("placed")
    KEY = ("loadGaitRiteOneFile", CID)
    BARE = f"fn__loadGaitRiteOneFile__{CID}"
    QUALIFIED = f"{BARE}::main"

    def _built(self, node_configs):
        from scistack_gui.domain.graph_builder import build_function_nodes

        return build_function_nodes(
            fn_input_params={self.KEY: {"path": "GaitRitePath"}},
            fn_outputs={self.KEY: {"GAITRiteLoaded"}},
            fn_constants={self.KEY: set()},
            fn_variants_map={self.KEY: []},
            fn_params_map={"loadGaitRiteOneFile": ["path"]},
            run_states={},
            matlab_functions={"loadGaitRiteOneFile"},
            saved_configs={"loadGaitRiteOneFile": None},
            node_configs=node_configs,
        )

    def _resolved(self, node_configs, scope="main"):
        """Build, then scope-resolve exactly as graph_service.build_graph
        does, with a placement-qualified position for the node."""
        from scistack_gui.domain.scope_filter import resolve_scope_view

        nodes = self._built(node_configs)
        positions_by_scope = {scope: {self.QUALIFIED: {"x": 0, "y": 0}}}
        nodes, _edges = resolve_scope_view(
            nodes, [], scope, manual_nodes={}, positions_by_scope=positions_by_scope
        )
        return nodes

    def test_resolved_id_is_placement_qualified(self):
        """Precondition for everything below: the canvas really does see the
        qualified id, so that is what it saves under."""
        nodes = self._resolved({})
        assert [n["id"] for n in nodes] == [self.QUALIFIED]

    def test_bare_lookup_alone_misses_a_qualified_config(self):
        """Documents the gap the second pass exists for: the config the
        frontend wrote is invisible to build_function_nodes."""
        nodes = self._resolved(
            {self.QUALIFIED: {"schemaLevel": ["subject", "session", "speed"]}}
        )
        assert "schemaLevel" not in nodes[0]["data"]

    def test_apply_placement_configs_rehydrates_qualified_config(self):
        from scistack_gui.domain.graph_builder import apply_placement_configs

        cfg = {
            "schemaLevel": ["subject", "session", "speed"],
            "runOptions": {"distribute": True, "save": True},
        }
        node_configs = {self.QUALIFIED: cfg}
        nodes = self._resolved(node_configs)
        applied = apply_placement_configs(nodes, node_configs)
        assert applied == 1
        assert nodes[0]["data"]["schemaLevel"] == cfg["schemaLevel"]
        assert nodes[0]["data"]["runOptions"] == cfg["runOptions"]

    def test_qualified_config_beats_bare_config(self):
        """Independent placements of one wiring may hold different settings;
        the id the user actually toggled under has to win."""
        from scistack_gui.domain.graph_builder import apply_placement_configs

        node_configs = {
            self.BARE: {"runOptions": {"distribute": False}},
            self.QUALIFIED: {"runOptions": {"distribute": True}},
        }
        nodes = self._resolved(node_configs)
        assert nodes[0]["data"]["runOptions"] == {"distribute": False}  # bare pass
        apply_placement_configs(nodes, node_configs)
        assert nodes[0]["data"]["runOptions"] == {"distribute": True}

    def test_bare_config_survives_when_no_qualified_config(self):
        """A node placed bare-then-graduated keeps its pre-graduation config
        until the user saves again under the new id."""
        from scistack_gui.domain.graph_builder import apply_placement_configs

        node_configs = {self.BARE: {"runOptions": {"distribute": True}}}
        nodes = self._resolved(node_configs)
        assert apply_placement_configs(nodes, node_configs) == 0
        assert nodes[0]["data"]["runOptions"] == {"distribute": True}

    def test_other_scopes_config_is_not_applied_here(self):
        from scistack_gui.domain.graph_builder import apply_placement_configs

        node_configs = {f"{self.BARE}::hyp1": {"runOptions": {"distribute": True}}}
        nodes = self._resolved(node_configs, scope="main")
        # Viewing main: the node is bare-placed nowhere and qualified only in
        # hyp1's config, so its main view has no config at all.
        assert apply_placement_configs(nodes, node_configs) == 0
        assert "runOptions" not in nodes[0]["data"]

    def test_orphan_config_is_warned_not_silently_ignored(self, caplog):
        """A config keyed by an id no node in the graph carries -- by exact
        OR bare id -- is the signature of an id-shape mismatch. It has to be
        visible in scistack.log; this class of bug is otherwise silent."""
        import logging

        from scistack_gui.domain.graph_builder import apply_placement_configs

        # A 16-hex suffix parses as a call id, so this is an orphan that is
        # NOT a stale fresh id: usually a node in another tab. DEBUG since
        # 2026-12-20 (it fired on every build); still in scistack-debug.log.
        node_configs = {"fn__someOtherFn__deadbeefdeadbeef::main": {"runOptions": {}}}
        nodes = self._resolved(node_configs)
        with caplog.at_level(logging.DEBUG, logger="scistack_gui.domain.graph_builder"):
            apply_placement_configs(nodes, node_configs)
        assert any(
            r.levelno == logging.DEBUG
            and "match no node in the resolved graph" in r.getMessage()
            and "fn__someOtherFn__deadbeefdeadbeef::main" in r.getMessage()
            for r in caplog.records
        )

    def test_settings_from_an_older_session_are_logged_at_info(self, caplog):
        """A fresh node's id (suffix not a call id) left behind before
        2026-09-15: settings no node reads again. INFO, and the user is told
        (stale_settings_warning)."""
        import logging

        from scistack_gui.domain.graph_builder import apply_placement_configs, config_orphans

        node_configs = {"fn__pandas.read_excel__7d4f43ad": {"runOptions": {}}}
        nodes = self._resolved(node_configs)
        assert config_orphans(nodes, node_configs) == (
            ["fn__pandas.read_excel__7d4f43ad"],
            ["fn__pandas.read_excel__7d4f43ad"],
        )
        with caplog.at_level(logging.INFO, logger="scistack_gui.domain.graph_builder"):
            apply_placement_configs(nodes, node_configs)
        assert any(
            r.levelno == logging.INFO
            and "from an older session" in r.getMessage()
            and "fn__pandas.read_excel__7d4f43ad" in r.getMessage()
            for r in caplog.records
        )

    def test_stale_settings_warning_names_the_function_not_the_ids(self):
        from scistack_gui.domain.graph_builder import stale_settings_warning

        assert stale_settings_warning([]) is None
        w = stale_settings_warning(
            ["fn__pandas.read_excel__7d4f43ad", "fn__pandas.read_excel__a3854067"]
        )
        assert w["kind"] == "stale_settings"
        assert w["function_name"] == "pandas.read_excel"
        assert w["message"].startswith("2 saved node settings from an older session")
        assert "7d4f43ad" not in w["message"]
        # No ``others``: the dialog would render it as "also wired the same".
        assert "others" not in w

    def test_config_for_a_graph_node_is_not_an_orphan(self, caplog):
        """Neither a qualified nor a bare key for a present node may trip the
        orphan WARN, or the log fills with noise and the real one is missed."""
        import logging

        from scistack_gui.domain.graph_builder import apply_placement_configs

        node_configs = {
            self.QUALIFIED: {"runOptions": {}},
            self.BARE: {"runOptions": {}},
            f"{self.BARE}::hyp1": {"runOptions": {}},
        }
        nodes = self._resolved(node_configs)
        with caplog.at_level(logging.DEBUG, logger="scistack_gui.domain.graph_builder"):
            apply_placement_configs(nodes, node_configs)
        assert not [
            r for r in caplog.records
            if "match no node" in r.getMessage() or "older session" in r.getMessage()
        ]


class TestManualInputOverrides:
    """graph_builder.manual_input_overrides — the one owner of "the edges
    visible on the DAG are the ground truth" for a history node's inputs
    (docs/claude/archive/manual-edges-on-history-nodes.md)."""

    FN = "grSides"

    def _wid(self, inputs, outputs=("GRTable",)):
        from scistack_gui.domain.graph_builder import wiring_id

        return wiring_id(self.FN, inputs, set(outputs), {})

    def _index(self, wid, *edges):
        from scistack_gui.domain.graph_builder import manual_edge_handle_index
        from scistack_gui.ids import fn_node_id

        return manual_edge_handle_index(
            [
                {
                    "id": f"manual__{i}",
                    "source": src,
                    "target": fn_node_id(self.FN, wid) + suffix,
                    "targetHandle": handle,
                }
                for i, (src, handle, suffix) in enumerate(edges)
            ],
        )

    def test_unbound_param_takes_the_manual_variable(self):
        from scistack_gui.domain.graph_builder import manual_input_overrides

        history = {"gr": "GAITRiteLoaded"}
        wid = self._wid(history)
        index = self._index(wid, ("var__Demographics", "in__side", ""))
        assert manual_input_overrides(self.FN, wid, history, set(), index) == {
            "side": "Demographics"
        }

    def test_placement_suffixes_on_both_endpoints_are_stripped(self):
        from scistack_gui.domain.graph_builder import manual_input_overrides

        history = {"gr": "GAITRiteLoaded"}
        wid = self._wid(history)
        index = self._index(wid, ("var__Demographics::main", "in__side", "::main"))
        assert manual_input_overrides(self.FN, wid, history, set(), index) == {
            "side": "Demographics"
        }

    def test_hidden_history_edge_plus_manual_edge_is_a_reconnect(self):
        from scistack_gui.domain.graph_builder import manual_input_overrides

        history = {"gr": "GAITRiteLoaded"}
        wid = self._wid(history)
        index = self._index(wid, ("var__OtherGR", "in__gr", ""))
        hidden = {connection_id("var__GAITRiteLoaded", fn_node_id(self.FN, wid), "in__gr")}
        assert manual_input_overrides(self.FN, wid, history, set(), index, None, hidden) == {
            "gr": "OtherGR"
        }

    def test_visible_history_edge_plus_manual_edge_is_each_of(self):
        # The same picture on a fresh node resolves to EachOf; a history
        # node must not silently ignore a wire the user can see.
        from scistack_gui.domain.graph_builder import manual_input_overrides

        history = {"gr": "GAITRiteLoaded"}
        wid = self._wid(history)
        index = self._index(wid, ("var__OtherGR", "in__gr", ""))
        assert manual_input_overrides(self.FN, wid, history, set(), index) == {
            "gr": ["GAITRiteLoaded", "OtherGR"]
        }

    def test_handle_without_a_manual_edge_is_left_alone(self):
        # Hidden-and-uncovered stays "disconnected" (reconcile's business),
        # and a visible history binding is simply not in the result.
        from scistack_gui.domain.graph_builder import manual_input_overrides

        history = {"gr": "GAITRiteLoaded", "other": "X"}
        wid = self._wid(history)
        index = self._index(wid, ("var__Demographics", "in__side", ""))
        hidden = {connection_id("var__X", fn_node_id(self.FN, wid), "in__other")}
        assert manual_input_overrides(self.FN, wid, history, set(), index, None, hidden) == {
            "side": "Demographics"
        }

    def test_non_variable_sources_are_ignored(self):
        from scistack_gui.domain.graph_builder import manual_input_overrides

        history = {"gr": "GAITRiteLoaded"}
        wid = self._wid(history)
        index = self._index(
            wid,
            ("pathInput__files", "in__side", ""),
            ("param__low_hz", "in__low_hz", ""),
            ("fn__other__abc", "in__side2", ""),
        )
        assert manual_input_overrides(self.FN, wid, history, set(), index) == {}

    def test_manual_variable_node_source_resolves_via_manual_nodes(self):
        from scistack_gui.domain.graph_builder import manual_input_overrides

        history = {"gr": "GAITRiteLoaded"}
        wid = self._wid(history)
        index = self._index(wid, ("mv_demo", "in__side", ""))
        manual_nodes = {"mv_demo": {"type": "variableNode", "label": "Demographics"}}
        assert manual_input_overrides(self.FN, wid, history, set(), index, manual_nodes) == {
            "side": "Demographics"
        }

    def test_edges_on_other_wirings_do_not_leak(self):
        from scistack_gui.domain.graph_builder import manual_input_overrides

        history = {"gr": "GAITRiteLoaded"}
        wid = self._wid(history)
        other = self._wid({"gr": "Other"})
        index = self._index(other, ("var__Demographics", "in__side", ""))
        assert manual_input_overrides(self.FN, wid, history, set(), index) == {}


class TestDocumentInputParams:
    """A function node's displayed inputs come from its STORED edges
    (``document_input_params``, plan-canvas-as-document Stage 3/5). It
    replaced the overlay that patched a history node's recorded inputs."""

    FN = "grSides"
    NODE = "fn__grSides__0123456789abcdef"

    def _nodes(self, input_params):
        return [
            {
                "id": self.NODE,
                "type": "functionNode",
                "data": {"label": self.FN, "input_params": dict(input_params), "constant_params": []},
            },
            {"id": "var__Demographics", "type": "variableNode", "data": {"label": "Demographics"}},
            {"id": "var__GAITRiteLoaded", "type": "variableNode", "data": {"label": "GAITRiteLoaded"}},
        ]

    def _edge(self, source, port, target=None):
        return {"id": f"e_{port}", "source": source, "target": target or self.NODE, "targetHandle": f"in__{port}"}

    def test_a_drawn_edge_fills_the_handle(self):
        nodes = self._nodes({"gr": "GAITRiteLoaded", "side": ""})
        edges = [
            self._edge("var__GAITRiteLoaded", "gr"),
            self._edge("var__Demographics", "side", target=f"{self.NODE}::main"),
        ]
        from scistack_gui.domain.graph_builder import document_input_params

        assert document_input_params(nodes, edges, {}) == 1
        assert nodes[0]["data"]["input_params"] == {"gr": "GAITRiteLoaded", "side": "Demographics"}

    def test_a_recorded_input_with_no_stored_edge_shows_unwired(self):
        """The user removed the edge: the handle must not keep the stale type."""
        from scistack_gui.domain.graph_builder import document_input_params

        nodes = self._nodes({"gr": "GAITRiteLoaded"})
        assert document_input_params(nodes, [], {}) == 1
        assert nodes[0]["data"]["input_params"] == {"gr": ""}

    def test_nothing_changes_when_the_edges_match(self):
        from scistack_gui.domain.graph_builder import document_input_params

        nodes = self._nodes({"gr": "GAITRiteLoaded"})
        assert document_input_params(nodes, [self._edge("var__GAITRiteLoaded", "gr")], {}) == 0
        assert nodes[0]["data"]["input_params"] == {"gr": "GAITRiteLoaded"}

    def test_each_of_shows_the_first_source(self):
        from scistack_gui.domain.graph_builder import document_input_params

        nodes = self._nodes({"gr": ""})
        edges = [self._edge("var__GAITRiteLoaded", "gr"), {**self._edge("var__Demographics", "gr"), "id": "e2"}]
        document_input_params(nodes, edges, {})
        assert nodes[0]["data"]["input_params"]["gr"] in ("GAITRiteLoaded", "Demographics")


class TestRunStatePropagationFollowsManualEdges:
    """Red must cross an edge the user drew.

    `docs/claude/archive/manual-edges-on-history-nodes.md`: **the edges visible on the
    DAG are the ground truth, for display and for execution.** Colour is the
    third consumer and never got the rule — it is computed from the recorded
    wiring ~200 lines before the overlay reaches the built nodes. So a step fed
    only by a drawn edge had no upstream at all as far as the cascade could see.

    Observed 2026-09-22: `loadGaitRiteOneFile` red, `grSides` and
    `calculateSymmetryOneVector` downstream of it green, because both read
    their inputs through drawn edges. Three red nodes out of fifteen, where the
    chain should have carried it to every one.
    """

    LOADER = "loadGaitRiteOneFile"
    MID = "grSides"

    def _graph(self):
        """loader → GAITRiteLoaded → mid → GAITRiteLoaded_UA, where `mid`'s
        input exists ONLY as a manual edge (history never bound it — the
        parameter was added to the signature after the recorded runs)."""
        loader_key = (self.LOADER, "call_loader")
        mid_key = (self.MID, "call_mid")
        fn_input_params = {loader_key: {}, mid_key: {}}
        fn_outputs = {
            loader_key: {"GAITRiteLoaded"},
            mid_key: {"GAITRiteLoaded_UA"},
        }
        return loader_key, mid_key, fn_input_params, fn_outputs

    def _manual_edge(self, fn, wid, source, handle):
        from scistack_gui.ids import fn_node_id

        return [
            {
                "id": "manual__1",
                "source": source,
                "target": fn_node_id(fn, wid) + "::main",
                "targetHandle": handle,
            }
        ]

    def test_without_the_overlay_red_stops_at_the_history_edge(self):
        """The old behaviour, pinned so the fix cannot be mistaken for noise."""
        from scistack_gui.domain.run_state import propagate_run_states

        loader_key, mid_key, fn_input_params, fn_outputs = self._graph()
        states = propagate_run_states(
            {loader_key: "red", mid_key: "green"}, fn_input_params, fn_outputs
        )
        assert states[f"fn__{self.LOADER}__call_loader"] == "red"
        assert states[f"fn__{self.MID}__call_mid"] == "green", (
            "with no recorded input, the mid step has no upstream to inherit from"
        )

    def test_the_overlay_carries_red_across_the_drawn_edge(self):
        from scistack_gui.domain.graph_builder import (
            input_params_with_manual_edges,
            wiring_id,
        )
        from scistack_gui.domain.run_state import propagate_run_states

        loader_key, mid_key, fn_input_params, fn_outputs = self._graph()
        mid_wid = wiring_id(self.MID, {}, {"GAITRiteLoaded_UA"}, {})
        overlaid = input_params_with_manual_edges(
            fn_input_params,
            fn_outputs,
            {loader_key: set(), mid_key: set()},
            {},
            self._manual_edge(
                self.MID, mid_wid, "var__GAITRiteLoaded::main", "in__grTableIn"
            ),
            token_for=identity_token,
        )
        assert overlaid[mid_key] == {"grTableIn": "GAITRiteLoaded"}

        states = propagate_run_states(
            {loader_key: "red", mid_key: "green"}, overlaid, fn_outputs
        )
        assert states[f"fn__{self.MID}__call_mid"] == "red", (
            "the drawn edge is visible on the canvas, so red travels along it"
        )
        assert states["var__GAITRiteLoaded_UA"] == "red", "and on downstream"

    def test_identity_is_untouched(self):
        """The overlay may never reach the dict `wiring_id` hashes: a renamed
        node orphans its saved position, scope and config (the placement-id
        lookup trap). The input mapping is returned as a COPY."""
        from scistack_gui.domain.graph_builder import (
            input_params_with_manual_edges,
            wiring_id,
        )

        loader_key, mid_key, fn_input_params, fn_outputs = self._graph()
        mid_wid = wiring_id(self.MID, {}, {"GAITRiteLoaded_UA"}, {})
        input_params_with_manual_edges(
            fn_input_params,
            fn_outputs,
            {loader_key: set(), mid_key: set()},
            {},
            self._manual_edge(
                self.MID, mid_wid, "var__GAITRiteLoaded::main", "in__grTableIn"
            ),
            token_for=identity_token,
        )
        assert fn_input_params[mid_key] == {}, "the caller's dict was mutated"
        assert wiring_id(self.MID, fn_input_params[mid_key], {"GAITRiteLoaded_UA"}, {}) == mid_wid

    def test_no_manual_edges_is_the_identity_function(self):
        from scistack_gui.domain.graph_builder import input_params_with_manual_edges

        loader_key, mid_key, fn_input_params, fn_outputs = self._graph()
        assert (
            input_params_with_manual_edges(
                fn_input_params, fn_outputs, {}, {}, [], identity_token
            )
            is fn_input_params
        )

    def test_an_each_of_binding_does_not_break_the_cascade(self):
        """A manual edge beside a still-visible history edge is an EachOf — a
        LIST. `set(params.values())` raised on it before; every source counts,
        so the worst of them wins."""
        from scistack_gui.domain.run_state import propagate_run_states

        consumer = ("consume", "call_c")
        producer_a = ("make_a", "call_a")
        producer_b = ("make_b", "call_b")
        states = propagate_run_states(
            {producer_a: "green", producer_b: "red", consumer: "green"},
            {
                producer_a: {},
                producer_b: {},
                consumer: {"v": ["A", "B"]},
            },
            {producer_a: {"A"}, producer_b: {"B"}, consumer: {"C"}},
        )
        assert states["fn__consume__call_c"] == "red"


class TestManualEdgeHandleIndexKeepsEveryEdge:
    """One handle can carry more than one manual edge, and the index has to
    hold them all.

    It kept the LAST one scanned, which cost two things. The documented one:
    two manual edges naming two variables on one handle showed only one
    source. The one found on 2026-09-22: the supersession rewrite could move
    only one edge per handle per build, so a node with two edges per handle
    needed two builds to migrate, did half the work each time, and logged
    "rewriting 2 manual edge(s)" twice — which read as the migration failing
    and retrying.
    """

    FN = "grSides"

    def _wid(self, inputs, outputs=("GRTable",)):
        from scistack_gui.domain.graph_builder import wiring_id

        return wiring_id(self.FN, inputs, set(outputs), {})

    def _edges(self, wid, *specs):
        from scistack_gui.ids import fn_node_id

        return [
            {
                "id": f"manual__{i}",
                "source": src,
                "target": fn_node_id(self.FN, wid) + suffix,
                "targetHandle": handle,
            }
            for i, (src, handle, suffix) in enumerate(specs)
        ]

    def test_two_edges_on_one_handle_are_both_indexed(self):
        from scistack_gui.domain.graph_builder import manual_edge_handle_index

        wid = self._wid({"gr": "GAITRiteLoaded"})
        index = manual_edge_handle_index(
            self._edges(
                wid,
                ("var__Demographics", "in__side", ""),
                ("var__Demographics", "in__side", "::main"),
            ),
        )
        assert len(index[(self.FN, wid, "in__side")]) == 2

    def test_two_variables_on_one_handle_are_an_each_of(self):
        """The documented Known limitation, closed."""
        from scistack_gui.domain.graph_builder import (
            manual_edge_handle_index,
            manual_input_overrides,
        )

        history = {"gr": "GAITRiteLoaded"}
        wid = self._wid(history)
        index = manual_edge_handle_index(
            self._edges(
                wid,
                ("var__Demographics", "in__side", ""),
                ("var__SideTable", "in__side", ""),
            ),
        )
        assert manual_input_overrides(self.FN, wid, history, set(), index) == {
            "side": ["Demographics", "SideTable"]
        }

    def test_the_same_variable_twice_is_not_an_each_of(self):
        """Two rows describing one wire are one source, not two."""
        from scistack_gui.domain.graph_builder import (
            manual_edge_handle_index,
            manual_input_overrides,
        )

        history = {"gr": "GAITRiteLoaded"}
        wid = self._wid(history)
        index = manual_edge_handle_index(
            self._edges(
                wid,
                ("var__Demographics", "in__side", ""),
                ("var__Demographics", "in__side", "::main"),
            ),
        )
        assert manual_input_overrides(self.FN, wid, history, set(), index) == {
            "side": "Demographics"
        }


class TestStatedWiringClaims:
    """A node STATES the wiring its drawn edges give it — rule 2 of
    ``domain.node_identity``.

    This replaces ``superseded_manual_input_overrides`` (deleted 2026-09-22,
    Stage 6 of ``.claude/plan-node-identity.md``). That function detected,
    AFTER a run, that a second node now held the wiring the overlay described
    — and then rewrote the manual edge onto it and carried every ``_intent``
    statement across. Under allocated node ids the second node never forms:
    the wiring the run records is claimed by the node that already stated it,
    so there is nothing to detect, rewrite or carry.

    The claim is computed from the STATED wiring, which is what the user
    controls, rather than from a repair applied to what happened.
    """

    FN = "grSides"

    def _wid(self, inputs):
        from scistack_gui.domain.graph_builder import wiring_id

        return wiring_id(self.FN, inputs, {"GRTable"}, {})

    def _claims(self, fn_input_params, fn_outputs, edges, current_by_node):
        from scistack_gui.domain.graph_builder import stated_wiring_claims

        return stated_wiring_claims(
            fn_input_params,
            fn_outputs,
            {},
            {},
            edges,
            {},
            frozenset(),
            current_by_node,
        )

    def test_the_node_the_edge_was_drawn_on_claims_the_wiring_a_run_records(self):
        from scistack_gui.ids import fn_node_id

        old_wid = self._wid({"gr": "GAITRiteLoaded"})
        new_wid = self._wid({"gr": "GAITRiteLoaded", "side": "Demographics"})
        old_id = fn_node_id(self.FN, old_wid)
        claims = self._claims(
            {(self.FN, old_wid): {"gr": "GAITRiteLoaded"}},
            {(self.FN, old_wid): {"GRTable"}},
            [
                {
                    "id": "manual__juqmgq",
                    "source": "var__Demographics::main",
                    "target": old_id + "::main",
                    "targetHandle": "in__side",
                }
            ],
            {old_id: old_wid},
        )

        assert claims == {(self.FN, new_wid): [old_id]}, (
            "the node with the drawn edge must claim the wiring its own run "
            "will record, or that run produces a second node"
        )

    def test_a_node_with_no_drawn_edge_claims_nothing(self):
        from scistack_gui.ids import fn_node_id

        old_wid = self._wid({"gr": "GAITRiteLoaded"})
        assert (
            self._claims(
                {(self.FN, old_wid): {"gr": "GAITRiteLoaded"}},
                {(self.FN, old_wid): {"GRTable"}},
                [],
                {fn_node_id(self.FN, old_wid): old_wid},
            )
            == {}
        )

    def test_a_wiring_with_no_node_yet_cannot_claim(self):
        """Nothing is stated by a node that does not exist.

        This is what makes ``resolve_identities`` a single pass: a node whose
        id did not exist a moment ago has no edges drawn onto it, so nothing
        minted in a pass can claim anything in the same pass.
        """
        old_wid = self._wid({"gr": "GAITRiteLoaded"})
        assert (
            self._claims(
                {(self.FN, old_wid): {"gr": "GAITRiteLoaded"}},
                {(self.FN, old_wid): {"GRTable"}},
                [
                    {
                        "id": "manual__1",
                        "source": "var__Demographics",
                        "target": f"fn__{self.FN}__{old_wid}",
                        "targetHandle": "in__side",
                    }
                ],
                {},
            )
            == {}
        )

    def test_an_each_of_overlay_claims_every_sources_wiring(self):
        """Provenance stores one variable type per input, so an EachOf run
        splits into ONE WIRING PER SOURCE — and the node states every one.

        Claiming only the first is how the second source's run would still
        fork a node: the run writes both shapes and only one is spoken for.
        This is the case the deleted ``superseded_manual_input_overrides``
        handled by reading the variable off the edge rather than off the
        override list.
        """
        from scistack_gui.ids import fn_node_id

        old_wid = self._wid({"gr": "GAITRiteLoaded"})
        other_wid = self._wid({"gr": "OtherGR"})
        old_id = fn_node_id(self.FN, old_wid)
        claims = self._claims(
            {(self.FN, old_wid): {"gr": "GAITRiteLoaded"}},
            {(self.FN, old_wid): {"GRTable"}},
            [
                {
                    "id": "manual__1",
                    "source": "var__OtherGR",
                    "target": old_id,
                    "targetHandle": "in__gr",
                }
            ],
            {old_id: old_wid},
        )

        # The node's OWN wiring is not a claim (it is already its key); the
        # other source's is.
        assert claims == {(self.FN, other_wid): [old_id]}

    def test_every_edge_on_a_handle_is_considered_in_one_pass(self):
        """Observed 2026-09-22: the handle index surfaced one edge at a time,
        so a node with two edges per handle needed two builds and did half the
        work each time. The claim must be reached in ONE pass."""
        from scistack_gui.ids import fn_node_id

        old_wid = self._wid({"gr": "GAITRiteLoaded"})
        new_wid = self._wid({"gr": "GAITRiteLoaded", "side": "Demographics"})
        old_id = fn_node_id(self.FN, old_wid)
        edges = [
            {
                "id": f"manual__{i}",
                "source": "var__Demographics::main",
                "target": old_id + "::main",
                "targetHandle": "in__side",
            }
            for i in range(2)
        ]
        claims = self._claims(
            {(self.FN, old_wid): {"gr": "GAITRiteLoaded"}},
            {(self.FN, old_wid): {"GRTable"}},
            edges,
            {old_id: old_wid},
        )

        assert claims == {(self.FN, new_wid): [old_id]}
        assert len(claims[(self.FN, new_wid)]) == 1, "one node, not one per edge"

    def test_two_nodes_sharing_a_current_shape_both_claim(self):
        """§7b, seen from here. Two nodes with the same current wiring and the
        same edge drawn on each both claim — and the resolution is supposed to
        REPORT that, so collapsing them to one node here would hide it."""
        from scistack_gui.ids import fn_node_id

        old_wid = self._wid({"gr": "GAITRiteLoaded"})
        new_wid = self._wid({"gr": "GAITRiteLoaded", "side": "Demographics"})
        first, second = fn_node_id(self.FN, "a" * 16), fn_node_id(self.FN, "b" * 16)
        claims = self._claims(
            {(self.FN, old_wid): {"gr": "GAITRiteLoaded"}},
            {(self.FN, old_wid): {"GRTable"}},
            [
                {
                    "id": f"manual__{i}",
                    "source": "var__Demographics",
                    "target": node_id,
                    "targetHandle": "in__side",
                }
                for i, node_id in enumerate((first, second))
            ],
            {first: old_wid, second: old_wid},
        )

        assert sorted(claims[(self.FN, new_wid)]) == sorted([first, second])


# ---------------------------------------------------------------------------
# Declared-only Parameters/PathInputs are off the canvas until placed
# ---------------------------------------------------------------------------


class TestDeclaredOnlyNodesStartOffCanvas:
    """A new database opened with every source-declared Parameter and
    PathInput already on the root canvas: they had no position, and an
    unplaced node defaults to root. History earns that default; a bare
    declaration lives in the sidebar until dragged onto a canvas or wired."""

    PI_ENTRY = {"template": "{s}/f.csv", "root_folder": None, "alternate_templates": []}

    def _declared_graph(self):
        nodes = build_parameter_nodes(
            {}, source_parameters={"hz": Parameter(20)}
        )
        nodes += build_path_input_nodes({"raw": {**self.PI_ENTRY, "functions": set()}})
        return nodes

    def _root_view(self, nodes, edges=(), positions_by_scope=None):
        from scistack_gui.domain.scope_filter import resolve_scope_view
        from scistack_gui.ids import ROOT_SCOPE

        return resolve_scope_view(
            nodes,
            list(edges),
            ROOT_SCOPE,
            manual_nodes={},
            positions_by_scope=positions_by_scope or {},
        )

    def test_source_only_nodes_are_flagged(self):
        from scistack_gui.domain.scope_filter import DECLARED_ONLY

        assert all(n["data"][DECLARED_ONLY] for n in self._declared_graph())

    def test_history_backed_nodes_are_not_flagged(self):
        from scistack_gui.domain.scope_filter import DECLARED_ONLY

        param = build_parameter_nodes(
            {"hz": {"20": 3}}, source_parameters={"hz": Parameter(20)}
        )
        pi = build_path_input_nodes(
            {"raw": {**self.PI_ENTRY, "functions": {(("load", "c1"), "path")}}}
        )
        assert not param[0]["data"][DECLARED_ONLY]
        assert not pi[0]["data"][DECLARED_ONLY]

    def test_new_database_root_canvas_is_blank(self):
        nodes, edges = self._root_view(self._declared_graph())
        assert nodes == [] and edges == []

    def test_placed_declared_node_is_shown(self):
        from scistack_gui.ids import ROOT_SCOPE, placement_id

        placed = placement_id("param__hz", ROOT_SCOPE)
        nodes, _ = self._root_view(
            self._declared_graph(),
            positions_by_scope={ROOT_SCOPE: {placed: {"x": 0, "y": 0}}},
        )
        assert [n["id"] for n in nodes] == [placed]

    def test_wired_declared_node_is_shown_with_its_edge(self):
        """An unmoved node the user already wired must not strand the edge."""
        fn = {"id": "fn__f__abc", "type": "functionNode", "data": {"label": "f"}}
        edge = {"id": "manual__1", "source": "pathInput__raw", "target": fn["id"]}
        nodes, edges = self._root_view(self._declared_graph() + [fn], [edge])
        assert sorted(n["id"] for n in nodes) == ["fn__f__abc", "pathInput__raw"]
        assert edges == [edge]


class TestUnproducedOutputs:
    """graph_builder.unproduced_output_fkeys — the output-side mirror of
    input_params_with_manual_edges. scistack.log 2026-10-17: pandas.read_csv,
    rewired from the hidden RatingsData to a new empty Rating, stayed green."""

    FN = "pandas.read_csv"
    KEY = (FN, "call_csv")
    RATING = "var__Rating__pfh2a8"
    MANUAL_NODES = {RATING: {"type": "variableNode", "label": "Rating"}}

    def _site(self, outputs):
        return {self.KEY: {}}, {self.KEY: set(outputs)}

    def _edge_to(self, target, outputs):
        wid = wiring_id(self.FN, {}, set(outputs), {})
        return [{"id": "manual__o", "source": fn_node_id(self.FN, wid), "target": target}]

    def _unproduced(self, outputs, edges):
        from scistack_gui.domain.graph_builder import unproduced_output_fkeys

        fn_input_params, fn_outputs = self._site(outputs)
        return unproduced_output_fkeys(
            fn_input_params, fn_outputs, {}, edges, identity_token, self.MANUAL_NODES
        )

    def test_a_drawn_output_never_recorded_is_unproduced(self):
        edges = self._edge_to(self.RATING, {"RatingsData"})
        assert self._unproduced({"RatingsData"}, edges) == {self.KEY: ["Rating"]}

    def test_a_drawn_output_already_recorded_is_fine(self):
        edges = self._edge_to("var__RatingsData::main", {"RatingsData"})
        assert self._unproduced({"RatingsData"}, edges) == {}

    def test_no_manual_edges_means_nothing_forced(self):
        assert self._unproduced({"RatingsData"}, []) == {}

    def test_the_forced_red_cascades_downstream(self):
        """Fed into pass 1 as a red own state, the ordinary cascade carries
        it to the recorded output too."""
        from scistack_gui.domain.run_state import propagate_run_states

        fn_input_params, fn_outputs = self._site({"RatingsData"})
        forced = self._unproduced(
            {"RatingsData"}, self._edge_to(self.RATING, {"RatingsData"})
        )
        own = {k: ("red" if k in forced else "green") for k in fn_input_params}
        states = propagate_run_states(own, fn_input_params, fn_outputs)
        assert states[fn_node_id(*self.KEY)] == "red"


class TestOneMatlabFunctionAtTwoCallSites:
    """scistack-debug.log 2026-12-11: splitTrialsByGaitCycle is placed twice,
    writing SegmentedEMG from `tableOut` at one call site and SegmentedXSENS
    at the other. `matlab_param_to_class` was keyed by function, so it held
    `{'tableOut': 'SegmentedEMG'}` for both: the XSENS site's node rendered
    `out__tableOut` while its edge named `out__SegmentedXSENS`, which React
    Flow drops (44 "will not render" WARNs)."""

    FN = "split"
    EMG, XSENS = (FN, _cid("emg-site")), (FN, _cid("xsens-site"))
    OUTPUTS = {EMG: {"SegmentedEMG"}, XSENS: {"SegmentedXSENS"}}

    def _mapping(self):
        from scistack_gui.services.graph_service import _call_site_param_to_class

        function_map = {"tableOut": "SegmentedEMG"}
        mapping: dict = {self.FN: function_map}
        for key, outputs in self.OUTPUTS.items():
            mapping[key] = _call_site_param_to_class(function_map, ["tableOut"], outputs, {})
        return mapping

    def _nodes(self, mapping):
        return {
            n["id"]: n
            for n in build_function_nodes(
                fn_input_params={k: {} for k in self.OUTPUTS},
                fn_outputs=self.OUTPUTS,
                fn_constants={k: set() for k in self.OUTPUTS},
                fn_variants_map={k: [] for k in self.OUTPUTS},
                fn_params_map={self.FN: []},
                run_states={},
                matlab_functions={self.FN},
                saved_configs={self.FN: None},
                matlab_output_order={self.FN: ["tableOut"]},
                matlab_param_to_class=mapping,
            )
        }

    def _edges(self, mapping):
        return build_edges(
            fn_input_params={},
            fn_outputs=self.OUTPUTS,
            const_fns={},
            path_inputs={},
            manual_edges=[],
            hidden_ids=set(),
            matlab_param_to_class=mapping,
        )

    def test_each_call_site_maps_the_output_to_the_class_it_wrote(self):
        mapping = self._mapping()
        assert mapping[self.EMG] == {"tableOut": "SegmentedEMG"}
        assert mapping[self.XSENS] == {"tableOut": "SegmentedXSENS"}

    def test_every_output_edge_names_a_handle_its_node_renders(self, caplog):
        mapping = self._mapping()
        with caplog.at_level("WARNING"):
            nodes = self._nodes(mapping)
        assert not [m for m in caplog.messages if "will not render" in m]
        edges = [e for e in self._edges(mapping) if e["source"] in nodes]
        assert len(edges) == 2
        for edge in edges:
            handles = {f"out__{h}" for h in nodes[edge["source"]]["data"]["output_types"]}
            assert edge["sourceHandle"] in handles, (edge, handles)
        classes = {
            nid: n["data"]["output_classes"] for nid, n in nodes.items()
        }
        assert classes == {
            fn_node_id(*self.EMG): ["SegmentedEMG"],
            fn_node_id(*self.XSENS): ["SegmentedXSENS"],
        }

    def test_the_function_map_alone_reproduces_the_bug(self, caplog):
        """The fence: with only the per-function entry the second site still
        mismatches, so this class's other tests are testing the fix."""
        with caplog.at_level("WARNING"):
            self._nodes({self.FN: {"tableOut": "SegmentedEMG"}})
        assert [m for m in caplog.messages if "will not render" in m]

    def test_a_line_drawn_from_the_node_fills_an_output_it_has_not_written(self):
        from scistack_gui.services.graph_service import _call_site_param_to_class

        site = _call_site_param_to_class(
            {"a": "A"}, ["a", "b"], {"A"}, {"b": "NewVar", "a": "Ignored"}
        )
        assert site == {"a": "A", "b": "NewVar"}

    def test_two_open_names_are_not_guessed(self):
        from scistack_gui.services.graph_service import _call_site_param_to_class

        assert _call_site_param_to_class({}, ["a", "b"], {"X", "Y"}, {}) == {}

    def test_a_site_with_nothing_of_its_own_reads_the_function_map(self):
        from scistack_gui.domain.graph_builder import param_to_class_of

        mapping = {self.FN: {"tableOut": "SegmentedEMG"}, self.EMG: {}}
        assert param_to_class_of(mapping, *self.EMG) == {"tableOut": "SegmentedEMG"}


class TestUnreflectedRunOptions:
    """A node's stored distribute / as_table are intent; its rows are fact.
    When the last saved live run used other options the node says so
    (2026-12-17, docs/claude/live-vs-history.md)."""

    @staticmethod
    def _node(run_options, rows):
        return {
            "id": "fn__f__n",
            "type": "functionNode",
            "data": {"label": "f", "runOptions": run_options, "variants": rows},
        }

    @staticmethod
    def _row(saved, distribute=False, as_table=(), **extra):
        return {
            "constants": {},
            "last_saved": saved,
            "distribute": distribute,
            "as_table": list(as_table),
            **extra,
        }

    def _mark(self, node):
        from scistack_gui.domain.graph_builder import mark_unreflected_run_options

        mark_unreflected_run_options([node])
        return node["data"].get("unreflectedRunOptions")

    def test_agreeing_options_are_not_marked(self):
        node = self._node({"distribute": "group"}, [self._row("2026-01-02", "group")])
        assert self._mark(node) is None

    def test_a_changed_option_is_marked_against_the_newest_run(self):
        node = self._node(
            {"distribute": "group"},
            [self._row("2026-01-02", "group"), self._row("2026-01-03", False)],
        )
        assert self._mark(node) == {"distribute": {"stated": "group", "recorded": False}}

    def test_as_table_true_agrees_with_any_recorded_inputs(self):
        node = self._node({"as_table": True}, [self._row("2026-01-02", as_table=["signal"])])
        assert self._mark(node) is None
        node = self._node({"as_table": True}, [self._row("2026-01-02")])
        assert self._mark(node) == {"as_table": {"stated": True, "recorded": []}}

    def test_a_node_with_no_live_run_is_not_marked(self):
        staged = {"constants": {}, "state": "pending", "staged": True}
        assert self._mark(self._node({"distribute": "group"}, [staged])) is None
        assert self._mark(self._node({"distribute": "group"}, [])) is None
