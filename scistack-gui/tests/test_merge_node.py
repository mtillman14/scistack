"""The Merge node (docs/claude/merge-node.md): canvas -> run, history ->
canvas, MATLAB and code export all spell one Merge the same way.

Pure-domain tests (no database): edge resolution, identity keys, the
history-drawn node and edges, the wiring refusals, and both renderers.
"""

from __future__ import annotations

import json

import pytest

from scistack_gui.domain.edge_resolver import (
    BINDING_MERGE,
    loadable_bindings,
    merge_binding,
    merge_binding_key,
    resolve_function_edges,
    variable_types_view,
)
from scistack_gui.ids import merge_slot_handle, merge_slot_of

FN = "fn__analyze__abc123"
MERGE = "merge__gait_force__1a2b3c4d"


def _merge_nodes(how=None):
    meta = {"type": "mergeNode", "label": "gait_force"}
    if how:
        meta["config"] = {"mergeHow": how}
    return {MERGE: meta}


def _edges(*slots):
    """Variables into the Merge's slots, then Merge -> analyze(data)."""
    edges = [
        {"id": f"e{n}", "source": f"var__{t}", "target": MERGE, "targetHandle": merge_slot_handle(n)}
        for n, t in slots
    ]
    edges.append(
        {"id": "eout", "source": MERGE, "target": FN, "sourceHandle": "out__merge",
         "targetHandle": "in__data"}
    )
    return edges


# ---------------------------------------------------------------------------
# Slots
# ---------------------------------------------------------------------------


def test_slot_handles_round_trip():
    assert merge_slot_of(merge_slot_handle(7)) == 7
    assert merge_slot_of("in__data") is None
    assert merge_slot_of(None) is None


# ---------------------------------------------------------------------------
# Canvas -> binding
# ---------------------------------------------------------------------------


def test_merge_node_binds_its_variables_in_slot_order():
    # Slot 3 drawn before slot 0: join order is the slot order, not edge order.
    resolved = resolve_function_edges({FN}, _edges((3, "Force"), (0, "Gait")), _merge_nodes(), {})
    assert resolved.bindings["data"] == merge_binding("gait_force", "exact", ["Gait", "Force"])


def test_a_closed_gap_renames_nothing():
    """Slots 0 and 2 (slot 1 disconnected): still a two-variable Merge."""
    resolved = resolve_function_edges({FN}, _edges((0, "Gait"), (2, "Force")), _merge_nodes(), {})
    assert resolved.bindings["data"]["ref"]["tables"] == ["Gait", "Force"]


def test_how_comes_from_the_node_config():
    resolved = resolve_function_edges(
        {FN}, _edges((0, "Gait"), (1, "Force")), _merge_nodes(how="left"), {}
    )
    assert resolved.bindings["data"]["ref"]["how"] == "left"


def test_one_variable_is_not_a_merge():
    resolved = resolve_function_edges({FN}, _edges((0, "Gait")), _merge_nodes(), {})
    assert "data" not in resolved.bindings


def test_a_history_merge_id_resolves_without_a_row():
    """merge__{name} before adoption stored a row: name from the id."""
    edges = [
        {"id": "a", "source": "var__Gait", "target": "merge__gm", "targetHandle": "in__m0"},
        {"id": "b", "source": "var__Force", "target": "merge__gm", "targetHandle": "in__m1"},
        {"id": "c", "source": "merge__gm", "target": FN, "targetHandle": "in__data"},
    ]
    resolved = resolve_function_edges({FN}, edges, {}, {})
    assert resolved.bindings["data"]["ref"]["name"] == "gm"


# ---------------------------------------------------------------------------
# Identity: the canvas key equals what scidb records (Merge.to_key())
# ---------------------------------------------------------------------------


def test_canvas_key_equals_scifor_to_key():
    from scifor import Merge

    class Gait:
        pass

    class Force:
        pass

    ref = {"name": "gait_force", "how": "left", "tables": ["Gait", "Force"]}
    assert merge_binding_key(ref) == Merge(Gait, Force, name="gait_force", how="left").to_key()


def test_identity_view_carries_the_merge_key():
    b = {"data": merge_binding("gm", "outer", ["A", "B"]), "x": {"kind": "variable", "ref": ["C"]}}
    view = variable_types_view(b)
    assert view["x"] == "C"
    assert json.loads(view["data"])["how"] == "outer"


def test_a_merge_is_loadable():
    b = {"data": merge_binding("gm", "exact", ["A", "B"])}
    assert loadable_bindings(b) == b


# ---------------------------------------------------------------------------
# History -> canvas
# ---------------------------------------------------------------------------


def _history():
    from scifor.merge import merge_key

    key = merge_key("gm", "left", ["Gait", "Force"])
    return {("analyze", "cid1"): {"data": key, "side": "Demo"}}


def test_history_draws_one_merge_node():
    from scistack_gui.domain.graph_builder import build_merge_nodes, merge_specs_from_history

    [node] = build_merge_nodes(merge_specs_from_history(_history()))
    assert node["id"] == "merge__gm"
    assert node["type"] == "mergeNode"
    assert node["data"]["how"] == "left"
    assert node["data"]["constituents"] == ["Gait", "Force"]
    assert "left" in node["data"]["hows"]


def test_history_edges_go_through_the_merge_node():
    from scistack_gui.domain.graph_builder import build_edges

    edges = build_edges(_history(), {}, {}, {}, [], set())
    pairs = {(e["source"], e["target"], e.get("targetHandle")) for e in edges}
    assert ("merge__gm", "fn__analyze__cid1", "in__data") in pairs
    assert ("var__Gait", "merge__gm", "in__m0") in pairs
    assert ("var__Force", "merge__gm", "in__m1") in pairs
    assert not any(s.startswith("var__{") for s, _t, _h in pairs), "the key is not a variable"


def test_two_definitions_of_one_name_are_flagged():
    from scifor.merge import merge_key

    from scistack_gui.domain.graph_builder import merge_specs_from_history

    hist = {
        ("f", "c1"): {"d": merge_key("gm", "left", ["A", "B"])},
        ("g", "c2"): {"d": merge_key("gm", "inner", ["A", "B"])},
    }
    assert merge_specs_from_history(hist)["gm"]["conflict"] is True


def test_connection_ids_agree_for_drawn_and_history_merge():
    from scistack_gui.domain.graph_builder import connection_id

    manual = {"merge__gm__abcd1234": {"type": "mergeNode", "label": "gm"}}
    drawn = connection_id("merge__gm__abcd1234", FN, "in__data", manual)
    history = connection_id("merge__gm", FN, "in__data", manual)
    assert drawn == history
    assert "mg:gm" in drawn


# ---------------------------------------------------------------------------
# Wiring refusals (layout_service.put_edge)
# ---------------------------------------------------------------------------


def _refuse(source, target, handle, existing=()):
    from scistack_gui.services.layout_service import _refuse_illegal_merge_wire

    _refuse_illegal_merge_wire(_merge_nodes(), list(existing), source, target, handle)


def test_a_variable_onto_an_empty_slot_is_fine():
    _refuse("var__Gait", MERGE, "in__m0")


@pytest.mark.parametrize(
    "source, handle, fragment",
    [
        ("pathInput__p", "in__m0", "only variables"),
        ("param__x", "in__m0", "only variables"),
        ("var__Gait", "in__data", "input ports"),
    ],
)
def test_refused_merge_inputs(source, handle, fragment):
    from scistack_gui.services.layout_service import MergeWireError

    with pytest.raises(MergeWireError, match=fragment):
        _refuse(source, MERGE, handle)


def test_a_merge_cannot_feed_a_merge():
    from scistack_gui.services.layout_service import MergeWireError, _refuse_illegal_merge_wire

    nodes = {**_merge_nodes(), "merge__other__1": {"type": "mergeNode", "label": "other"}}
    with pytest.raises(MergeWireError, match="cannot feed another Merge"):
        _refuse_illegal_merge_wire(nodes, [], "merge__other__1", MERGE, "in__m0")


def test_an_occupied_slot_is_refused():
    from scistack_gui.services.layout_service import MergeWireError

    taken = [{"source": "var__A", "target": MERGE, "targetHandle": "in__m0"}]
    with pytest.raises(MergeWireError, match="already has a variable"):
        _refuse("var__Gait", MERGE, "in__m0", taken)


def test_a_merge_fed_argument_takes_nothing_else():
    from scistack_gui.services.layout_service import MergeWireError

    fed = [{"source": MERGE, "target": FN, "targetHandle": "in__data"}]
    with pytest.raises(MergeWireError, match="fed by a Merge"):
        _refuse("var__Gait", FN, "in__data", fed)
    other = [{"source": "var__Gait", "target": FN, "targetHandle": "in__data"}]
    with pytest.raises(MergeWireError, match="takes the Merge alone"):
        _refuse(MERGE, FN, "in__data", other)


# ---------------------------------------------------------------------------
# Renderers: MATLAB command and code export
# ---------------------------------------------------------------------------


def test_matlab_command_renders_scidb_merge():
    from scistack_gui.services.matlab_command_format import _variable_input_items

    items = dict(
        _variable_input_items({"data": {"merge": {"name": "gm", "how": "left", "tables": ["A", "B"]}}})
    )
    assert items["data"] == 'scidb.Merge(A(), B(), name="gm", how="left")'


def test_matlab_history_key_renders_scidb_merge():
    from scifor.merge import merge_key

    from scistack_gui.services.matlab_command_format import collect_var_types

    variants = [{"function_name": "f", "output_type": "Out",
                 "input_types": {"data": merge_key("gm", "exact", ["A", "B"])}}]
    assert collect_var_types(variants) >= {"A", "B", "Out"}


def test_code_export_spells_python_and_matlab():
    from scifor import Merge

    from scistack_gui.services.code_export_service import _matlab_literal, _py_literal

    class A:
        pass

    class B:
        pass

    m = Merge(A, B, name="gm", how="left")
    assert _py_literal(m) == "Merge(A, B, name='gm', how='left')"
    assert _matlab_literal(m) == 'scidb.Merge(A(), B(), name="gm", how="left")'
    assert _py_literal(Merge(A, B, name="gm")) == "Merge(A, B, name='gm')"


def test_binding_kind_constant():
    assert BINDING_MERGE == "merge"


# ---------------------------------------------------------------------------
# Per-port settings: columns, excl, Fixed / Variant / AcrossVariants
# (.claude/plan-merge-column-selection.md, plan-merge-constituent-wrappers.md)
# ---------------------------------------------------------------------------


def _merge_nodes_with_inputs(inputs, how=None):
    nodes = _merge_nodes(how)
    nodes[MERGE].setdefault("config", {})["mergeInputs"] = inputs
    return nodes


def _port(columns=None, excl=None, wrappers=None):
    out = {}
    if columns:
        out["columns"] = columns
    if excl:
        out["excl"] = excl
    if wrappers:
        out["wrappers"] = wrappers
    return out


def test_a_selected_port_rides_on_the_binding():
    resolved = resolve_function_edges(
        {FN},
        _edges((0, "Gait"), (2, "Force")),
        _merge_nodes_with_inputs({"m0": _port(["stride", "cadence"]), "m1": _port(["ghost"])}),
        {},
    )
    # m1 is not wired (slot 2 is): its stale settings are ignored.
    assert resolved.bindings["data"] == merge_binding(
        "gait_force", "exact", ["Gait", "Force"], [_port(["stride", "cadence"]), {}]
    )
    assert resolved.bindings["data"]["ref"]["inputs"] == [{"columns": ["stride", "cadence"]}, {}]


def test_plain_ports_leave_the_binding_unchanged():
    """Every Merge drawn before port settings existed keeps its identity."""
    resolved = resolve_function_edges(
        {FN}, _edges((0, "Gait"), (1, "Force")), _merge_nodes_with_inputs({"m0": {}}), {}
    )
    assert "inputs" not in resolved.bindings["data"]["ref"]
    assert merge_binding("g", "exact", ["A", "B"], [{}, {}]) == merge_binding("g", "exact", ["A", "B"])


class _Shapes:
    """Code-side Merges and the port settings the canvas stores for them."""

    @staticmethod
    def cases():
        from scidb import AcrossVariants, BaseVariable, ColumnSelection, Fixed, Variant

        class MsGait(BaseVariable):
            pass

        class MsForce(BaseVariable):
            pass

        fixed = {"kind": "fixed", "values": {"session": "BL"}}
        variant = {"kind": "variant", "values": {"method": "a"}}
        pooled = {"kind": "across_variants"}
        return {
            "selection": (MsGait["stride"], _port(["stride"])),
            "two columns": (MsGait[["a", "b"]], _port(["a", "b"])),
            "excl": (ColumnSelection(MsGait, None, excl_columns=["c"]), _port(excl=["c"])),
            "Fixed": (Fixed(MsGait, session="BL"), _port(wrappers=[fixed])),
            "Fixed(selection)": (Fixed(MsGait["stride"], session="BL"),
                                 _port(["stride"], wrappers=[fixed])),
            "Variant": (Variant(MsGait, method="a"), _port(wrappers=[variant])),
            "Variant dotted": (Variant(MsGait, **{"bandpass.low_hz": 20}),
                               _port(wrappers=[{"kind": "variant",
                                                "values": {"bandpass.low_hz": 20}}])),
            "AcrossVariants": (AcrossVariants(MsGait), _port(wrappers=[pooled])),
            "Fixed(Variant)": (Fixed(Variant(MsGait, method="a"), session="BL"),
                               _port(wrappers=[fixed, variant])),
            "AcrossVariants(Fixed)": (AcrossVariants(Fixed(MsGait, session="BL")),
                                      _port(wrappers=[pooled, fixed])),
        }, MsGait, MsForce


@pytest.mark.parametrize("label", list(_Shapes.cases()[0]))
def test_canvas_key_equals_code_key(label):
    """A canvas port's settings hash exactly as code's constituent does -- the
    port settings are IN the recorded __merge__ key."""
    from scidb import Merge

    cases, _gait, force = _Shapes.cases()
    constituent, port = cases[label]
    ref = merge_binding("gf", "left", ["MsGait", "MsForce"], [port, {}])["ref"]
    code = Merge(constituent, force, name="gf", how="left")
    assert merge_binding_key(ref) == code.to_key()


@pytest.mark.parametrize("label", list(_Shapes.cases()[0]))
def test_history_round_trip_rebuilds_the_same_merge(label):
    """Code run -> history node -> adoption (mergeInputs) -> canvas binding:
    same key, nothing dropped (the identity-audit gap, 2026-12-03)."""
    from scidb import Merge

    from scistack_gui.domain.graph_builder import build_merge_nodes, merge_specs_from_history

    cases, _gait, force = _Shapes.cases()
    constituent, port = cases[label]
    key = Merge(constituent, force, name="gm").to_key()
    [node] = build_merge_nodes(merge_specs_from_history({("f", "c1"): {"data": key}}))
    assert node["data"]["constituents"] == ["MsGait", "MsForce"]
    assert node["data"]["recorded_inputs"] == {"m0": port}
    assert node["data"]["unreproducible"] == []

    nodes = {MERGE: {"type": "mergeNode", "label": "gm",
                     "config": {"mergeInputs": node["data"]["recorded_inputs"]}}}
    resolved = resolve_function_edges({FN}, _edges((0, "MsGait"), (1, "MsForce")), nodes, {})
    assert merge_binding_key(resolved.bindings["data"]["ref"]) == key


def test_removing_a_wrapper_changes_the_key():
    port = _port(wrappers=[{"kind": "fixed", "values": {"session": "BL"}}])
    with_pin = merge_binding("g", "exact", ["A", "B"], [port, {}])["ref"]
    without = merge_binding("g", "exact", ["A", "B"], [{}, {}])["ref"]
    assert merge_binding_key(with_pin) != merge_binding_key(without)


def test_an_unrepresentable_constituent_is_flagged_and_keeps_its_key():
    """Spelled by code in a shape a spec cannot describe: drawn with a flag,
    the recorded spelling kept as identity, and a canvas run refused."""
    from scifor.merge import merge_key

    from scistack_gui.domain.edge_resolver import merge_unreproducible_ports
    from scistack_gui.domain.graph_builder import build_merge_nodes, merge_specs_from_history

    odd = "DataFrame['x']"
    key = merge_key("gm", "exact", [odd, "Force"])
    [node] = build_merge_nodes(merge_specs_from_history({("f", "c1"): {"data": key}}))
    assert node["data"]["unreproducible"] == ["m0"]
    assert node["data"]["recorded_inputs"] == {"m0": {"unreproducible": odd}}

    nodes = {MERGE: {"type": "mergeNode", "label": "gm",
                     "config": {"mergeInputs": node["data"]["recorded_inputs"]}}}
    resolved = resolve_function_edges({FN}, _edges((0, "Gait"), (1, "Force")), nodes, {})
    ref = resolved.bindings["data"]["ref"]
    assert merge_binding_key(ref) == key
    assert merge_unreproducible_ports(ref) == [(1, odd)]


def test_run_refuses_an_unreproducible_port(populated_db):
    from scifor.failures import ActionableError

    from scistack_gui.services.execution_service import build_run_inputs

    target = {"constants": {}, "bindings": {"signal": merge_binding(
        "sig", "exact", ["RawSignal", "FilteredSignal"], [{"unreproducible": "DataFrame['x']"}, {}]
    )}}
    with pytest.raises(ActionableError, match="cannot rebuild"):
        build_run_inputs(target, "bandpass_filter", populated_db)


def test_run_inputs_build_the_wrappers(populated_db):
    from scidb import AcrossVariants, Fixed, Variant
    from scifor import ColumnSelection

    from scistack_gui.services.execution_service import build_run_inputs

    ports = [
        _port(["a"], wrappers=[{"kind": "fixed", "values": {"session": "A"}},
                               {"kind": "variant", "values": {"m": 1}}]),
        _port(wrappers=[{"kind": "across_variants"}]),
    ]
    target = {"constants": {}, "bindings": {"signal": merge_binding(
        "sig", "exact", ["RawSignal", "FilteredSignal"], ports
    )}}
    merge = build_run_inputs(target, "bandpass_filter", populated_db)["signal"]
    first, second = merge.tables
    assert isinstance(first, Fixed) and first.fixed_metadata == {"session": "A"}
    assert isinstance(first.data, Variant) and first.data.branch_params == {"m": 1}
    assert isinstance(first.data.var_type, ColumnSelection)
    assert isinstance(second, AcrossVariants)
    assert merge.to_key() == merge_binding_key(target["bindings"]["signal"]["ref"])


def test_matlab_command_renders_every_port_shape():
    from scistack_gui.services.matlab_command_format import _variable_input_items

    ports = [
        _port(["s"]),
        {},
        _port(["x", "y"], wrappers=[{"kind": "fixed", "values": {"session": "BL", "n": 2}}]),
        _port(wrappers=[{"kind": "across_variants"},
                        {"kind": "variant", "values": {"bandpass.low_hz": 20}}]),
    ]
    ref = merge_binding("gm", "left", ["A", "B", "C", "D"], ports)["ref"]
    items = dict(_variable_input_items({"data": {"merge": ref}}))
    assert items["data"] == (
        'scidb.Merge(A("s"), B(), scidb.Fixed(C(["x", "y"]), "n", 2, "session", "BL"), '
        'scidb.AcrossVariants(scidb.Variant(D(), "bandpass.low_hz", 20)), '
        'name="gm", how="left")'
    )


def test_matlab_command_refuses_excl_and_unreproducible():
    from scistack_gui.services.matlab_command_format import format_merge_constituent

    with pytest.raises(ValueError, match="no excluded-column"):
        format_merge_constituent({"type": "A", "excl": ["c"]})
    with pytest.raises(ValueError, match="cannot be rebuilt"):
        format_merge_constituent({"type": "A", "unreproducible": "DataFrame['x']"})


def test_history_matlab_command_keeps_the_wrappers():
    from scidb import BaseVariable, Fixed, Merge

    from scistack_gui.services.matlab_command_format import collect_var_types

    class HmGait(BaseVariable):
        pass

    class HmForce(BaseVariable):
        pass

    from scistack_gui.domain.edge_resolver import history_merge_ref
    from scistack_gui.services.matlab_command_format import _format_merge_input, _parse_merge

    key = Merge(Fixed(HmGait["stride"], session="BL"), HmForce, name="gm").to_key()
    rendered = _format_merge_input(history_merge_ref(_parse_merge(key)))
    assert rendered == (
        'scidb.Merge(scidb.Fixed(HmGait("stride"), "session", "BL"), HmForce(), '
        'name="gm", how="exact")'
    )
    variants = [{"function_name": "f", "output_type": "Out", "input_types": {"data": key}}]
    assert collect_var_types(variants) >= {"HmGait", "HmForce", "Out"}


def test_code_export_spells_wrapped_constituents():
    from scidb import AcrossVariants, BaseVariable, ColumnSelection, Fixed, Merge, Variant

    from scistack_gui.services.code_export_service import _matlab_literal, _py_literal

    class CeGait(BaseVariable):
        pass

    class CeForce(BaseVariable):
        pass

    m = Merge(
        Fixed(CeGait["stride"], session="BL"),
        Variant(CeForce, **{"bandpass.low_hz": 20}),
        AcrossVariants(Variant(CeForce, m="a")),
        ColumnSelection(CeGait, None, excl_columns=["c"]),
        name="gm",
    )
    assert _py_literal(m) == (
        "Merge(Fixed(CeGait['stride'], session='BL'), "
        "Variant(CeForce, **{'bandpass.low_hz': 20}), "
        "AcrossVariants(Variant(CeForce, m='a')), "
        "ColumnSelection(CeGait, None, iterate=False, excl_columns=['c']), name='gm')"
    )
    # Python literal evaluates back to the same identity.
    rebuilt = eval(_py_literal(m), {"Merge": Merge, "Fixed": Fixed, "Variant": Variant,
                                    "AcrossVariants": AcrossVariants,
                                    "ColumnSelection": ColumnSelection,
                                    "CeGait": CeGait, "CeForce": CeForce})
    assert rebuilt.to_key() == m.to_key()
    no_excl = Merge(Fixed(CeGait["stride"], session="BL"), AcrossVariants(CeForce), name="gm")
    assert _matlab_literal(no_excl) == (
        'scidb.Merge(scidb.Fixed(CeGait("stride"), "session", "BL"), '
        'scidb.AcrossVariants(CeForce()), name="gm", how="exact")'
    )


# ---------------------------------------------------------------------------
# The pre-run clash check (variable_service.merge_columns), real database
# ---------------------------------------------------------------------------


def test_merge_columns_reports_ports_and_clashes(populated_db):
    """Two ports both deliver 'cadence': the panel's check names it with the
    rule the run raises on (scifor.merge.column_clashes); ticking it off one
    port, or excluding it, clears it."""
    import pandas as pd
    from scidb import BaseVariable

    from scistack_gui.services.variable_service import merge_columns
    from scistack_gui.stores import pipeline_store

    class McGait(BaseVariable):
        pass

    class McForce(BaseVariable):
        pass

    McGait.save(pd.DataFrame({"stride": [1.0], "cadence": [2.0]}), subject="S01", session="A")
    McForce.save(pd.DataFrame({"force": [3.0], "cadence": [4.0]}), subject="S01", session="A")

    node = "merge__gf__1a2b3c4d"
    pipeline_store.write_manual_node(populated_db, node, "mergeNode", "gf")
    for n, var in ((0, "McGait"), (2, "McForce")):
        pipeline_store.write_manual_edge(
            populated_db,
            {"id": f"mc{n}", "source": f"var__{var}", "target": node,
             "targetHandle": merge_slot_handle(n)},
        )

    res = merge_columns(populated_db, node)
    assert [(s["slot"], s["port"], s["variable"]) for s in res["slots"]] == [
        ("m0", 1, "McGait"), ("m2", 2, "McForce"),
    ]
    assert res["clashes"] == [{"column": "cadence", "slots": ["m0", "m2"], "ports": [1, 2]}]

    pipeline_store.update_node_config(populated_db, node, {"mergeInputs": {"m0": {"columns": ["stride"]}}})
    res = merge_columns(populated_db, node)
    assert res["slots"][0]["delivered"] == ["stride"]
    assert res["clashes"] == []

    fixed = [{"kind": "fixed", "values": {"session": "A"}}]
    pipeline_store.update_node_config(
        populated_db, node, {"mergeInputs": {"m2": {"excl": ["cadence"], "wrappers": fixed}}}
    )
    res = merge_columns(populated_db, node)
    assert res["slots"][1]["delivered"] == ["force"]
    assert res["slots"][1]["wrappers"] == fixed
    assert res["clashes"] == []
